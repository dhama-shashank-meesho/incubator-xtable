/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
 
package org.apache.xtable.iceberg;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.extern.log4j.Log4j2;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.OutputFile;

import org.apache.xtable.exception.NotSupportedException;
import org.apache.xtable.exception.ReadException;
import org.apache.xtable.exception.UpdateException;
import org.apache.xtable.model.InternalTable;
import org.apache.xtable.model.metadata.TableSyncMetadata;
import org.apache.xtable.model.storage.FilesDiff;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalFile;
import org.apache.xtable.model.storage.InternalFilesDiff;
import org.apache.xtable.model.storage.PartitionFileGroup;

@Log4j2
@AllArgsConstructor(access = AccessLevel.PACKAGE)
public class IcebergDataFileUpdatesSync {
  // When positive, a sync that only adds files writes them into manifests of this many files each
  // instead of holding every Iceberg data file until the commit (-1: disabled). Bounds memory for
  // the first full sync of a table with millions of files.
  private static final int MANIFEST_BATCH_SIZE =
      Integer.getInteger("xtable.iceberg.manifestBatchSize", -1);

  private final IcebergColumnStatsConverter columnStatsConverter;
  private final IcebergPartitionValueConverter partitionValueConverter;
  private final int manifestBatchSize;

  public static IcebergDataFileUpdatesSync of(
      IcebergColumnStatsConverter columnStatsConverter,
      IcebergPartitionValueConverter partitionValueConverter) {
    return new IcebergDataFileUpdatesSync(
        columnStatsConverter, partitionValueConverter, MANIFEST_BATCH_SIZE);
  }

  public void applySnapshot(
      Table table,
      InternalTable internalTable,
      Transaction transaction,
      List<PartitionFileGroup> partitionedDataFiles,
      Schema schema,
      PartitionSpec partitionSpec,
      TableSyncMetadata metadata) {
    applySnapshot(
        table,
        internalTable,
        transaction,
        partitionedDataFiles,
        schema,
        partitionSpec,
        metadata,
        ConcurrentCommitCheck.NONE);
  }

  public void applySnapshot(
      Table table,
      InternalTable internalTable,
      Transaction transaction,
      List<PartitionFileGroup> partitionedDataFiles,
      Schema schema,
      PartitionSpec partitionSpec,
      TableSyncMetadata metadata,
      ConcurrentCommitCheck commitCheck) {

    Map<String, DataFile> previousFiles = new HashMap<>();
    Set<String> repeatedPaths = new HashSet<>();
    long[] entries = {0};
    try (CloseableIterable<FileScanTask> iterator = table.newScan().planFiles()) {
      StreamSupport.stream(iterator.spliterator(), false)
          .map(FileScanTask::file)
          .forEach(
              file -> {
                entries[0]++;
                String path = file.path().toString();
                if (previousFiles.put(path, file) != null) {
                  repeatedPaths.add(path);
                }
              });
    } catch (Exception e) {
      throw new ReadException("Failed to iterate through Iceberg data files", e);
    }

    FilesDiff<InternalFile, DataFile> diff =
        InternalFilesDiff.findNewAndRemovedFiles(partitionedDataFiles, previousFiles);
    Collection<? extends InternalFile> filesAdded = diff.getFilesAdded();
    Collection<DataFile> filesRemoved = diff.getFilesRemoved();
    if (!repeatedPaths.isEmpty()) {
      log.info(
          "Removing {} repeated entries of {} paths from {}",
          entries[0] - previousFiles.size(),
          repeatedPaths.size(),
          table.location());
      List<InternalFile> added = new ArrayList<>(filesAdded);
      List<DataFile> removed = new ArrayList<>();
      // The diff keys the table's files by path, so a path listed more than once looks like one
      // file: a path still in the source is left alone, and a removed one loses only the entry it
      // was scanned from. Delete every entry of such a path and add the source's file back once.
      for (DataFile file : filesRemoved) {
        String path = file.path().toString();
        removed.add(repeatedPaths.contains(path) ? withoutManifestLocation(table, file) : file);
      }
      partitionedDataFiles.stream()
          .flatMap(group -> group.getDataFiles().stream())
          .filter(file -> repeatedPaths.contains(file.getPhysicalPath()))
          .forEach(
              file -> {
                added.add(file);
                removed.add(
                    withoutManifestLocation(table, previousFiles.get(file.getPhysicalPath())));
              });
      filesAdded = added;
      filesRemoved = removed;
    }

    applyDiff(transaction, filesAdded, filesRemoved, schema, partitionSpec, metadata, commitCheck);
  }

  /**
   * A scanned file carries the manifest it was read from, and Iceberg then removes its path from
   * that manifest only. A copy without it makes Iceberg remove every entry of the path.
   */
  private static DataFile withoutManifestLocation(Table table, DataFile file) {
    return DataFiles.builder(table.specs().get(file.specId())).copy(file).build();
  }

  /**
   * Writes the files of a full snapshot into manifests of {@code manifestBatchSize} files as they
   * are read, without holding them all. This needs manifest batching to be on and the table to have
   * no data files yet: there is then nothing to compare the snapshot with, and every file is added.
   *
   * @return false, with no file read and nothing written, when this is not possible
   */
  public boolean appendSnapshotInManifestBatches(
      Table table,
      Transaction transaction,
      Iterator<? extends InternalFile> files,
      Schema schema,
      PartitionSpec partitionSpec,
      TableSyncMetadata metadata) {
    if (manifestBatchSize <= 0 || hasDataFiles(table)) {
      return false;
    }
    appendInManifestBatches(transaction, files, schema, partitionSpec, metadata);
    return true;
  }

  private static boolean hasDataFiles(Table table) {
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      return tasks.iterator().hasNext();
    } catch (IOException e) {
      throw new ReadException("Failed to iterate through Iceberg data files", e);
    }
  }

  public void applyDiff(
      Transaction transaction,
      InternalFilesDiff internalFilesDiff,
      Schema schema,
      PartitionSpec partitionSpec,
      TableSyncMetadata metadata) {
    applyDiff(
        transaction,
        internalFilesDiff,
        schema,
        partitionSpec,
        metadata,
        ConcurrentCommitCheck.NONE);
  }

  public void applyDiff(
      Transaction transaction,
      InternalFilesDiff internalFilesDiff,
      Schema schema,
      PartitionSpec partitionSpec,
      TableSyncMetadata metadata,
      ConcurrentCommitCheck commitCheck) {

    Collection<DataFile> filesRemoved =
        internalFilesDiff.dataFilesRemoved().stream()
            .map(file -> getDataFile(partitionSpec, schema, file))
            .collect(Collectors.toList());

    applyDiff(
        transaction,
        internalFilesDiff.dataFilesAdded(),
        filesRemoved,
        schema,
        partitionSpec,
        metadata,
        commitCheck);
  }

  private void applyDiff(
      Transaction transaction,
      Collection<? extends InternalFile> filesAdded,
      Collection<DataFile> filesRemoved,
      Schema schema,
      PartitionSpec partitionSpec,
      TableSyncMetadata metadata,
      ConcurrentCommitCheck commitCheck) {
    // A fast append cannot be validated, so a checked commit always goes through the overwrite.
    if (manifestBatchSize > 0 && filesRemoved.isEmpty() && !commitCheck.isEnabled()) {
      appendInManifestBatches(transaction, filesAdded.iterator(), schema, partitionSpec, metadata);
      return;
    }
    OverwriteFiles overwriteFiles = transaction.newOverwrite();
    filesAdded.stream()
        .filter(InternalDataFile.class::isInstance)
        .map(file -> (InternalDataFile) file)
        .forEach(f -> overwriteFiles.addFile(getDataFile(partitionSpec, schema, f)));
    filesRemoved.forEach(overwriteFiles::deleteFile);
    commitCheck.applyTo(overwriteFiles);
    overwriteFiles.set(TableSyncMetadata.XTABLE_METADATA, metadata.toJson());
    overwriteFiles.commit();
  }

  /**
   * Writes the added files into manifests of at most {@code manifestBatchSize} files each and
   * appends the manifests, so only one batch of Iceberg data files is held in memory at a time.
   */
  private void appendInManifestBatches(
      Transaction transaction,
      Iterator<? extends InternalFile> filesAdded,
      Schema schema,
      PartitionSpec partitionSpec,
      TableSyncMetadata metadata) {
    TableOperations operations = ((HasTableOperations) transaction.table()).operations();
    int formatVersion = operations.current().formatVersion();
    String manifestPrefix = UUID.randomUUID() + "-xtable-m";
    AppendFiles appendFiles = transaction.newFastAppend();
    ManifestWriter<DataFile> writer = null;
    int manifestCount = 0;
    int filesInManifest = 0;
    try {
      while (filesAdded.hasNext()) {
        InternalFile file = filesAdded.next();
        if (!(file instanceof InternalDataFile)) {
          continue;
        }
        if (writer == null) {
          OutputFile outputFile =
              operations
                  .io()
                  .newOutputFile(
                      operations.metadataFileLocation(
                          FileFormat.AVRO.addExtension(manifestPrefix + manifestCount++)));
          writer = ManifestFiles.write(formatVersion, partitionSpec, outputFile, null);
        }
        writer.add(getDataFile(partitionSpec, schema, (InternalDataFile) file));
        if (++filesInManifest >= manifestBatchSize) {
          writer.close();
          appendFiles.appendManifest(writer.toManifestFile());
          writer = null;
          filesInManifest = 0;
        }
      }
      if (writer != null) {
        writer.close();
        appendFiles.appendManifest(writer.toManifestFile());
      }
    } catch (IOException e) {
      throw new UpdateException("Failed to write Iceberg manifest", e);
    }
    appendFiles.set(TableSyncMetadata.XTABLE_METADATA, metadata.toJson());
    appendFiles.commit();
  }

  private DataFile getDataFile(
      PartitionSpec partitionSpec, Schema schema, InternalDataFile dataFile) {
    DataFiles.Builder builder =
        DataFiles.builder(partitionSpec)
            .withPath(dataFile.getPhysicalPath())
            .withFileSizeInBytes(dataFile.getFileSizeBytes())
            .withMetrics(
                columnStatsConverter.toIceberg(
                    schema, dataFile.getRecordCount(), dataFile.getColumnStats()))
            .withFormat(convertFileFormat(dataFile.getFileFormat()));
    if (partitionSpec.isPartitioned()) {
      builder.withPartition(
          partitionValueConverter.toIceberg(partitionSpec, schema, dataFile.getPartitionValues()));
    }
    return builder.build();
  }

  private static FileFormat convertFileFormat(
      org.apache.xtable.model.storage.FileFormat fileFormat) {
    switch (fileFormat) {
      case APACHE_PARQUET:
        return FileFormat.PARQUET;
      case APACHE_ORC:
        return FileFormat.ORC;
      case APACHE_AVRO:
        return FileFormat.AVRO;
      default:
        throw new NotSupportedException(
            "Conversion to Iceberg with file format: " + fileFormat.name() + " is not supported");
    }
  }
}
