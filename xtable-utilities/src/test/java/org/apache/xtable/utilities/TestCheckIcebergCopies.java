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
 
package org.apache.xtable.utilities;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Types;

import org.apache.xtable.utilities.CheckIcebergCopies.Result;
import org.apache.xtable.utilities.CheckIcebergCopies.Status;
import org.apache.xtable.utilities.CheckIcebergCopies.ZeroRowCounts;

class TestCheckIcebergCopies {

  private static Result.ResultBuilder counts(
      long deltaFiles, Long deltaRows, long entries, long rows) {
    return Result.builder()
        .table(Collections.singletonMap("gcs_location", "gs://b/t"))
        .deltaFiles(deltaFiles)
        .deltaRows(deltaRows)
        .icebergEntries(entries)
        .icebergRows(rows);
  }

  @Test
  void classifiesByCounts() {
    assertEquals(Status.OK, CheckIcebergCopies.classify(counts(3, 30L, 3, 30).build()));
    assertEquals(Status.COUNT_DIFF, CheckIcebergCopies.classify(counts(3, 30L, 4, 40).build()));
    assertEquals(Status.ROWS_DIFF, CheckIcebergCopies.classify(counts(3, 30L, 3, 31).build()));
    // Delta files without stats leave the row count unknown: only the files are compared.
    assertEquals(Status.OK, CheckIcebergCopies.classify(counts(3, null, 3, 31).build()));
    // Entries recorded with 0 rows whose footers hold rows are hidden from filtered queries.
    assertEquals(
        Status.ZERO_ROWS,
        CheckIcebergCopies.classify(
            counts(3, null, 3, 31).zeroRowEntries(2L).zeroRowFilesWithRows(1L).build()));
    assertEquals(
        Status.OK,
        CheckIcebergCopies.classify(
            counts(3, null, 3, 31).zeroRowEntries(1L).zeroRowFilesWithRows(0L).build()));
  }

  @Test
  void classifiesByPaths() {
    assertEquals(
        Status.DUPLICATES,
        CheckIcebergCopies.classify(
            counts(3, 30L, 4, 40).repeatedPaths(1L).missingPaths(0L).extraPaths(0L).build()));
    assertEquals(
        Status.MISSING,
        CheckIcebergCopies.classify(
            counts(3, 30L, 2, 20).repeatedPaths(0L).missingPaths(1L).extraPaths(0L).build()));
    assertEquals(
        Status.EXTRA,
        CheckIcebergCopies.classify(
            counts(3, 30L, 4, 40).repeatedPaths(0L).missingPaths(0L).extraPaths(1L).build()));
    // Repeated entries are reported first when a copy has several problems.
    assertEquals(
        Status.DUPLICATES,
        CheckIcebergCopies.classify(
            counts(3, 30L, 3, 30).repeatedPaths(1L).missingPaths(1L).extraPaths(0L).build()));
  }

  @Test
  void countsDifferOnFilesOrKnownRows() {
    assertEquals(false, counts(3, 30L, 3, 30).build().countsDiffer());
    assertEquals(true, counts(3, 30L, 4, 30).build().countsDiffer());
    assertEquals(true, counts(3, 30L, 3, 31).build().countsDiffer());
    assertEquals(false, counts(3, null, 3, 31).build().countsDiffer());
  }

  @Test
  void readsNumRecordsFromStats() {
    assertEquals(42L, CheckIcebergCopies.numRecords("{\"numRecords\":42,\"minValues\":{\"a\":1}}"));
    assertEquals(7L, CheckIcebergCopies.numRecords("{\"minValues\":{},\"numRecords\" : 7}"));
    assertNull(CheckIcebergCopies.numRecords("{\"minValues\":{}}"));
    assertNull(CheckIcebergCopies.numRecords(null));
  }

  @Test
  void readsTablesAndWritesReport(@TempDir Path dir) throws Exception {
    Path csv = dir.resolve("tables.csv");
    Files.write(
        csv,
        Arrays.asList(
            "id,database_name,table_name,gcs_location,source_format,owner",
            "7,silver,events,gs://b/events/,DELTA,team",
            "",
            "8,silver,reverse,gs://b/reverse,ICEBERG,team"));
    List<Map<String, String>> tables = CheckIcebergCopies.readTables(csv.toString());
    assertEquals(2, tables.size());
    assertEquals("gs://b/events/", tables.get(0).get("gcs_location"));
    assertEquals("ICEBERG", tables.get(1).get("source_format"));

    Result result =
        counts(3, 30L, 6, 60)
            .table(tables.get(0))
            .status(Status.DUPLICATES)
            .repeatedPaths(3L)
            .missingPaths(0L)
            .extraPaths(0L)
            .error("line one\nline, two")
            .build();
    Path report = dir.resolve("report.csv");
    CheckIcebergCopies.writeReport(Collections.singletonList(result), report.toString());
    List<String> lines = Files.readAllLines(report);
    assertEquals(2, lines.size());
    Map<String, String> row = new HashMap<>();
    String[] header = lines.get(0).split(",", -1);
    String[] values = lines.get(1).split(",", -1);
    assertEquals(header.length, values.length);
    for (int i = 0; i < header.length; i++) {
      row.put(header[i], values[i]);
    }
    assertEquals("DUPLICATES", row.get("status"));
    assertEquals("3", row.get("file_diff"));
    assertEquals("30", row.get("row_diff"));
    assertEquals("3", row.get("repeated_paths"));
    assertEquals("line one line two", row.get("error"));

    Map<String, Object> summary =
        CheckIcebergCopies.summary(
            Arrays.asList(
                result, counts(1, 1L, 1, 1).table(tables.get(1)).status(Status.SKIPPED).build()),
            1.0);
    assertEquals(1, summary.get("not_ok"));
  }

  @Test
  void readsTheNewestMetadataOfACatalogCommittedCopy(@TempDir Path dir) throws Exception {
    Configuration conf = new Configuration();
    String location = dir.resolve("events").toString();
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    Table hadoop = new HadoopTables(conf).create(schema, PartitionSpec.unpartitioned(), location);
    hadoop.newAppend().appendFile(dataFile(location, "a")).commit();
    CheckIcebergCopies checker = new CheckIcebergCopies(conf);
    assertEquals(
        hadoop.currentSnapshot().snapshotId(),
        checker.loadIceberg(location).currentSnapshot().snapshotId());

    // Later commits go through a catalog, as with the HMS REST catalog: NNNNN-<uuid> files.
    CatalogOperations catalogOps =
        new CatalogOperations(new HadoopFileIO(conf), location + "/metadata/v2.metadata.json");
    Table catalog = new BaseTable(catalogOps, "events");
    catalog.newAppend().appendFile(dataFile(location, "b")).commit();
    catalog.newAppend().appendFile(dataFile(location, "c")).commit();
    assertTrue(catalogOps.pointer.contains("/metadata/00001-"));
    // A catalog file left from an earlier period: a higher number, but written long before.
    Path metadataDir = dir.resolve("events/metadata");
    Path leftover = metadataDir.resolve("01795-" + UUID.randomUUID() + ".metadata.json");
    Files.copy(metadataDir.resolve("v2.metadata.json"), leftover);
    Files.setLastModifiedTime(leftover, FileTime.fromMillis(0));

    Table loaded = checker.loadIceberg(location);
    assertEquals(catalog.currentSnapshot().snapshotId(), loaded.currentSnapshot().snapshotId());
    assertTrue(
        ((HasTableOperations) loaded)
            .operations()
            .current()
            .metadataFileLocation()
            .endsWith(catalogOps.pointer));
    // version-hint.text still names v2, so HadoopTables reads the state before the catalog.
    assertEquals(
        hadoop.currentSnapshot().snapshotId(),
        new HadoopTables(conf).load(location).currentSnapshot().snapshotId());

    // Old vN files deleted by write.metadata.delete-after-commit: HadoopTables fails, we do not.
    Files.delete(metadataDir.resolve("v1.metadata.json"));
    Files.delete(metadataDir.resolve("v2.metadata.json"));
    assertEquals(
        catalog.currentSnapshot().snapshotId(),
        checker.loadIceberg(location).currentSnapshot().snapshotId());
  }

  @Test
  void readsTheFootersOfZeroRowEntries(@TempDir Path dir) throws Exception {
    Configuration conf = new Configuration();
    String location = dir.resolve("events").toString();
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    Table table = new HadoopTables(conf).create(schema, PartitionSpec.unpartitioned(), location);
    table
        .newAppend()
        // Synced without stats: 0 rows recorded for a file holding 3.
        .appendFile(dataFile(location, "hidden", parquetFile(conf, location, "hidden", 3), 0))
        // A file that is really empty.
        .appendFile(dataFile(location, "empty", parquetFile(conf, location, "empty", 0), 0))
        .appendFile(dataFile(location, "counted", parquetFile(conf, location, "counted", 2), 2))
        // Recorded with 0 rows, but its file is gone.
        .appendFile(dataFile(location, "gone", 10, 0))
        .commit();

    ZeroRowCounts counts =
        new CheckIcebergCopies(conf).zeroRowCounts(table, table.currentSnapshot());
    assertEquals(new ZeroRowCounts(3, 2, 1, 3, 1), counts);
    // Only the first footers are read when there are more entries than the limit.
    ZeroRowCounts limited =
        new CheckIcebergCopies(conf, 1, 2).zeroRowCounts(table, table.currentSnapshot());
    assertEquals(3, limited.getEntries());
    assertEquals(1, limited.getFootersRead() + limited.getUnreadable());
  }

  @Test
  void reportsNoIcebergWithoutMetadata(@TempDir Path dir) {
    assertThrows(
        NoSuchTableException.class,
        () -> new CheckIcebergCopies(new Configuration()).loadIceberg(dir.toString()));
  }

  private static DataFile dataFile(String location, String name) {
    return dataFile(location, name, 10, 1);
  }

  private static DataFile dataFile(String location, String name, long size, long recordCount) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(location + "/" + name + ".parquet")
        .withFileSizeInBytes(size)
        .withRecordCount(recordCount)
        .build();
  }

  /** Writes {@code location/name.parquet} with {@code rows} rows and returns its size. */
  private static long parquetFile(Configuration conf, String location, String name, int rows)
      throws Exception {
    MessageType type = MessageTypeParser.parseMessageType("message m { required int64 id; }");
    org.apache.hadoop.fs.Path path = new org.apache.hadoop.fs.Path(location, name + ".parquet");
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(path).withType(type).withConf(conf).build()) {
      SimpleGroupFactory groups = new SimpleGroupFactory(type);
      for (long i = 0; i < rows; i++) {
        writer.write(groups.newGroup().append("id", i));
      }
    }
    return path.getFileSystem(conf).getFileStatus(path).getLen();
  }

  /** A catalog that keeps its pointer in memory and writes metadata as catalogs do. */
  private static class CatalogOperations extends BaseMetastoreTableOperations {
    private final FileIO io;
    private String pointer;

    CatalogOperations(FileIO io, String pointer) {
      this.io = io;
      this.pointer = pointer;
    }

    @Override
    protected String tableName() {
      return "events";
    }

    @Override
    public FileIO io() {
      return io;
    }

    @Override
    protected void doRefresh() {
      refreshFromMetadataLocation(pointer);
    }

    @Override
    protected void doCommit(TableMetadata base, TableMetadata metadata) {
      pointer = writeNewMetadataIfRequired(base == null, metadata);
    }
  }
}
