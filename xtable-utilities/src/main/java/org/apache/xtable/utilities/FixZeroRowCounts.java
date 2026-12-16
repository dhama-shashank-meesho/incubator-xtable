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

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import lombok.Value;
import lombok.extern.log4j.Log4j2;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;

import org.apache.xtable.iceberg.IcebergCatalogConfig;
import org.apache.xtable.model.metadata.TableSyncMetadata;
import org.apache.xtable.parquet.ParquetMetadataExtractor;

/**
 * Gives the data file entries of an Iceberg copy that are recorded with 0 rows the row count in
 * their Parquet footers.
 *
 * <p>Delta files without stats used to be synced with 0 rows. Query engines treat such an entry as
 * an empty file and skip it on any filtered query (Iceberg's {@code InclusiveMetricsEvaluator}),
 * which hides its rows. For every entry recorded with 0 rows whose footer holds rows, a commit
 * deletes the entry and adds the file back with that row count and no column stats; other entries
 * are not touched. A file that no longer exists, or that is really empty, keeps its 0. Every commit
 * carries the current snapshot's {@code XTABLE_METADATA}, so the copy stays synced to the same
 * Delta version.
 *
 * <p>The table is committed to through the catalog it is registered in ({@code
 * --icebergCatalogConfig}, the file xtable-service passes to RunSync, with {@code --namespace} and
 * {@code --tableName}); without it, {@code --dryRun} reads the newest metadata file from storage
 * and only counts. Entries are fixed in batches of {@code --batchSize}, one commit each, and a run
 * that stops half way can be started again. Each commit fails if anything else committed to the
 * table since the previous one, so pause the table's syncs first. Tables with delete files are
 * refused: a re-added data file gets a newer sequence number than its delete files, which would
 * stop applying to it.
 *
 * <pre>
 * java -cp xtable.jar org.apache.xtable.utilities.FixZeroRowCounts --tablePath gs://bucket/table \
 *   --icebergCatalogConfig catalog.yaml --namespace silver --tableName iceberg_events
 * </pre>
 */
@Log4j2
public class FixZeroRowCounts {

  private static final Options OPTIONS =
      new Options()
          .addRequiredOption(
              "t", "tablePath", true, "Base path of the table (the Iceberg metadata is under it)")
          .addOption("c", "icebergCatalogConfig", true, "Catalog the table is registered in")
          .addOption("ns", "namespace", true, "Namespace of the table in the catalog")
          .addOption("tn", "tableName", true, "Name of the table in the catalog")
          .addOption("b", "batchSize", true, "Entries fixed per commit (default 100000)")
          .addOption("ft", "footerThreads", true, "Footers read at once (default 32)")
          .addOption("n", "dryRun", false, "Read the footers and count, without committing")
          .addOption("p", "hadoopConfig", true, "Hadoop config xml overriding the defaults")
          .addOption("h", "help", false, "Displays this help");

  @Value
  static class Result {
    long entries;
    long zeroRowEntries;
    /** Entries recorded with 0 rows whose footers hold rows: what the repair fixes. */
    long entriesWithRows;

    long hiddenRows;
    /** Entries recorded with 0 rows whose file does not exist. */
    long missingFiles;
    /** Entries whose footer could not be read for another reason; they are left as they are. */
    long unreadable;

    int commits;
  }

  /** Rows a footer holds, or why it could not tell. */
  @Value
  private static class FooterRows {
    DataFile file;
    long rows;
    boolean missing;
    boolean unreadable;
  }

  private final Table table;
  private final Configuration hadoopConf;
  private final int batchSize;
  private final int footerThreads;

  FixZeroRowCounts(Table table, Configuration hadoopConf, int batchSize, int footerThreads) {
    this.table = table;
    this.hadoopConf = hadoopConf;
    this.batchSize = batchSize;
    this.footerThreads = footerThreads;
  }

  public static void main(String[] args) throws Exception {
    CommandLine cmd;
    try {
      cmd = new DefaultParser().parse(OPTIONS, args);
    } catch (ParseException e) {
      new HelpFormatter().printHelp("FixZeroRowCounts", OPTIONS, true);
      System.exit(2);
      return;
    }
    if (cmd.hasOption("h")) {
      new HelpFormatter().printHelp("FixZeroRowCounts", OPTIONS, true);
      return;
    }
    Configuration hadoopConf =
        RunSync.loadHadoopConf(RunSync.getCustomConfigurations(cmd.getOptionValue("p")));
    String tablePath = cmd.getOptionValue("t");
    boolean dryRun = cmd.hasOption("n");
    Table table;
    if (cmd.hasOption("c")) {
      if (!cmd.hasOption("ns") || !cmd.hasOption("tn")) {
        throw new IllegalArgumentException(
            "--icebergCatalogConfig needs --namespace and --tableName");
      }
      IcebergCatalogConfig config =
          (IcebergCatalogConfig) RunSync.getIcebergCatalogConfig(cmd.getOptionValue("c"));
      table =
          CatalogUtil.loadCatalog(
                  config.getCatalogImpl(),
                  config.getCatalogName(),
                  config.getCatalogOptions(),
                  hadoopConf)
              .loadTable(TableIdentifier.of(cmd.getOptionValue("ns"), cmd.getOptionValue("tn")));
      if (!stripTrailingSlash(table.location()).equals(stripTrailingSlash(tablePath))) {
        throw new IllegalArgumentException(
            "The catalog table is at " + table.location() + ", not at " + tablePath);
      }
    } else {
      table = new CheckIcebergCopies(hadoopConf).loadIceberg(tablePath);
      if (!dryRun && ((HasTableOperations) table).operations() instanceof StaticTableOperations) {
        throw new IllegalArgumentException(
            tablePath
                + " is committed through a catalog: pass --icebergCatalogConfig, --namespace and"
                + " --tableName, or --dryRun");
      }
    }
    Result result =
        new FixZeroRowCounts(
                table,
                hadoopConf,
                Integer.parseInt(cmd.getOptionValue("b", "100000")),
                Integer.parseInt(cmd.getOptionValue("ft", "32")))
            .run(dryRun);
    log.info(
        "{}: {} of {} entries recorded with 0 rows hold {} rows in their footers; {} file(s)"
            + " missing, {} unreadable; {} commit(s)",
        tablePath,
        result.getEntriesWithRows(),
        result.getZeroRowEntries(),
        result.getHiddenRows(),
        result.getMissingFiles(),
        result.getUnreadable(),
        result.getCommits());
    System.exit(result.getUnreadable() > 0 ? 1 : 0);
  }

  Result run(boolean dryRun) throws IOException {
    Snapshot base = table.currentSnapshot();
    if (base == null) {
      log.info("{} has no snapshot", table.location());
      return new Result(0, 0, 0, 0, 0, 0, 0);
    }
    String deleteFiles = base.summary().get(SnapshotSummary.TOTAL_DELETE_FILES_PROP);
    if (deleteFiles != null && !"0".equals(deleteFiles)) {
      throw new IllegalStateException(
          table.location() + " has delete files; re-added data files would escape them.");
    }

    long entries = 0;
    List<DataFile> zeroRowFiles = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(base.snapshotId()).planFiles()) {
      for (FileScanTask task : tasks) {
        entries++;
        DataFile file = task.file();
        if (file.recordCount() == 0) {
          zeroRowFiles.add(DataFiles.builder(table.specs().get(file.specId())).copy(file).build());
        }
      }
    }
    log.info(
        "{} lists {} entries, {} of them with 0 rows; reading their footers",
        table.location(),
        entries,
        zeroRowFiles.size());

    List<DataFile> fixes = new ArrayList<>();
    long hiddenRows = 0;
    long missing = 0;
    long unreadable = 0;
    for (FooterRows footer : readFooters(zeroRowFiles)) {
      if (footer.isMissing()) {
        missing++;
      } else if (footer.isUnreadable()) {
        unreadable++;
      } else if (footer.getRows() > 0) {
        hiddenRows += footer.getRows();
        DataFile file = footer.getFile();
        fixes.add(
            DataFiles.builder(table.specs().get(file.specId()))
                .copy(file)
                .withMetrics(new Metrics(footer.getRows(), null, null, null, null))
                .build());
      }
    }
    log.info(
        "{}: {} entries recorded with 0 rows hold {} rows; {} file(s) missing, {} unreadable",
        table.location(),
        fixes.size(),
        hiddenRows,
        missing,
        unreadable);
    if (fixes.isEmpty() || dryRun) {
      return new Result(
          entries, zeroRowFiles.size(), fixes.size(), hiddenRows, missing, unreadable, 0);
    }

    String syncState = base.summary().get(TableSyncMetadata.XTABLE_METADATA);
    long expectedSnapshot = base.snapshotId();
    int commits = 0;
    for (int from = 0; from < fixes.size(); from += batchSize) {
      table.refresh();
      long current = table.currentSnapshot().snapshotId();
      if (current != expectedSnapshot) {
        throw new IllegalStateException(
            "Snapshot " + current + " was committed by someone else during the repair; stopping");
      }
      List<DataFile> batch = fixes.subList(from, Math.min(from + batchSize, fixes.size()));
      OverwriteFiles overwrite =
          table
              .newOverwrite()
              .validateFromSnapshot(expectedSnapshot)
              .validateNoConflictingData()
              .validateNoConflictingDeletes();
      for (DataFile file : batch) {
        // No manifest location: the delete removes the entry wherever it is listed.
        overwrite.deleteFile(file);
        overwrite.addFile(file);
      }
      if (syncState != null) {
        overwrite.set(TableSyncMetadata.XTABLE_METADATA, syncState);
      }
      overwrite.commit();
      expectedSnapshot = table.currentSnapshot().snapshotId();
      commits++;
      log.info(
          "Committed snapshot {}: {} of {} entries have their row counts",
          expectedSnapshot,
          from + batch.size(),
          fixes.size());
    }
    return new Result(
        entries, zeroRowFiles.size(), fixes.size(), hiddenRows, missing, unreadable, commits);
  }

  private List<FooterRows> readFooters(List<DataFile> files) throws IOException {
    ExecutorService pool = Executors.newFixedThreadPool(Math.max(1, footerThreads));
    try {
      List<Future<FooterRows>> futures = new ArrayList<>();
      for (DataFile file : files) {
        futures.add(pool.submit(() -> readFooter(file)));
      }
      List<FooterRows> footers = new ArrayList<>();
      for (Future<FooterRows> future : futures) {
        footers.add(future.get());
        if (footers.size() % 10000 == 0) {
          log.info("Read {} of {} footers", footers.size(), files.size());
        }
      }
      return footers;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted reading footers", e);
    } catch (ExecutionException e) {
      throw new IOException(e.getCause());
    } finally {
      pool.shutdownNow();
    }
  }

  private FooterRows readFooter(DataFile file) {
    ParquetMetadataExtractor parquet = ParquetMetadataExtractor.getInstance();
    try {
      long rows =
          parquet.getRowCount(parquet.readParquetMetadata(hadoopConf, new Path(file.location())));
      return new FooterRows(file, rows, false, false);
    } catch (Exception e) {
      if (ExceptionUtils.indexOfType(e, FileNotFoundException.class) >= 0) {
        return new FooterRows(file, 0, true, false);
      }
      log.warn("Could not read the footer of {}: {}", file.location(), e.toString());
      return new FooterRows(file, 0, false, true);
    }
  }

  private static String stripTrailingSlash(String path) {
    String trimmed = path.trim();
    while (trimmed.endsWith("/")) {
      trimmed = trimmed.substring(0, trimmed.length() - 1);
    }
    return trimmed;
  }
}
