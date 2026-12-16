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

import java.io.BufferedReader;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import lombok.Builder;
import lombok.Value;
import lombok.extern.log4j.Log4j2;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.google.common.annotations.VisibleForTesting;

import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.ScanImpl;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.utils.CloseableIterator;

import org.apache.xtable.delta.DeltaPathUtils;
import org.apache.xtable.model.metadata.TableSyncMetadata;
import org.apache.xtable.parquet.ParquetMetadataExtractor;

/**
 * Compares XTable's Iceberg copies with their Delta source tables.
 *
 * <p>For every table it reads the Delta version the current Iceberg snapshot was synced from
 * ({@code sourceIdentifier} in the snapshot's {@code XTABLE_METADATA}) and compares, at exactly
 * that version, the number of data files and rows. The Iceberg counts come from the manifest list
 * of the snapshot (one small file); the Delta counts come from delta-kernel, without Spark. A table
 * whose counts differ is checked again path by path, to tell repeated entries from missing or extra
 * files.
 *
 * <p>When some Delta files have no stats the row counts cannot be compared, so the Iceberg entries
 * recorded with 0 rows are checked against their Parquet footers instead: query engines skip such
 * entries whenever a query has a filter, which hides the rows of a file that is not empty.
 *
 * <pre>
 * java -cp xtable.jar org.apache.xtable.utilities.CheckIcebergCopies \
 *   --tables tables.csv --out report.csv --summary summary.json --threads 32
 * </pre>
 *
 * The tables CSV has a header row and at least the column {@code gcs_location}; {@code id}, {@code
 * database_name}, {@code table_name} and {@code source_format} are copied to the report when
 * present. Values must not contain commas or quotes. The exit code is 1 when any table is not OK.
 */
@Log4j2
public class CheckIcebergCopies {

  enum Status {
    OK,
    /** The Iceberg copy lists a data file more than once. */
    DUPLICATES,
    /** Delta has data files the Iceberg copy does not list. */
    MISSING,
    /** The Iceberg copy lists data files Delta does not have. */
    EXTRA,
    /** Same data files, different row counts. */
    ROWS_DIFF,
    /** The Iceberg copy records files as 0 rows whose Parquet footers hold rows. */
    ZERO_ROWS,
    /** The counts differ and the path-by-path check did not run or did not explain it. */
    COUNT_DIFF,
    NO_ICEBERG,
    NO_SYNC_STATE,
    /** The Delta version the copy was synced from is no longer in the Delta log. */
    STALE,
    ERROR,
    /** Not a Delta to Iceberg table. */
    SKIPPED
  }

  static final List<String> COPIED_COLUMNS =
      Arrays.asList("id", "database_name", "table_name", "gcs_location", "source_format");
  private static final List<String> RESULT_COLUMNS =
      Arrays.asList(
          "status",
          "delta_version",
          "version_from",
          "delta_files",
          "delta_rows",
          "iceberg_entries",
          "iceberg_rows",
          "file_diff",
          "row_diff",
          "distinct_paths",
          "repeated_paths",
          "missing_paths",
          "extra_paths",
          "delta_files_without_stats",
          "zero_row_entries",
          "zero_row_footers_read",
          "zero_row_files_with_rows",
          "hidden_rows",
          "iceberg_snapshot_id",
          "metadata_file",
          "seconds",
          "error");
  /** Metadata written by a catalog commit: {@code 00042-<uuid>.metadata.json}. */
  private static final Pattern CATALOG_METADATA =
      Pattern.compile("(\\d+)-[0-9a-fA-F-]{36}(\\.gz)?\\.metadata\\.json(\\.gz)?");
  /** Metadata written by HadoopTables: {@code v42.metadata.json}. */
  private static final Pattern HADOOP_METADATA =
      Pattern.compile("v(\\d+)(\\.gz)?\\.metadata\\.json(\\.gz)?");

  /** Orders metadata files by when they were written; catalog files win a tie, then numbers. */
  private static final Comparator<FileStatus> WRITTEN_LATER =
      Comparator.comparingLong(FileStatus::getModificationTime)
          .thenComparing(CheckIcebergCopies::isCatalogMetadata)
          .thenComparingLong(CheckIcebergCopies::metadataNumber);

  private static final Pattern NUM_RECORDS = Pattern.compile("\"numRecords\"\\s*:\\s*(\\d+)");
  private static final ObjectMapper JSON =
      new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

  private static final Options OPTIONS =
      new Options()
          .addRequiredOption("t", "tables", true, "CSV of the tables to check")
          .addRequiredOption("o", "out", true, "Where to write the report CSV")
          .addOption("s", "summary", true, "Where to write the summary JSON")
          .addOption("n", "threads", true, "Tables checked at once (default 16)")
          .addOption("dn", "deepThreads", true, "Tables checked path by path at once (default 4)")
          .addOption(
              "d",
              "deep",
              true,
              "auto (default): check path by path when counts differ; always; never")
          .addOption("m", "timeoutMinutes", true, "Per-table time limit (default 60)")
          .addOption(
              "z",
              "zeroRowFooterLimit",
              true,
              "Footers of 0-row entries read per table (default 100000)")
          .addOption(
              "zt", "zeroRowFooterThreads", true, "Footers read at once per table (default 16)")
          .addOption("p", "hadoopConfig", true, "Hadoop config xml overriding the defaults")
          .addOption("h", "help", false, "Displays this help");

  /** What one check found; the fields that do not apply stay null. */
  @Value
  @Builder(toBuilder = true)
  static class Result {
    Map<String, String> table;
    Status status;
    Long deltaVersion;
    String versionFrom;
    Long deltaFiles;
    Long deltaRows;
    Long icebergEntries;
    Long icebergRows;
    Long distinctPaths;
    Long repeatedPaths;
    Long missingPaths;
    Long extraPaths;
    Long deltaFilesWithoutStats;
    Long zeroRowEntries;
    Long zeroRowFootersRead;
    Long zeroRowFilesWithRows;
    Long hiddenRows;
    Long icebergSnapshotId;
    String metadataFile;
    double seconds;
    String error;

    boolean countsDiffer() {
      return deltaFiles != null
          && icebergEntries != null
          && (!deltaFiles.equals(icebergEntries)
              || (deltaRows != null && !deltaRows.equals(icebergRows)));
    }

    String name() {
      return table.getOrDefault("database_name", "") + "." + table.getOrDefault("table_name", "");
    }
  }

  /** What the Parquet footers of the entries recorded with 0 rows hold. */
  @Value
  static class ZeroRowCounts {
    long entries;
    long footersRead;
    long filesWithRows;
    long hiddenRows;
    long unreadable;
  }

  private final Configuration hadoopConf;
  private final int zeroRowFooterLimit;
  private final int zeroRowFooterThreads;

  CheckIcebergCopies(Configuration hadoopConf) {
    this(hadoopConf, 100000, 4);
  }

  CheckIcebergCopies(Configuration hadoopConf, int zeroRowFooterLimit, int zeroRowFooterThreads) {
    this.hadoopConf = hadoopConf;
    this.zeroRowFooterLimit = zeroRowFooterLimit;
    this.zeroRowFooterThreads = zeroRowFooterThreads;
  }

  public static void main(String[] args) throws Exception {
    CommandLine cmd;
    try {
      cmd = new DefaultParser().parse(OPTIONS, args);
    } catch (ParseException e) {
      new HelpFormatter().printHelp("CheckIcebergCopies", OPTIONS, true);
      System.exit(2);
      return;
    }
    if (cmd.hasOption("h")) {
      new HelpFormatter().printHelp("CheckIcebergCopies", OPTIONS, true);
      return;
    }
    String deep = cmd.getOptionValue("d", "auto");
    if (!Arrays.asList("auto", "always", "never").contains(deep)) {
      throw new IllegalArgumentException("--deep must be auto, always or never: " + deep);
    }
    Configuration hadoopConf =
        RunSync.loadHadoopConf(RunSync.getCustomConfigurations(cmd.getOptionValue("p")));
    List<Map<String, String>> tables = readTables(cmd.getOptionValue("t"));
    long start = System.nanoTime();
    List<Result> results =
        new CheckIcebergCopies(
                hadoopConf,
                Integer.parseInt(cmd.getOptionValue("z", "100000")),
                Integer.parseInt(cmd.getOptionValue("zt", "16")))
            .checkAll(
                tables,
                Integer.parseInt(cmd.getOptionValue("n", "16")),
                Integer.parseInt(cmd.getOptionValue("dn", "4")),
                deep,
                Long.parseLong(cmd.getOptionValue("m", "60")));
    writeReport(results, cmd.getOptionValue("o"));
    Map<String, Object> summary = summary(results, (System.nanoTime() - start) / 1e9);
    if (cmd.hasOption("s")) {
      JSON.writeValue(Paths.get(cmd.getOptionValue("s")).toFile(), summary);
    }
    log.info("Summary: {}", summary.get("by_status"));
    System.exit(((Number) summary.get("not_ok")).intValue() > 0 ? 1 : 0);
  }

  List<Result> checkAll(
      List<Map<String, String>> tables,
      int threads,
      int deepThreads,
      String deep,
      long timeoutMinutes) {
    List<Result> results =
        runAll(
            tables, threads, timeoutMinutes, table -> check(table, "always".equals(deep)), "count");
    if ("auto".equals(deep)) {
      List<Map<String, String>> differing =
          results.stream()
              .filter(Result::countsDiffer)
              .map(Result::getTable)
              .collect(Collectors.toList());
      if (!differing.isEmpty()) {
        log.info("Checking {} table(s) path by path", differing.size());
        Map<Map<String, String>, Result> deepResults = new HashMap<>();
        List<Result> rechecked =
            runAll(differing, deepThreads, timeoutMinutes, table -> check(table, true), "deep");
        for (int i = 0; i < differing.size(); i++) {
          deepResults.put(differing.get(i), rechecked.get(i));
        }
        results =
            results.stream()
                .map(result -> deepResults.getOrDefault(result.getTable(), result))
                .collect(Collectors.toList());
      }
    }
    return results;
  }

  private interface Check {
    Result apply(Map<String, String> table) throws Exception;
  }

  private static List<Result> runAll(
      List<Map<String, String>> tables,
      int threads,
      long timeoutMinutes,
      Check check,
      String phase) {
    ExecutorService pool = Executors.newFixedThreadPool(Math.max(1, threads));
    try {
      List<Future<Result>> futures = new ArrayList<>();
      for (Map<String, String> table : tables) {
        futures.add(pool.submit(() -> timed(table, check)));
      }
      List<Result> results = new ArrayList<>();
      for (int i = 0; i < futures.size(); i++) {
        Map<String, String> table = tables.get(i);
        Result result;
        try {
          result = futures.get(i).get(timeoutMinutes, TimeUnit.MINUTES);
        } catch (TimeoutException e) {
          futures.get(i).cancel(true);
          result = error(table, "timed out after " + timeoutMinutes + " min");
        } catch (Exception e) {
          result = error(table, String.valueOf(e.getCause() != null ? e.getCause() : e));
        }
        results.add(result);
        if ((i + 1) % 100 == 0 || i + 1 == futures.size()) {
          log.info("{} check: {}/{} tables done", phase, i + 1, futures.size());
        }
      }
      return results;
    } finally {
      pool.shutdownNow();
    }
  }

  private static Result timed(Map<String, String> table, Check check) {
    long start = System.nanoTime();
    Result result;
    try {
      result = check.apply(table);
    } catch (Exception e) {
      log.warn("Check failed for {}", table.get("gcs_location"), e);
      result = error(table, e.toString());
    }
    return result.toBuilder().seconds((System.nanoTime() - start) / 1e9).build();
  }

  private static Result error(Map<String, String> table, String message) {
    return Result.builder().table(table).status(Status.ERROR).error(message).build();
  }

  /** Checks one table; {@code byPath} also compares the sets of data file paths. */
  Result check(Map<String, String> table, boolean byPath) throws IOException {
    Result.ResultBuilder result = Result.builder().table(table);
    String sourceFormat = table.getOrDefault("source_format", "DELTA");
    if (!sourceFormat.isEmpty() && !"DELTA".equalsIgnoreCase(sourceFormat)) {
      return result.status(Status.SKIPPED).error("source format " + sourceFormat).build();
    }
    String basePath = stripTrailingSlash(table.getOrDefault("gcs_location", ""));
    if (basePath.isEmpty()) {
      return result.status(Status.ERROR).error("no gcs_location").build();
    }

    Table iceberg;
    try {
      iceberg = loadIceberg(basePath);
    } catch (NoSuchTableException e) {
      return result.status(Status.NO_ICEBERG).error(e.getMessage()).build();
    }
    Snapshot snapshot = iceberg.currentSnapshot();
    if (snapshot == null) {
      return result.status(Status.NO_ICEBERG).error("the Iceberg table has no snapshot").build();
    }
    result
        .icebergSnapshotId(snapshot.snapshotId())
        .metadataFile(((HasTableOperations) iceberg).operations().current().metadataFileLocation());
    Optional<TableSyncMetadata> syncState =
        Optional.ofNullable(snapshot.summary().get(TableSyncMetadata.XTABLE_METADATA))
            .flatMap(TableSyncMetadata::fromJson);
    if (!syncState.isPresent()) {
      return result.status(Status.NO_SYNC_STATE).build();
    }

    Engine engine = DefaultEngine.create(hadoopConf);
    io.delta.kernel.Table delta = io.delta.kernel.Table.forPath(engine, basePath);
    io.delta.kernel.Snapshot deltaSnapshot;
    try {
      String sourceIdentifier = syncState.get().getSourceIdentifier();
      if (sourceIdentifier != null) {
        result.deltaVersion(Long.parseLong(sourceIdentifier)).versionFrom("sourceIdentifier");
        deltaSnapshot = delta.getSnapshotAsOfVersion(engine, Long.parseLong(sourceIdentifier));
      } else {
        deltaSnapshot =
            delta.getSnapshotAsOfTimestamp(
                engine, syncState.get().getLastInstantSynced().toEpochMilli());
        result.deltaVersion(deltaSnapshot.getVersion()).versionFrom("lastInstantSynced");
      }
    } catch (TableNotFoundException e) {
      return result.status(Status.ERROR).error("no Delta table: " + e.getMessage()).build();
    } catch (KernelException e) {
      return result.status(Status.STALE).error(e.getMessage()).build();
    }

    long[] icebergCounts = icebergCounts(iceberg, snapshot);
    result.icebergEntries(icebergCounts[0]).icebergRows(icebergCounts[1]);

    Set<String> deltaPaths = byPath ? new HashSet<>() : null;
    String pathPrefix = delta.getPath(engine);
    long[] deltaFiles = {0};
    long[] deltaRows = {0};
    long[] withoutStats = {0};
    forEachDeltaFile(
        engine,
        deltaSnapshot,
        addFile -> {
          deltaFiles[0]++;
          Long numRecords = numRecords(addFile.getStatsJson().orElse(null));
          if (numRecords == null) {
            withoutStats[0]++;
          } else {
            deltaRows[0] += numRecords;
          }
          if (deltaPaths != null) {
            deltaPaths.add(DeltaPathUtils.getFullPathToFile(pathPrefix, addFile.getPath()));
          }
        });
    result
        .deltaFiles(deltaFiles[0])
        .deltaRows(withoutStats[0] == 0 ? deltaRows[0] : null)
        .deltaFilesWithoutStats(withoutStats[0]);
    if (withoutStats[0] > 0) {
      ZeroRowCounts zeroRows = zeroRowCounts(iceberg, snapshot);
      result
          .zeroRowEntries(zeroRows.getEntries())
          .zeroRowFootersRead(zeroRows.getFootersRead())
          .zeroRowFilesWithRows(zeroRows.getFilesWithRows())
          .hiddenRows(zeroRows.getHiddenRows());
      if (zeroRows.getUnreadable() > 0) {
        result.error(zeroRows.getUnreadable() + " footer(s) of 0-row entries could not be read");
      }
    }

    if (byPath) {
      Map<String, Integer> entriesByPath = new HashMap<>();
      try (CloseableIterable<FileScanTask> tasks =
          iceberg.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
        for (FileScanTask task : tasks) {
          entriesByPath.merge(task.file().path().toString(), 1, Integer::sum);
        }
      }
      result
          .distinctPaths((long) entriesByPath.size())
          .repeatedPaths(entriesByPath.values().stream().filter(n -> n > 1).count())
          .missingPaths(deltaPaths.stream().filter(p -> !entriesByPath.containsKey(p)).count())
          .extraPaths(entriesByPath.keySet().stream().filter(p -> !deltaPaths.contains(p)).count());
    }
    Result built = result.build();
    return built.toBuilder().status(classify(built)).build();
  }

  /**
   * Loads the current metadata of the Iceberg copy at {@code basePath}.
   *
   * <p>A copy committed through a catalog (the HMS REST catalog) gets {@code
   * NNNNN-<uuid>.metadata.json} files and its {@code version-hint.text} no longer moves; once
   * enough catalog commits pass, the {@code vN.metadata.json} the hint names is deleted.
   * HadoopTables then reads the state from before the switch, or fails. So the metadata file
   * written last is read: each commit writes its file just before it commits. Numbers are not
   * compared first, because a copy can keep catalog-named files from an earlier period whose
   * numbers are higher than the current ones (platinum.catalog_funnel_metrics: 01795 from July next
   * to 00119 from December).
   */
  @VisibleForTesting
  Table loadIceberg(String basePath) throws IOException {
    Path metadataDir = new Path(basePath, "metadata");
    FileStatus[] files;
    try {
      FileSystem fs = metadataDir.getFileSystem(hadoopConf);
      files = fs.listStatus(metadataDir, path -> path.getName().contains(".metadata.json"));
    } catch (FileNotFoundException e) {
      files = new FileStatus[0];
    }
    FileStatus latest = null;
    for (FileStatus file : files) {
      if (metadataNumber(file) >= 0
          && (latest == null || WRITTEN_LATER.compare(file, latest) > 0)) {
        latest = file;
      }
    }
    if (latest == null || !isCatalogMetadata(latest)) {
      return new HadoopTables(hadoopConf).load(basePath);
    }
    return new BaseTable(
        new StaticTableOperations(latest.getPath().toString(), new HadoopFileIO(hadoopConf)),
        basePath);
  }

  private static boolean isCatalogMetadata(FileStatus file) {
    return CATALOG_METADATA.matcher(file.getPath().getName()).matches();
  }

  /** The number in a metadata file name, or -1 when it is not a metadata file. */
  private static long metadataNumber(FileStatus file) {
    String name = file.getPath().getName();
    for (Pattern pattern : Arrays.asList(CATALOG_METADATA, HADOOP_METADATA)) {
      Matcher matcher = pattern.matcher(name);
      if (matcher.matches()) {
        return Long.parseLong(matcher.group(1));
      }
    }
    return -1;
  }

  /**
   * Reads the Parquet footers of the snapshot's entries recorded with 0 rows, at most {@code
   * zeroRowFooterLimit} of them, {@code zeroRowFooterThreads} at once. Delta files without stats
   * used to be synced with 0 rows, and a footer that could not be read still gives 0.
   */
  @VisibleForTesting
  ZeroRowCounts zeroRowCounts(Table iceberg, Snapshot snapshot) throws IOException {
    long entries = 0;
    List<String> paths = new ArrayList<>();
    for (ManifestFile manifest : snapshot.dataManifests(iceberg.io())) {
      try (ManifestReader<DataFile> reader =
          ManifestFiles.read(manifest, iceberg.io(), iceberg.specs())
              .select(Arrays.asList("file_path", "record_count"))) {
        for (DataFile file : reader) {
          if (file.recordCount() == 0) {
            entries++;
            if (paths.size() < zeroRowFooterLimit) {
              paths.add(file.path().toString());
            }
          }
        }
      }
    }
    if (paths.isEmpty()) {
      return new ZeroRowCounts(entries, 0, 0, 0, 0);
    }
    ExecutorService pool = Executors.newFixedThreadPool(Math.max(1, zeroRowFooterThreads));
    try {
      List<Future<Long>> rows = new ArrayList<>();
      for (String path : paths) {
        rows.add(pool.submit(() -> footerRows(path)));
      }
      long footersRead = 0;
      long filesWithRows = 0;
      long hiddenRows = 0;
      long unreadable = 0;
      for (Future<Long> future : rows) {
        Long count = future.get();
        if (count == null) {
          unreadable++;
        } else {
          footersRead++;
          if (count > 0) {
            filesWithRows++;
            hiddenRows += count;
          }
        }
      }
      return new ZeroRowCounts(entries, footersRead, filesWithRows, hiddenRows, unreadable);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted reading footers", e);
    } catch (ExecutionException e) {
      throw new IOException(e.getCause());
    } finally {
      pool.shutdownNow();
    }
  }

  /** Rows in the Parquet file at {@code path}, or null when its footer cannot be read. */
  private Long footerRows(String path) {
    try {
      ParquetMetadataExtractor parquet = ParquetMetadataExtractor.getInstance();
      return parquet.getRowCount(parquet.readParquetMetadata(hadoopConf, new Path(path)));
    } catch (Exception e) {
      log.warn("Could not read the footer of {}: {}", path, e.toString());
      return null;
    }
  }

  /** Live data file entries and rows of the snapshot, from the counts in its manifest list. */
  private static long[] icebergCounts(Table iceberg, Snapshot snapshot) throws IOException {
    long entries = 0;
    long rows = 0;
    for (ManifestFile manifest : snapshot.dataManifests(iceberg.io())) {
      if (manifest.addedFilesCount() == null
          || manifest.existingFilesCount() == null
          || manifest.addedRowsCount() == null
          || manifest.existingRowsCount() == null) {
        // Old manifests may not record counts: count the snapshot's files instead.
        return scannedCounts(iceberg, snapshot);
      }
      entries += manifest.addedFilesCount() + manifest.existingFilesCount();
      rows += manifest.addedRowsCount() + manifest.existingRowsCount();
    }
    return new long[] {entries, rows};
  }

  private static long[] scannedCounts(Table iceberg, Snapshot snapshot) throws IOException {
    long entries = 0;
    long rows = 0;
    try (CloseableIterable<FileScanTask> tasks =
        iceberg.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
      for (FileScanTask task : tasks) {
        entries++;
        rows += task.file().recordCount();
      }
    }
    return new long[] {entries, rows};
  }

  private static void forEachDeltaFile(
      Engine engine, io.delta.kernel.Snapshot snapshot, Consumer<AddFile> consumer)
      throws IOException {
    ScanImpl scan = (ScanImpl) snapshot.getScanBuilder().build();
    try (CloseableIterator<FilteredColumnarBatch> batches = scan.getScanFiles(engine, true)) {
      while (batches.hasNext()) {
        try (CloseableIterator<Row> rows = batches.next().getRows()) {
          while (rows.hasNext()) {
            Row row = rows.next();
            consumer.accept(new AddFile(row.getStruct(row.getSchema().indexOf("add"))));
          }
        }
      }
    }
  }

  @VisibleForTesting
  static Long numRecords(String statsJson) {
    if (statsJson == null) {
      return null;
    }
    Matcher matcher = NUM_RECORDS.matcher(statsJson);
    return matcher.find() ? Long.parseLong(matcher.group(1)) : null;
  }

  @VisibleForTesting
  static Status classify(Result result) {
    if (result.getRepeatedPaths() != null) {
      if (result.getRepeatedPaths() > 0) {
        return Status.DUPLICATES;
      }
      if (result.getMissingPaths() > 0) {
        return Status.MISSING;
      }
      if (result.getExtraPaths() > 0) {
        return Status.EXTRA;
      }
    }
    if (!result.getDeltaFiles().equals(result.getIcebergEntries())) {
      return Status.COUNT_DIFF;
    }
    if (result.getDeltaRows() != null && !result.getDeltaRows().equals(result.getIcebergRows())) {
      return Status.ROWS_DIFF;
    }
    if (result.getZeroRowFilesWithRows() != null && result.getZeroRowFilesWithRows() > 0) {
      return Status.ZERO_ROWS;
    }
    return Status.OK;
  }

  private static String stripTrailingSlash(String path) {
    String trimmed = path.trim();
    while (trimmed.endsWith("/")) {
      trimmed = trimmed.substring(0, trimmed.length() - 1);
    }
    return trimmed;
  }

  @VisibleForTesting
  static List<Map<String, String>> readTables(String csvPath) throws IOException {
    List<Map<String, String>> tables = new ArrayList<>();
    try (BufferedReader reader =
        Files.newBufferedReader(Paths.get(csvPath), StandardCharsets.UTF_8)) {
      String headerLine = reader.readLine();
      if (headerLine == null) {
        return tables;
      }
      String[] header = headerLine.trim().split(",", -1);
      if (!Arrays.asList(header).contains("gcs_location")) {
        throw new IllegalArgumentException(csvPath + " has no gcs_location column");
      }
      String line;
      while ((line = reader.readLine()) != null) {
        if (line.trim().isEmpty()) {
          continue;
        }
        String[] values = line.split(",", -1);
        Map<String, String> table = new LinkedHashMap<>();
        for (int i = 0; i < header.length; i++) {
          table.put(header[i].trim(), i < values.length ? values[i].trim() : "");
        }
        tables.add(table);
      }
    }
    return tables;
  }

  @VisibleForTesting
  static void writeReport(List<Result> results, String csvPath) throws IOException {
    try (PrintWriter out =
        new PrintWriter(Files.newBufferedWriter(Paths.get(csvPath), StandardCharsets.UTF_8))) {
      List<String> columns = new ArrayList<>(COPIED_COLUMNS);
      columns.addAll(RESULT_COLUMNS);
      out.println(String.join(",", columns));
      for (Result result : results) {
        List<String> values = new ArrayList<>();
        COPIED_COLUMNS.forEach(column -> values.add(result.getTable().getOrDefault(column, "")));
        values.add(String.valueOf(result.getStatus()));
        values.add(text(result.getDeltaVersion()));
        values.add(text(result.getVersionFrom()));
        values.add(text(result.getDeltaFiles()));
        values.add(text(result.getDeltaRows()));
        values.add(text(result.getIcebergEntries()));
        values.add(text(result.getIcebergRows()));
        values.add(diff(result.getIcebergEntries(), result.getDeltaFiles()));
        values.add(diff(result.getIcebergRows(), result.getDeltaRows()));
        values.add(text(result.getDistinctPaths()));
        values.add(text(result.getRepeatedPaths()));
        values.add(text(result.getMissingPaths()));
        values.add(text(result.getExtraPaths()));
        values.add(text(result.getDeltaFilesWithoutStats()));
        values.add(text(result.getZeroRowEntries()));
        values.add(text(result.getZeroRowFootersRead()));
        values.add(text(result.getZeroRowFilesWithRows()));
        values.add(text(result.getHiddenRows()));
        values.add(text(result.getIcebergSnapshotId()));
        values.add(text(result.getMetadataFile()));
        values.add(String.format("%.1f", result.getSeconds()));
        values.add(csvSafe(result.getError()));
        out.println(String.join(",", values));
      }
    }
  }

  private static String text(Object value) {
    return value == null ? "" : String.valueOf(value);
  }

  private static String diff(Long iceberg, Long delta) {
    return iceberg == null || delta == null ? "" : String.valueOf(iceberg - delta);
  }

  private static String csvSafe(String value) {
    if (value == null) {
      return "";
    }
    String oneLine = value.replaceAll("[\\r\\n,\"]", " ").replaceAll("\\s+", " ").trim();
    return oneLine.length() > 300 ? oneLine.substring(0, 300) : oneLine;
  }

  @VisibleForTesting
  static Map<String, Object> summary(List<Result> results, double seconds) {
    Map<String, Long> byStatus = new TreeMap<>();
    results.forEach(result -> byStatus.merge(result.getStatus().name(), 1L, Long::sum));
    List<Map<String, Object>> notOk =
        results.stream()
            .filter(
                result -> result.getStatus() != Status.OK && result.getStatus() != Status.SKIPPED)
            .map(
                result -> {
                  Map<String, Object> entry = new LinkedHashMap<>();
                  entry.put("table", result.name());
                  entry.put("status", result.getStatus().name());
                  entry.put("file_diff", diff(result.getIcebergEntries(), result.getDeltaFiles()));
                  entry.put("row_diff", diff(result.getIcebergRows(), result.getDeltaRows()));
                  entry.put("repeated_paths", result.getRepeatedPaths());
                  entry.put("zero_row_files_with_rows", result.getZeroRowFilesWithRows());
                  entry.put("hidden_rows", result.getHiddenRows());
                  entry.put("error", result.getError());
                  return entry;
                })
            .collect(Collectors.toList());
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("tables", results.size());
    summary.put("not_ok", notOk.size());
    summary.put("seconds", Math.round(seconds));
    summary.put("by_status", byStatus);
    summary.put("not_ok_tables", notOk);
    return summary;
  }
}
