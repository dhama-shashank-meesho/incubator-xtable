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

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import lombok.Value;
import lombok.extern.log4j.Log4j2;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;
import org.apache.hadoop.conf.Configuration;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;

import org.apache.xtable.model.metadata.TableSyncMetadata;

/**
 * Removes the repeated data file entries of an Iceberg copy without reading its Delta source.
 *
 * <p>For every data file path the current snapshot lists more than once, a commit deletes all
 * entries of the path and adds the file back once, with the stats of one of its entries. Paths
 * listed once are not touched, and every commit carries the current snapshot's {@code
 * XTABLE_METADATA}, so the copy stays synced to the same Delta version. Files missing from the copy
 * or no longer in Delta are left alone: a full sync ({@code RunSync --fullSync}) fixes those, but
 * holds every file of the table in memory. Here memory is the set of paths plus one batch of
 * entries, so this suits tables too big for a full sync.
 *
 * <p>Paths are repaired in batches of {@code --batchSize}, one commit each; after every commit each
 * repaired path is listed once and nothing else changed, so a run that stops half way can simply be
 * started again. Each commit fails if anything else committed to the table since the previous one.
 * Tables with delete files are refused: a re-added data file gets a newer sequence number than its
 * delete files, which would stop applying to it.
 *
 * <pre>
 * java -cp xtable.jar org.apache.xtable.utilities.RemoveRepeatedEntries --tablePath gs://bucket/table
 * </pre>
 */
@Log4j2
public class RemoveRepeatedEntries {

  private static final Options OPTIONS =
      new Options()
          .addRequiredOption(
              "t", "tablePath", true, "Base path of the table (the Iceberg metadata is under it)")
          .addOption("b", "batchSize", true, "Paths repaired per commit (default 300000)")
          .addOption("n", "dryRun", false, "Count the repeated entries and stop")
          .addOption("p", "hadoopConfig", true, "Hadoop config xml overriding the defaults")
          .addOption("h", "help", false, "Displays this help");

  @Value
  static class Result {
    long entries;
    long repeatedPaths;
    /** Entries beyond the first of each path: what the repair removes. */
    long extraEntries;

    int commits;
  }

  private final Table table;
  private final int batchSize;

  RemoveRepeatedEntries(Table table, int batchSize) {
    this.table = table;
    this.batchSize = batchSize;
  }

  public static void main(String[] args) throws Exception {
    CommandLine cmd;
    try {
      cmd = new DefaultParser().parse(OPTIONS, args);
    } catch (ParseException e) {
      new HelpFormatter().printHelp("RemoveRepeatedEntries", OPTIONS, true);
      System.exit(2);
      return;
    }
    if (cmd.hasOption("h")) {
      new HelpFormatter().printHelp("RemoveRepeatedEntries", OPTIONS, true);
      return;
    }
    // Iceberg warns once per extra entry it deletes from a manifest: millions on a doubled table.
    Configurator.setLevel("org.apache.iceberg.ManifestFilterManager", Level.ERROR);
    Configuration hadoopConf =
        RunSync.loadHadoopConf(RunSync.getCustomConfigurations(cmd.getOptionValue("p")));
    Table table = new HadoopTables(hadoopConf).load(cmd.getOptionValue("t"));
    Result result =
        new RemoveRepeatedEntries(table, Integer.parseInt(cmd.getOptionValue("b", "300000")))
            .run(cmd.hasOption("n"));
    log.info(
        "Repair done: {} repeated entries of {} paths removed in {} commit(s)",
        result.getCommits() > 0 ? result.getExtraEntries() : 0,
        result.getCommits() > 0 ? result.getRepeatedPaths() : 0,
        result.getCommits());
  }

  Result run(boolean dryRun) throws IOException {
    Snapshot base = table.currentSnapshot();
    if (base == null) {
      log.info("{} has no snapshot", table.location());
      return new Result(0, 0, 0, 0);
    }
    String deleteFiles = base.summary().get(SnapshotSummary.TOTAL_DELETE_FILES_PROP);
    if (deleteFiles != null && !"0".equals(deleteFiles)) {
      throw new IllegalStateException(
          table.location()
              + " has delete files; re-added data files would escape them. Use a full sync.");
    }

    Map<String, Integer> entriesByPath = new HashMap<>();
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(base.snapshotId()).planFiles()) {
      for (FileScanTask task : tasks) {
        entriesByPath.merge(task.file().location(), 1, Integer::sum);
      }
    }
    long entries = entriesByPath.values().stream().mapToLong(Integer::longValue).sum();
    Set<String> repeated =
        entriesByPath.entrySet().stream()
            .filter(e -> e.getValue() > 1)
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    long extraEntries = entries - entriesByPath.size();
    entriesByPath.clear();
    log.info(
        "{} lists {} entries; {} paths are listed more than once ({} extra entries)",
        table.location(),
        entries,
        repeated.size(),
        extraEntries);
    if (repeated.isEmpty() || dryRun) {
      return new Result(entries, repeated.size(), extraEntries, 0);
    }

    String syncState = base.summary().get(TableSyncMetadata.XTABLE_METADATA);
    long total = repeated.size();
    long expectedSnapshot = base.snapshotId();
    int commits = 0;
    while (!repeated.isEmpty()) {
      table.refresh();
      long current = table.currentSnapshot().snapshotId();
      if (current != expectedSnapshot) {
        throw new IllegalStateException(
            "Snapshot " + current + " was committed by someone else during the repair; stopping");
      }
      List<DataFile> batch = takeBatch(repeated);
      if (batch.isEmpty()) {
        throw new IllegalStateException(
            repeated.size() + " repeated paths are no longer listed in " + table.location());
      }
      OverwriteFiles overwrite =
          table
              .newOverwrite()
              .validateFromSnapshot(expectedSnapshot)
              .validateNoConflictingData()
              .validateNoConflictingDeletes();
      for (DataFile file : batch) {
        // No manifest location: the delete removes every entry of the path, in every manifest.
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
          "Committed snapshot {}: {} of {} repeated paths are listed once",
          expectedSnapshot,
          total - repeated.size(),
          total);
    }
    return new Result(entries, total, extraEntries, commits);
  }

  /** One entry of up to batchSize paths still listed more than once; removes them from the set. */
  private List<DataFile> takeBatch(Set<String> repeated) throws IOException {
    List<DataFile> batch = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().includeColumnStats().planFiles()) {
      for (FileScanTask task : tasks) {
        DataFile file = task.file();
        if (repeated.remove(file.location())) {
          batch.add(DataFiles.builder(table.specs().get(file.specId())).copy(file).build());
          if (batch.size() >= batchSize) {
            break;
          }
        }
      }
    }
    return batch;
  }
}
