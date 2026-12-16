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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

import org.apache.xtable.model.metadata.TableSyncMetadata;
import org.apache.xtable.utilities.FixZeroRowCounts.Result;

class TestFixZeroRowCounts {

  private static final String SYNC_STATE = "{\"sourceIdentifier\":\"42\"}";

  @Test
  void givesZeroRowEntriesTheRowsInTheirFooters(@TempDir Path dir) throws Exception {
    Configuration conf = new Configuration();
    String location = dir.resolve("events").toString();
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    Table table = new HadoopTables(conf).create(schema, PartitionSpec.unpartitioned(), location);
    Files.write(dir.resolve("events/broken.parquet"), "not parquet".getBytes());
    table
        .newAppend()
        // Synced without stats before the footer fallback: 0 rows recorded, rows in the file.
        .appendFile(dataFile(location, "hidden1", parquetFile(conf, location, "hidden1", 3), 0))
        .appendFile(dataFile(location, "hidden2", parquetFile(conf, location, "hidden2", 5), 0))
        .appendFile(dataFile(location, "empty", parquetFile(conf, location, "empty", 0), 0))
        .appendFile(dataFile(location, "counted", parquetFile(conf, location, "counted", 2), 2))
        .appendFile(dataFile(location, "gone", 10, 0))
        .appendFile(dataFile(location, "broken", 11, 0))
        .set(TableSyncMetadata.XTABLE_METADATA, SYNC_STATE)
        .commit();
    long before = table.currentSnapshot().snapshotId();

    Result dryRun = new FixZeroRowCounts(table, conf, 1, 2).run(true);
    assertEquals(new Result(6, 5, 2, 8, 1, 1, 0), dryRun);
    assertEquals(before, table.currentSnapshot().snapshotId());

    // One entry per commit: two commits, each keeping the sync state.
    Result fixed = new FixZeroRowCounts(table, conf, 1, 2).run(false);
    assertEquals(new Result(6, 5, 2, 8, 1, 1, 2), fixed);
    Map<String, Long> rows = recordCounts(table);
    assertEquals(6, rows.size());
    assertEquals(3L, rows.get("hidden1.parquet"));
    assertEquals(5L, rows.get("hidden2.parquet"));
    assertEquals(0L, rows.get("empty.parquet"));
    assertEquals(2L, rows.get("counted.parquet"));
    assertEquals(0L, rows.get("gone.parquet"));
    assertEquals(0L, rows.get("broken.parquet"));
    assertEquals(
        SYNC_STATE, table.currentSnapshot().summary().get(TableSyncMetadata.XTABLE_METADATA));
    assertEquals(before, table.snapshot(table.currentSnapshot().parentId()).parentId());

    // Nothing left to fix: a second run does not commit.
    assertEquals(
        new Result(6, 3, 0, 0, 1, 1, 0), new FixZeroRowCounts(table, conf, 1, 2).run(false));
  }

  private static Map<String, Long> recordCounts(Table table) throws Exception {
    Map<String, Long> rows = new HashMap<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        String location = task.file().location();
        rows.merge(
            location.substring(location.lastIndexOf('/') + 1),
            task.file().recordCount(),
            Long::sum);
      }
    }
    return rows;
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
}
