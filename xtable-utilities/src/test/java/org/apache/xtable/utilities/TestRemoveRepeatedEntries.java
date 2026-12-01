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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;

import org.apache.xtable.model.metadata.TableSyncMetadata;
import org.apache.xtable.utilities.RemoveRepeatedEntries.Result;

class TestRemoveRepeatedEntries {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "day", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("day").build();

  private static Table create(Path dir, Map<String, String> properties) {
    return new HadoopTables(new Configuration()).create(SCHEMA, SPEC, properties, dir.toString());
  }

  private static ByteBuffer bound(int value) {
    return Conversions.toByteBuffer(Types.IntegerType.get(), value);
  }

  private static DataFile file(String name, String day, long rows) {
    return DataFiles.builder(SPEC)
        .withPath("/data/day=" + day + "/" + name + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withPartitionPath("day=" + day)
        .withFileSizeInBytes(100)
        .withMetrics(
            new Metrics(
                rows,
                Collections.singletonMap(1, 40L),
                Collections.singletonMap(1, rows),
                Collections.singletonMap(1, 0L),
                null,
                Collections.singletonMap(1, bound(1)),
                Collections.singletonMap(1, bound((int) rows))))
        .build();
  }

  private static Map<String, DataFile> lastEntryByPath(Table table, Map<String, Integer> counts)
      throws IOException {
    Map<String, DataFile> files = new HashMap<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().includeColumnStats().planFiles()) {
      for (FileScanTask task : tasks) {
        counts.merge(task.file().location(), 1, Integer::sum);
        files.put(task.file().location(), task.file().copy());
      }
    }
    return files;
  }

  @Test
  void removesRepeatedEntriesInBatchesAndKeepsStatsAndSyncState(@TempDir Path dir)
      throws IOException {
    Table table = create(dir, Collections.emptyMap());
    DataFile a = file("a", "1", 10);
    DataFile b = file("b", "2", 20);
    DataFile c = file("c", "2", 30);
    table.newAppend().appendFile(a).appendFile(b).appendFile(c).commit();
    // Two runs that both added a and b, as a retried concurrent sync leaves them.
    table
        .newAppend()
        .appendFile(a)
        .appendFile(b)
        .set(TableSyncMetadata.XTABLE_METADATA, "{\"sourceIdentifier\":\"7\"}")
        .commit();

    Result result = new RemoveRepeatedEntries(table, 1).run(false);

    assertEquals(new Result(5, 2, 2, 2), result);
    table.refresh();
    Map<String, Integer> counts = new HashMap<>();
    Map<String, DataFile> files = lastEntryByPath(table, counts);
    assertEquals(1, (int) counts.get(a.location()));
    assertEquals(1, (int) counts.get(b.location()));
    assertEquals(1, (int) counts.get(c.location()));
    assertEquals(3, counts.size());
    DataFile repaired = files.get(b.location());
    assertEquals(20, repaired.recordCount());
    assertEquals(SPEC.specId(), repaired.specId());
    assertEquals("2", repaired.partition().get(0, String.class));
    assertEquals(b.lowerBounds(), repaired.lowerBounds());
    assertEquals(b.upperBounds(), repaired.upperBounds());
    assertEquals(b.valueCounts(), repaired.valueCounts());
    assertEquals(
        "{\"sourceIdentifier\":\"7\"}",
        table.currentSnapshot().summary().get(TableSyncMetadata.XTABLE_METADATA));
  }

  @Test
  void leavesTablesWithoutRepeatsAlone(@TempDir Path dir) throws IOException {
    Table table = create(dir, Collections.emptyMap());
    table.newAppend().appendFile(file("a", "1", 10)).appendFile(file("b", "2", 20)).commit();
    long snapshot = table.currentSnapshot().snapshotId();

    assertEquals(new Result(2, 0, 0, 0), new RemoveRepeatedEntries(table, 100).run(false));
    table.refresh();
    assertEquals(snapshot, table.currentSnapshot().snapshotId());
  }

  @Test
  void dryRunCommitsNothing(@TempDir Path dir) throws IOException {
    Table table = create(dir, Collections.emptyMap());
    DataFile a = file("a", "1", 10);
    table.newAppend().appendFile(a).commit();
    table.newAppend().appendFile(a).commit();
    long snapshot = table.currentSnapshot().snapshotId();

    assertEquals(new Result(2, 1, 1, 0), new RemoveRepeatedEntries(table, 100).run(true));
    table.refresh();
    assertEquals(snapshot, table.currentSnapshot().snapshotId());
  }

  @Test
  void refusesTablesWithDeleteFiles(@TempDir Path dir) {
    Table table = create(dir, Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
    DataFile a = file("a", "1", 10);
    table.newAppend().appendFile(a).commit();
    table.newAppend().appendFile(a).commit();
    table
        .newRowDelta()
        .addDeletes(
            FileMetadata.deleteFileBuilder(SPEC)
                .ofPositionDeletes()
                .withPath("/data/day=1/a-deletes.parquet")
                .withFormat(FileFormat.PARQUET)
                .withPartitionPath("day=1")
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build())
        .commit();

    assertThrows(
        IllegalStateException.class, () -> new RemoveRepeatedEntries(table, 100).run(false));
  }
}
