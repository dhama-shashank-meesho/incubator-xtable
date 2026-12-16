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
 
package org.apache.xtable.delta;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.xtable.exception.ReadException;
import org.apache.xtable.model.schema.InternalField;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.schema.InternalType;
import org.apache.xtable.model.stat.ColumnStat;
import org.apache.xtable.model.stat.FileStats;
import org.apache.xtable.model.stat.Range;

public class TestDeltaParquetFooterStatsReader {
  @TempDir java.nio.file.Path tempDir;

  private final DeltaParquetFooterStatsReader reader =
      new DeltaParquetFooterStatsReader(new Configuration());

  @Test
  void readsStatsFromFooter() throws Exception {
    MessageType parquetSchema =
        Types.buildMessage()
            // "id" is written under its column mapping physical name
            .required(PrimitiveTypeName.INT64)
            .named("col-1")
            .optional(PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.decimalType(2, 9))
            .named("price")
            .required(PrimitiveTypeName.INT96)
            .named("legacy_ts")
            .requiredGroup()
            .required(PrimitiveTypeName.INT32)
            .named("x")
            .named("s")
            .named("record");
    String path = tempDir.resolve("data.parquet").toString();
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new Path(path)).withType(parquetSchema).build()) {
      SimpleGroupFactory groups = new SimpleGroupFactory(parquetSchema);
      writer.write(row(groups, 5L, "b", 1050, 7));
      writer.write(row(groups, 1L, null, 99, 3));
      writer.write(row(groups, 9L, "a", 2000, 5));
    }

    InternalField id = field("id", null, InternalType.LONG, "col-1");
    InternalField name = field("name", null, InternalType.STRING, null);
    InternalField price =
        field(
            "price",
            null,
            InternalType.DECIMAL,
            null,
            Collections.singletonMap(InternalSchema.MetadataKey.DECIMAL_SCALE, 2));
    InternalField legacyTs = field("legacy_ts", null, InternalType.TIMESTAMP, null);
    InternalField x = field("x", "s", InternalType.INT, null);
    InternalField s =
        InternalField.builder()
            .name("s")
            .schema(
                InternalSchema.builder()
                    .name("struct")
                    .dataType(InternalType.RECORD)
                    .fields(Collections.singletonList(x))
                    .build())
            .build();

    FileStats stats = reader.readStats(path, Arrays.asList(id, name, price, legacyTs, s, x));

    assertEquals(3, stats.getNumRecords());
    Map<String, ColumnStat> statsByPath =
        stats.getColumnStats().stream()
            .collect(Collectors.toMap(stat -> stat.getField().getPath(), Function.identity()));
    assertEquals(Range.vector(1L, 9L), statsByPath.get("id").getRange());
    assertEquals(Range.vector("a", "b"), statsByPath.get("name").getRange());
    assertEquals(1, statsByPath.get("name").getNumNulls());
    assertEquals(
        Range.vector(new BigDecimal("0.99"), new BigDecimal("20.00")),
        statsByPath.get("price").getRange());
    assertEquals(Range.vector(3, 7), statsByPath.get("s.x").getRange());
    assertEquals(4, statsByPath.size(), "INT96 and struct fields should have no stats");
  }

  @Test
  void limitsColumnStatsToFirstColumnsInFile() throws Exception {
    MessageType parquetSchema =
        Types.buildMessage()
            .required(PrimitiveTypeName.INT64)
            .named("a")
            .required(PrimitiveTypeName.INT64)
            .named("b")
            .required(PrimitiveTypeName.INT64)
            .named("c")
            .named("record");
    String path = tempDir.resolve("wide.parquet").toString();
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new Path(path)).withType(parquetSchema).build()) {
      SimpleGroupFactory groups = new SimpleGroupFactory(parquetSchema);
      writer.write(groups.newGroup().append("a", 1L).append("b", 2L).append("c", 3L));
      writer.write(groups.newGroup().append("a", 4L).append("b", 5L).append("c", 6L));
    }
    // the partition column is not stored in the file, so it must not use up the limit
    List<InternalField> fields =
        Arrays.asList(
            field("dt", null, InternalType.DATE, null),
            field("a", null, InternalType.LONG, null),
            field("b", null, InternalType.LONG, null),
            field("c", null, InternalType.LONG, null));
    Configuration conf = new Configuration();

    FileStats limited = new DeltaParquetFooterStatsReader(conf, 2).readStats(path, fields);
    assertEquals(2, limited.getNumRecords());
    assertEquals(
        Arrays.asList("a", "b"),
        limited.getColumnStats().stream()
            .map(stat -> stat.getField().getPath())
            .collect(Collectors.toList()));

    FileStats countOnly = new DeltaParquetFooterStatsReader(conf, 0).readStats(path, fields);
    assertEquals(2, countOnly.getNumRecords());
    assertTrue(countOnly.getColumnStats().isEmpty());

    FileStats unlimited = new DeltaParquetFooterStatsReader(conf, -1).readStats(path, fields);
    assertEquals(3, unlimited.getColumnStats().size());
  }

  @Test
  void missingFileYieldsEmptyStats() {
    // Nothing to hide: a file that no longer exists does not stop the table from syncing.
    FileStats stats =
        reader.readStats(
            tempDir.resolve("missing.parquet").toString(),
            Collections.singletonList(field("id", null, InternalType.LONG, null)));
    assertEquals(0, stats.getNumRecords());
    assertTrue(stats.getColumnStats().isEmpty());
  }

  @Test
  void unreadableFooterFailsInsteadOfZeroRows() throws Exception {
    // A file recorded with 0 rows is skipped by query engines on filtered reads: fail instead.
    java.nio.file.Path notParquet = tempDir.resolve("not.parquet");
    java.nio.file.Files.write(notParquet, "not a parquet file".getBytes());
    ReadException e =
        assertThrows(
            ReadException.class,
            () ->
                new DeltaParquetFooterStatsReader(new Configuration(), -1, 2, 1)
                    .readStats(
                        notParquet.toString(),
                        Collections.singletonList(field("id", null, InternalType.LONG, null))));
    assertTrue(e.getMessage().contains("after 2 attempt(s)"), e.getMessage());
  }

  @Test
  void retriesAFooterThatFailsToRead() throws Exception {
    String path = "flaky://" + writeIds(tempDir.resolve("ids.parquet").toString(), 4);
    Configuration conf = new Configuration();
    conf.set("fs.flaky.impl", FlakyFileSystem.class.getName());
    conf.setBoolean("fs.flaky.impl.disable.cache", true);
    List<InternalField> fields =
        Collections.singletonList(field("id", null, InternalType.LONG, null));

    FlakyFileSystem.failures.set(2);
    FileStats stats = new DeltaParquetFooterStatsReader(conf, -1, 3, 1).readStats(path, fields);
    assertEquals(4, stats.getNumRecords());

    FlakyFileSystem.failures.set(3);
    ReadException e =
        assertThrows(
            ReadException.class,
            () -> new DeltaParquetFooterStatsReader(conf, -1, 3, 1).readStats(path, fields));
    assertTrue(e.getMessage().contains("after 3 attempt(s)"), e.getMessage());
  }

  private static String writeIds(String path, int rows) throws IOException {
    MessageType type =
        Types.buildMessage().required(PrimitiveTypeName.INT64).named("id").named("m");
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new Path(path)).withType(type).build()) {
      SimpleGroupFactory groups = new SimpleGroupFactory(type);
      for (long i = 0; i < rows; i++) {
        writer.write(groups.newGroup().append("id", i));
      }
    }
    return path;
  }

  /** Local files whose opens fail while {@code failures} is positive. */
  public static class FlakyFileSystem extends RawLocalFileSystem {
    static final AtomicInteger failures = new AtomicInteger();

    @Override
    public URI getUri() {
      return URI.create("flaky:///");
    }

    @Override
    public FSDataInputStream open(Path f, int bufferSize) throws IOException {
      if (failures.getAndDecrement() > 0) {
        throw new IOException("transient failure");
      }
      return super.open(f, bufferSize);
    }
  }

  private static Group row(SimpleGroupFactory groups, long id, String name, int price, int x) {
    Group group = groups.newGroup().append("col-1", id);
    if (name != null) {
      group.append("name", name);
    }
    group.append("price", price).append("legacy_ts", Binary.fromConstantByteArray(new byte[12]));
    group.addGroup("s").append("x", x);
    return group;
  }

  private static InternalField field(
      String name, String parentPath, InternalType type, String storageName) {
    return field(name, parentPath, type, storageName, null);
  }

  private static InternalField field(
      String name,
      String parentPath,
      InternalType type,
      String storageName,
      Map<InternalSchema.MetadataKey, Object> metadata) {
    return InternalField.builder()
        .name(name)
        .parentPath(parentPath)
        .storageName(storageName)
        .schema(
            InternalSchema.builder()
                .name(type.name())
                .dataType(type)
                .isNullable(true)
                .metadata(metadata)
                .build())
        .build();
  }
}
