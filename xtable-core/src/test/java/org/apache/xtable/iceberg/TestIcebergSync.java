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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import lombok.SneakyThrows;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import org.apache.iceberg.CombinedScanTask;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;

import org.apache.xtable.ITConversionController;
import org.apache.xtable.conversion.TargetTable;
import org.apache.xtable.model.InternalSnapshot;
import org.apache.xtable.model.InternalTable;
import org.apache.xtable.model.metadata.TableSyncMetadata;
import org.apache.xtable.model.schema.InternalField;
import org.apache.xtable.model.schema.InternalPartitionField;
import org.apache.xtable.model.schema.InternalSchema;
import org.apache.xtable.model.schema.InternalType;
import org.apache.xtable.model.schema.PartitionTransformType;
import org.apache.xtable.model.stat.PartitionValue;
import org.apache.xtable.model.stat.Range;
import org.apache.xtable.model.storage.DataLayoutStrategy;
import org.apache.xtable.model.storage.FileFormat;
import org.apache.xtable.model.storage.InternalDataFile;
import org.apache.xtable.model.storage.InternalFilesDiff;
import org.apache.xtable.model.storage.PartitionFileGroup;
import org.apache.xtable.model.storage.TableFormat;
import org.apache.xtable.model.sync.SyncResult;
import org.apache.xtable.schema.SchemaFieldFinder;
import org.apache.xtable.spi.extractor.DataFileIterator;
import org.apache.xtable.spi.extractor.StreamedSnapshot;
import org.apache.xtable.spi.sync.TableFormatSync;

/**
 * Validates that the metadata for the table is properly created/updated. {@link
 * ITConversionController} validates that the table and its data can be properly read.
 */
@Execution(ExecutionMode.SAME_THREAD)
public class TestIcebergSync {
  private static final Random RANDOM = new Random();
  private static final Instant LAST_COMMIT_TIME = Instant.ofEpochSecond(1000);
  private static final Configuration CONFIGURATION = new Configuration();

  @TempDir public static Path tempDir;

  private final IcebergSchemaExtractor mockSchemaExtractor =
      Mockito.mock(IcebergSchemaExtractor.class);
  private final IcebergPartitionSpecExtractor mockPartitionSpecExtractor =
      Mockito.mock(IcebergPartitionSpecExtractor.class);
  private final IcebergSchemaSync mockSchemaSync = Mockito.mock(IcebergSchemaSync.class);
  private final IcebergPartitionSpecSync mockPartitionSpecSync =
      Mockito.mock(IcebergPartitionSpecSync.class);
  private final IcebergColumnStatsConverter mockColumnStatsConverter =
      Mockito.mock(IcebergColumnStatsConverter.class);
  private IcebergConversionTarget conversionTarget;

  private final InternalSchema internalSchema =
      InternalSchema.builder()
          .dataType(InternalType.RECORD)
          .name("parent")
          .fields(
              Arrays.asList(
                  InternalField.builder()
                      .name("timestamp_field")
                      .schema(
                          InternalSchema.builder()
                              .name("long")
                              .dataType(InternalType.TIMESTAMP_NTZ)
                              .build())
                      .build(),
                  InternalField.builder()
                      .name("date_field")
                      .schema(
                          InternalSchema.builder().name("int").dataType(InternalType.DATE).build())
                      .build(),
                  InternalField.builder()
                      .name("group_id")
                      .schema(
                          InternalSchema.builder().name("int").dataType(InternalType.INT).build())
                      .build(),
                  InternalField.builder()
                      .name("record")
                      .schema(
                          InternalSchema.builder()
                              .name("nested")
                              .dataType(InternalType.RECORD)
                              .fields(
                                  Collections.singletonList(
                                      InternalField.builder()
                                          .name("string_field")
                                          .parentPath("record")
                                          .schema(
                                              InternalSchema.builder()
                                                  .name("string")
                                                  .dataType(InternalType.STRING)
                                                  .build())
                                          .build()))
                              .build())
                      .build()))
          .build();
  private final Schema icebergSchema =
      new Schema(
          Types.NestedField.required(3, "timestamp_field", Types.TimestampType.withoutZone()),
          Types.NestedField.required(2, "date_field", Types.DateType.get()),
          Types.NestedField.required(1, "group_id", Types.IntegerType.get()),
          Types.NestedField.required(
              4,
              "record",
              Types.StructType.of(
                  Types.NestedField.required(5, "string_field", Types.StringType.get()))));
  private Path basePath;
  private String tableName;

  @BeforeEach
  public void setup() throws IOException {
    tableName = "test-" + UUID.randomUUID();
    basePath = tempDir.resolve(tableName);
    Files.createDirectories(basePath);
    conversionTarget = getConversionTarget();
  }

  private IcebergConversionTarget getConversionTarget() {
    return getConversionTarget(
        IcebergDataFileUpdatesSync.of(
            mockColumnStatsConverter, IcebergPartitionValueConverter.getInstance()));
  }

  private IcebergConversionTarget getConversionTarget(
      IcebergDataFileUpdatesSync dataFileUpdatesSync) {
    return new IcebergConversionTarget(
        TargetTable.builder()
            .basePath(basePath.toString())
            .name(tableName)
            .metadataRetention(Duration.of(1, ChronoUnit.HOURS))
            .formatName(TableFormat.ICEBERG)
            .build(),
        CONFIGURATION,
        mockSchemaExtractor,
        mockSchemaSync,
        mockPartitionSpecExtractor,
        mockPartitionSpecSync,
        dataFileUpdatesSync,
        IcebergTableManager.of(CONFIGURATION));
  }

  @Test
  public void testCreateSnapshotControlFlow() throws Exception {
    // Test two iterations of the iceberg snapshot flow
    List<InternalField> fields2 = new ArrayList<>(internalSchema.getFields());
    fields2.add(
        InternalField.builder()
            .name("long_field")
            .schema(InternalSchema.builder().name("long").dataType(InternalType.LONG).build())
            .build());
    InternalSchema schema2 = internalSchema.toBuilder().fields(fields2).build();
    List<Types.NestedField> fields = new ArrayList<>(icebergSchema.columns());
    fields.add(Types.NestedField.of(6, false, "long_field", Types.LongType.get()));
    Schema icebergSchema2 = new Schema(fields);
    InternalTable table1 =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);
    InternalTable table2 = getInternalTable(tableName, basePath, schema2, null, LAST_COMMIT_TIME);

    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList());
    InternalSnapshot snapshot1 = buildSnapshot(table1, "0", dataFile1, dataFile2);
    InternalSnapshot snapshot2 = buildSnapshot(table2, "1", dataFile2, dataFile3);
    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    when(mockSchemaExtractor.toIceberg(schema2)).thenReturn(icebergSchema2);
    ArgumentCaptor<Schema> partitionSpecSchemaArgumentCaptor =
        ArgumentCaptor.forClass(Schema.class);
    when(mockPartitionSpecExtractor.toIceberg(
            eq(null), partitionSpecSchemaArgumentCaptor.capture()))
        .thenReturn(PartitionSpec.unpartitioned())
        .thenReturn(PartitionSpec.unpartitioned())
        .thenReturn(PartitionSpec.unpartitioned());
    mockColStatsForFile(dataFile1, 2);
    mockColStatsForFile(dataFile2, 2);
    mockColStatsForFile(dataFile3, 1);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);
    validateIcebergTable(
        tableName, table1, Sets.newHashSet(dataFile1, dataFile2), null, icebergSchema);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot2);
    validateIcebergTable(
        tableName, table2, Sets.newHashSet(dataFile2, dataFile3), null, icebergSchema);

    ArgumentCaptor<Transaction> transactionArgumentCaptor =
        ArgumentCaptor.forClass(Transaction.class);
    ArgumentCaptor<Schema> schemaArgumentCaptor = ArgumentCaptor.forClass(Schema.class);
    ArgumentCaptor<PartitionSpec> partitionSpecArgumentCaptor =
        ArgumentCaptor.forClass(PartitionSpec.class);

    verify(mockSchemaSync, times(1))
        .sync(
            schemaArgumentCaptor.capture(),
            schemaArgumentCaptor.capture(),
            transactionArgumentCaptor.capture());
    verify(mockPartitionSpecSync, times(2))
        .sync(
            partitionSpecArgumentCaptor.capture(),
            partitionSpecArgumentCaptor.capture(),
            transactionArgumentCaptor.capture());
    verify(mockColumnStatsConverter, times(3)).toIceberg(any(Schema.class), anyLong(), anyList());

    // check that the correct schema is used in calls to the mocks
    // Since we're using a mockSchemaSync we don't expect the table schema used by the partition
    // sync to actually change
    assertTrue(
        partitionSpecSchemaArgumentCaptor.getAllValues().stream()
            .allMatch(capturedSchema -> capturedSchema.sameSchema(icebergSchema)));
    // second snapshot sync will evolve the schema
    assertTrue(schemaArgumentCaptor.getAllValues().get(0).sameSchema(icebergSchema));
    assertTrue(schemaArgumentCaptor.getAllValues().get(1).sameSchema(icebergSchema2));
    // check that the correct partition spec is used in calls to the mocks
    assertTrue(
        partitionSpecArgumentCaptor.getAllValues().stream()
            .allMatch(
                capturedPartitionSpec ->
                    capturedPartitionSpec.equals(PartitionSpec.unpartitioned())));
    // validate that a single transaction object was used when updating the schema and partition
    // specs for a given snapshot sync
    assertSame(
        transactionArgumentCaptor.getAllValues().get(0),
        transactionArgumentCaptor.getAllValues().get(2));
    // validate that transactions are different between runs
    assertNotSame(
        transactionArgumentCaptor.getAllValues().get(1),
        transactionArgumentCaptor.getAllValues().get(2));
  }

  @Test
  public void testIncompleteWriteRollback() throws Exception {
    List<InternalField> fields2 = new ArrayList<>(internalSchema.getFields());
    fields2.add(
        InternalField.builder()
            .name("long_field")
            .schema(InternalSchema.builder().name("long").dataType(InternalType.LONG).build())
            .build());
    InternalSchema schema2 = internalSchema.toBuilder().fields(fields2).build();
    List<Types.NestedField> fields = new ArrayList<>(icebergSchema.columns());
    fields.add(Types.NestedField.of(6, false, "long_field", Types.LongType.get()));
    Schema icebergSchema2 = new Schema(fields);
    InternalTable table1 =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);
    InternalTable table2 =
        getInternalTable(tableName, basePath, schema2, null, LAST_COMMIT_TIME.plusMillis(100000L));

    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList());
    InternalDataFile dataFile4 = getDataFile(4, Collections.emptyList());
    InternalSnapshot snapshot1 = buildSnapshot(table1, "0", dataFile1, dataFile2);
    InternalSnapshot snapshot2 = buildSnapshot(table2, "1", dataFile2, dataFile3);
    InternalSnapshot snapshot3 = buildSnapshot(table2, "2", dataFile3, dataFile4);
    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    when(mockSchemaExtractor.toIceberg(schema2)).thenReturn(icebergSchema2);
    ArgumentCaptor<Schema> partitionSpecSchemaArgumentCaptor =
        ArgumentCaptor.forClass(Schema.class);
    when(mockPartitionSpecExtractor.toIceberg(
            eq(null), partitionSpecSchemaArgumentCaptor.capture()))
        .thenReturn(PartitionSpec.unpartitioned())
        .thenReturn(PartitionSpec.unpartitioned())
        .thenReturn(PartitionSpec.unpartitioned());
    mockColStatsForFile(dataFile1, 2);
    mockColStatsForFile(dataFile2, 2);
    mockColStatsForFile(dataFile3, 2);
    mockColStatsForFile(dataFile4, 1);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);
    long snapshotIdBeforeCorruption = getTable(basePath).currentSnapshot().snapshotId();
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot2);
    String manifestFile =
        new HadoopTables(CONFIGURATION)
            .load(basePath.toString())
            .currentSnapshot()
            .manifestListLocation();
    Files.delete(Paths.get(URI.create(manifestFile)));

    Optional<Instant> actual =
        getConversionTarget().getTableMetadata().map(TableSyncMetadata::getLastInstantSynced);
    // assert that the last commit is rolled back and the metadata is removed
    assertFalse(actual.isPresent());
    // get a new iceberg sync to make sure table is re-read from disk and no metadata is cached
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot3);
    validateIcebergTable(
        tableName, table2, Sets.newHashSet(dataFile3, dataFile4), null, icebergSchema);
    // Validate Iceberg table state
    Table table = getTable(basePath);
    assertEquals(4, table.history().size());
    assertEquals(snapshotIdBeforeCorruption, table.currentSnapshot().parentId());
  }

  /**
   * Reproduces the production failure mode where a leaf manifest .avro is deleted from object
   * storage (e.g., GCS bucket lifecycle removing the noncurrent generation after N days) but the
   * manifest list still references it. The original {@code rollbackCorruptCommits} only probed the
   * manifest list itself and would let execution proceed into {@code planFiles()}, which then
   * failed with NotFoundException. Verifies the extended check rolls back to the previous snapshot
   * and the next sync succeeds.
   */
  @Test
  public void testLeafManifestMissingRollback() throws Exception {
    InternalTable table1 =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);
    InternalTable table2 =
        getInternalTable(
            tableName, basePath, internalSchema, null, LAST_COMMIT_TIME.plusMillis(100000L));

    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList());
    InternalDataFile dataFile4 = getDataFile(4, Collections.emptyList());
    InternalSnapshot snapshot1 = buildSnapshot(table1, "0", dataFile1, dataFile2);
    InternalSnapshot snapshot2 = buildSnapshot(table2, "1", dataFile2, dataFile3);
    InternalSnapshot snapshot3 = buildSnapshot(table2, "2", dataFile3, dataFile4);
    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    ArgumentCaptor<Schema> partitionSpecSchemaArgumentCaptor =
        ArgumentCaptor.forClass(Schema.class);
    when(mockPartitionSpecExtractor.toIceberg(
            eq(null), partitionSpecSchemaArgumentCaptor.capture()))
        .thenReturn(PartitionSpec.unpartitioned())
        .thenReturn(PartitionSpec.unpartitioned())
        .thenReturn(PartitionSpec.unpartitioned());
    mockColStatsForFile(dataFile1, 2);
    mockColStatsForFile(dataFile2, 2);
    mockColStatsForFile(dataFile3, 2);
    mockColStatsForFile(dataFile4, 1);

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);
    long snapshotIdBeforeCorruption = getTable(basePath).currentSnapshot().snapshotId();
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot2);

    // Delete one of the leaf manifests of the current snapshot to simulate lifecycle deletion.
    Table tableAfterSnapshot2 = new HadoopTables(CONFIGURATION).load(basePath.toString());
    String victimManifest =
        tableAfterSnapshot2.currentSnapshot().allManifests(tableAfterSnapshot2.io()).get(0).path();
    Files.delete(Paths.get(URI.create(victimManifest)));

    // The next sync should detect the corruption during init() (rollbackCorruptCommits), roll
    // back to the snapshot before snapshot2, and clear the XTable metadata so the next sync round
    // performs a full snapshot sync.
    Optional<Instant> actual =
        getConversionTarget().getTableMetadata().map(TableSyncMetadata::getLastInstantSynced);
    assertFalse(actual.isPresent());

    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot3);
    validateIcebergTable(
        tableName, table2, Sets.newHashSet(dataFile3, dataFile4), null, icebergSchema);
    Table table = getTable(basePath);
    assertEquals(4, table.history().size());
    assertEquals(snapshotIdBeforeCorruption, table.currentSnapshot().parentId());
  }

  /**
   * When the only snapshot is unreadable there is nothing to roll back to. Syncing on top of it
   * would carry the missing manifest forward, so initialization must fail instead.
   */
  @Test
  public void testUnrecoverableManifestLossFails() throws Exception {
    InternalTable table1 =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalSnapshot snapshot1 = buildSnapshot(table1, "0", dataFile1, dataFile2);
    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    when(mockPartitionSpecExtractor.toIceberg(eq(null), any()))
        .thenReturn(PartitionSpec.unpartitioned());
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);

    Table table = new HadoopTables(CONFIGURATION).load(basePath.toString());
    long snapshotId = table.currentSnapshot().snapshotId();
    String manifest = table.currentSnapshot().allManifests(table.io()).get(0).path();
    Files.delete(Paths.get(URI.create(manifest)));

    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> getConversionTarget().getTableMetadata());
    assertTrue(e.getMessage().contains("no earlier snapshot to roll back to"));
    assertEquals(snapshotId, getTable(basePath).currentSnapshot().snapshotId());
  }

  @Test
  public void testTimestampPartitioning() throws Exception {
    // test partition filtering
    InternalPartitionField partitionField =
        InternalPartitionField.builder()
            .sourceField(
                SchemaFieldFinder.getInstance().findFieldByPath(internalSchema, "timestamp_field"))
            .transformType(PartitionTransformType.DAY)
            .build();

    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            internalSchema,
            Collections.singletonList(partitionField),
            LAST_COMMIT_TIME);

    List<PartitionValue> partitionValues1 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(partitionField)
                .range(Range.scalar(Instant.parse("2022-10-01T00:00:00.00Z").toEpochMilli()))
                .build());
    List<PartitionValue> partitionValues2 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(partitionField)
                .range(Range.scalar(Instant.parse("2022-10-03T00:00:00.00Z").toEpochMilli()))
                .build());
    InternalDataFile dataFile1 = getDataFile(1, partitionValues1);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues1);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues2);
    InternalSnapshot snapshot = buildSnapshot(table, "0", dataFile1, dataFile2, dataFile3);

    when(mockSchemaExtractor.toIceberg(internalSchema))
        .thenReturn(icebergSchema)
        .thenReturn(icebergSchema);
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(icebergSchema)
            .day(partitionField.getSourceField().getName())
            .build();
    ArgumentCaptor<Schema> schemaArgumentCaptor = ArgumentCaptor.forClass(Schema.class);
    when(mockPartitionSpecExtractor.toIceberg(
            eq(Collections.singletonList(partitionField)), schemaArgumentCaptor.capture()))
        .thenReturn(partitionSpec);
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    mockColStatsForFile(dataFile3, 1);
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot);

    assertTrue(schemaArgumentCaptor.getValue().sameSchema(icebergSchema));
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile1, dataFile2),
        Expressions.and(
            Expressions.greaterThanOrEqual(
                partitionField.getSourceField().getName(), "2022-10-01T00:00"),
            Expressions.lessThan(partitionField.getSourceField().getName(), "2022-10-02T00:00")),
        icebergSchema);
  }

  @Test
  public void testDatePartitioning() throws Exception {
    // test partition filtering
    InternalPartitionField partitionField =
        InternalPartitionField.builder()
            .sourceField(
                SchemaFieldFinder.getInstance().findFieldByPath(internalSchema, "date_field"))
            .transformType(PartitionTransformType.DAY)
            .build();

    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            internalSchema,
            Collections.singletonList(partitionField),
            LAST_COMMIT_TIME);

    List<PartitionValue> partitionValues1 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(partitionField)
                .range(Range.scalar(Instant.parse("2022-10-01T00:00:00.00Z").toEpochMilli()))
                .build());
    List<PartitionValue> partitionValues2 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(partitionField)
                .range(Range.scalar(Instant.parse("2022-10-03T00:00:00.00Z").toEpochMilli()))
                .build());
    InternalDataFile dataFile1 = getDataFile(1, partitionValues1);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues1);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues2);
    InternalSnapshot snapshot = buildSnapshot(table, "0", dataFile1, dataFile2, dataFile3);

    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(icebergSchema)
            .day(partitionField.getSourceField().getName())
            .build();
    ArgumentCaptor<Schema> schemaArgumentCaptor = ArgumentCaptor.forClass(Schema.class);
    when(mockPartitionSpecExtractor.toIceberg(
            eq(Collections.singletonList(partitionField)), schemaArgumentCaptor.capture()))
        .thenReturn(partitionSpec);
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    mockColStatsForFile(dataFile3, 1);
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot);

    assertTrue(schemaArgumentCaptor.getValue().sameSchema(icebergSchema));
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile1, dataFile2),
        Expressions.and(
            Expressions.greaterThanOrEqual(partitionField.getSourceField().getName(), "2022-10-01"),
            Expressions.lessThan(partitionField.getSourceField().getName(), "2022-10-02")),
        icebergSchema);
  }

  @Test
  public void testNumericFieldPartitioning() throws Exception {
    // test partition filtering
    InternalPartitionField partitionField =
        InternalPartitionField.builder()
            .sourceField(
                SchemaFieldFinder.getInstance().findFieldByPath(internalSchema, "group_id"))
            .transformType(PartitionTransformType.VALUE)
            .build();

    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            internalSchema,
            Collections.singletonList(partitionField),
            LAST_COMMIT_TIME);

    List<PartitionValue> partitionValues1 =
        Collections.singletonList(
            PartitionValue.builder().partitionField(partitionField).range(Range.scalar(1)).build());
    List<PartitionValue> partitionValues2 =
        Collections.singletonList(
            PartitionValue.builder().partitionField(partitionField).range(Range.scalar(2)).build());
    InternalDataFile dataFile1 = getDataFile(1, partitionValues1);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues1);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues2);
    InternalSnapshot snapshot = buildSnapshot(table, "0", dataFile1, dataFile2, dataFile3);

    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(icebergSchema)
            .identity(partitionField.getSourceField().getName())
            .build();
    ArgumentCaptor<Schema> schemaArgumentCaptor = ArgumentCaptor.forClass(Schema.class);
    when(mockPartitionSpecExtractor.toIceberg(
            eq(Collections.singletonList(partitionField)), schemaArgumentCaptor.capture()))
        .thenReturn(partitionSpec);
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    mockColStatsForFile(dataFile3, 1);
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot);

    assertTrue(schemaArgumentCaptor.getValue().sameSchema(icebergSchema));
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile1, dataFile2),
        Expressions.and(
            Expressions.greaterThanOrEqual(partitionField.getSourceField().getName(), 1),
            Expressions.lessThan(partitionField.getSourceField().getName(), 2)),
        icebergSchema);
  }

  @Test
  public void testMultipleFieldPartitioning() throws Exception {
    // test partition filtering
    InternalPartitionField partitionField1 =
        InternalPartitionField.builder()
            .sourceField(
                SchemaFieldFinder.getInstance().findFieldByPath(internalSchema, "group_id"))
            .transformType(PartitionTransformType.VALUE)
            .build();
    InternalPartitionField partitionField2 =
        InternalPartitionField.builder()
            .sourceField(
                SchemaFieldFinder.getInstance().findFieldByPath(internalSchema, "timestamp_field"))
            .transformType(PartitionTransformType.DAY)
            .build();

    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            internalSchema,
            Arrays.asList(partitionField1, partitionField2),
            LAST_COMMIT_TIME);

    List<PartitionValue> partitionValues1 =
        Arrays.asList(
            PartitionValue.builder().partitionField(partitionField1).range(Range.scalar(1)).build(),
            PartitionValue.builder()
                .partitionField(partitionField2)
                .range(Range.scalar(Instant.parse("2022-10-01T00:00:00.00Z").toEpochMilli()))
                .build());
    List<PartitionValue> partitionValues2 =
        Arrays.asList(
            PartitionValue.builder().partitionField(partitionField1).range(Range.scalar(2)).build(),
            PartitionValue.builder()
                .partitionField(partitionField2)
                .range(Range.scalar(Instant.parse("2022-10-01T00:00:00.00Z").toEpochMilli()))
                .build());
    List<PartitionValue> partitionValues3 =
        Arrays.asList(
            PartitionValue.builder().partitionField(partitionField1).range(Range.scalar(2)).build(),
            PartitionValue.builder()
                .partitionField(partitionField2)
                .range(Range.scalar(Instant.parse("2022-10-03T00:00:00.00Z").toEpochMilli()))
                .build());
    InternalDataFile dataFile1 = getDataFile(1, partitionValues1);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues2);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues3);
    InternalSnapshot snapshot = buildSnapshot(table, "0", dataFile1, dataFile2, dataFile3);

    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(icebergSchema)
            .identity(partitionField1.getSourceField().getName())
            .day(partitionField2.getSourceField().getName())
            .build();
    ArgumentCaptor<Schema> schemaArgumentCaptor = ArgumentCaptor.forClass(Schema.class);
    when(mockPartitionSpecExtractor.toIceberg(
            eq(Arrays.asList(partitionField1, partitionField2)), schemaArgumentCaptor.capture()))
        .thenReturn(partitionSpec);
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    mockColStatsForFile(dataFile3, 1);
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot);

    assertTrue(schemaArgumentCaptor.getValue().sameSchema(icebergSchema));
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile2),
        Expressions.and(
            Expressions.equal(partitionField1.getSourceField().getName(), 2),
            Expressions.and(
                Expressions.greaterThanOrEqual(
                    partitionField2.getSourceField().getName(), "2022-10-01T00:00"),
                Expressions.lessThan(
                    partitionField2.getSourceField().getName(), "2022-10-02T00:00"))),
        icebergSchema);
  }

  @Test
  public void testAddedFilesWrittenInManifestBatches() throws Exception {
    conversionTarget =
        getConversionTarget(
            new IcebergDataFileUpdatesSync(
                mockColumnStatsConverter, IcebergPartitionValueConverter.getInstance(), 2));
    InternalPartitionField partitionField =
        InternalPartitionField.builder()
            .sourceField(
                SchemaFieldFinder.getInstance().findFieldByPath(internalSchema, "group_id"))
            .transformType(PartitionTransformType.VALUE)
            .build();
    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            internalSchema,
            Collections.singletonList(partitionField),
            LAST_COMMIT_TIME);
    List<PartitionValue> partitionValues1 =
        Collections.singletonList(
            PartitionValue.builder().partitionField(partitionField).range(Range.scalar(1)).build());
    List<PartitionValue> partitionValues2 =
        Collections.singletonList(
            PartitionValue.builder().partitionField(partitionField).range(Range.scalar(2)).build());
    InternalDataFile dataFile1 = getDataFile(1, partitionValues1);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues1);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues2);
    InternalDataFile dataFile4 = getDataFile(4, partitionValues2);
    InternalSnapshot snapshot1 = buildSnapshot(table, "0", dataFile1, dataFile2, dataFile3);
    InternalSnapshot snapshot2 = buildSnapshot(table, "1", dataFile2, dataFile3, dataFile4);

    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(icebergSchema)
            .identity(partitionField.getSourceField().getName())
            .build();
    when(mockPartitionSpecExtractor.toIceberg(
            eq(Collections.singletonList(partitionField)), any(Schema.class)))
        .thenReturn(partitionSpec);
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    mockColStatsForFile(dataFile3, 1);
    mockColStatsForFile(dataFile4, 1);

    // the first sync only adds files, so they are written into manifests of 2 files each
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);
    Table icebergTable = getTable(basePath);
    assertEquals(2, icebergTable.currentSnapshot().allManifests(icebergTable.io()).size());
    assertEquals(
        "3", icebergTable.currentSnapshot().summary().get(SnapshotSummary.ADDED_FILES_PROP));
    assertEquals(
        Optional.of(String.valueOf(icebergTable.currentSnapshot().snapshotId())),
        conversionTarget.getTargetCommitIdentifier("0"));
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile1, dataFile2),
        Expressions.equal(partitionField.getSourceField().getName(), 1),
        icebergSchema);
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile3),
        Expressions.equal(partitionField.getSourceField().getName(), 2),
        icebergSchema);

    // the second sync also removes a file, so it goes through a regular overwrite
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot2);
    validateIcebergTable(
        tableName, table, Sets.newHashSet(dataFile2, dataFile3, dataFile4), null, icebergSchema);
    assertEquals(
        Optional.of(String.valueOf(getTable(basePath).currentSnapshot().snapshotId())),
        conversionTarget.getTargetCommitIdentifier("1"));
  }

  @Test
  public void testStreamedSnapshotFilesWrittenInManifestBatches() throws Exception {
    conversionTarget =
        getConversionTarget(
            new IcebergDataFileUpdatesSync(
                mockColumnStatsConverter, IcebergPartitionValueConverter.getInstance(), 2));
    InternalPartitionField partitionField =
        InternalPartitionField.builder()
            .sourceField(
                SchemaFieldFinder.getInstance().findFieldByPath(internalSchema, "group_id"))
            .transformType(PartitionTransformType.VALUE)
            .build();
    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            internalSchema,
            Collections.singletonList(partitionField),
            LAST_COMMIT_TIME);
    List<PartitionValue> partitionValues1 =
        Collections.singletonList(
            PartitionValue.builder().partitionField(partitionField).range(Range.scalar(1)).build());
    List<PartitionValue> partitionValues2 =
        Collections.singletonList(
            PartitionValue.builder().partitionField(partitionField).range(Range.scalar(2)).build());
    InternalDataFile dataFile1 = getDataFile(1, partitionValues1);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues1);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues2);
    InternalDataFile dataFile4 = getDataFile(4, partitionValues2);

    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(icebergSchema)
            .identity(partitionField.getSourceField().getName())
            .build();
    when(mockPartitionSpecExtractor.toIceberg(
            eq(Collections.singletonList(partitionField)), any(Schema.class)))
        .thenReturn(partitionSpec);
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    mockColStatsForFile(dataFile3, 1);
    mockColStatsForFile(dataFile4, 1);

    // the table is empty, so the files go straight into manifests of 2 files each
    Map<String, SyncResult> result1 =
        TableFormatSync.getInstance()
            .syncSnapshot(
                conversionTarget, streamedSnapshot(table, "0", dataFile1, dataFile2, dataFile3));
    assertEquals(
        SyncResult.SyncStatus.SUCCESS, result1.get(TableFormat.ICEBERG).getTableFormatSyncStatus());
    Table icebergTable = getTable(basePath);
    assertEquals(2, icebergTable.currentSnapshot().allManifests(icebergTable.io()).size());
    assertEquals(
        "3", icebergTable.currentSnapshot().summary().get(SnapshotSummary.ADDED_FILES_PROP));
    assertEquals(
        Optional.of(String.valueOf(icebergTable.currentSnapshot().snapshotId())),
        conversionTarget.getTargetCommitIdentifier("0"));
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile1, dataFile2),
        Expressions.equal(partitionField.getSourceField().getName(), 1),
        icebergSchema);
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile3),
        Expressions.equal(partitionField.getSourceField().getName(), 2),
        icebergSchema);

    // the table now has files, so the snapshot is compared with them and dataFile1 is removed
    TableFormatSync.getInstance()
        .syncSnapshot(
            conversionTarget, streamedSnapshot(table, "1", dataFile2, dataFile3, dataFile4));
    validateIcebergTable(
        tableName, table, Sets.newHashSet(dataFile2, dataFile3, dataFile4), null, icebergSchema);
    assertEquals(
        Optional.of(String.valueOf(getTable(basePath).currentSnapshot().snapshotId())),
        conversionTarget.getTargetCommitIdentifier("1"));
  }

  private static StreamedSnapshot streamedSnapshot(
      InternalTable table, String sourceIdentifier, InternalDataFile... dataFiles) {
    Iterator<InternalDataFile> files = Arrays.asList(dataFiles).iterator();
    return StreamedSnapshot.builder()
        .snapshot(
            InternalSnapshot.builder()
                .table(table)
                .partitionedDataFiles(Collections.emptyList())
                .sourceIdentifier(sourceIdentifier)
                .build())
        .files(
            new DataFileIterator() {
              @Override
              public boolean hasNext() {
                return files.hasNext();
              }

              @Override
              public InternalDataFile next() {
                return files.next();
              }

              @Override
              public void close() {}
            })
        .build();
  }

  @Test
  public void testNestedFieldPartitioning() throws Exception {
    // test partition filtering
    InternalPartitionField partitionField =
        InternalPartitionField.builder()
            .sourceField(
                SchemaFieldFinder.getInstance()
                    .findFieldByPath(internalSchema, "record.string_field"))
            .transformType(PartitionTransformType.VALUE)
            .build();

    InternalTable table =
        getInternalTable(
            tableName,
            basePath,
            internalSchema,
            Collections.singletonList(partitionField),
            LAST_COMMIT_TIME);

    List<PartitionValue> partitionValues1 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(partitionField)
                .range(Range.scalar("value1"))
                .build());
    List<PartitionValue> partitionValues2 =
        Collections.singletonList(
            PartitionValue.builder()
                .partitionField(partitionField)
                .range(Range.scalar("value2"))
                .build());
    InternalDataFile dataFile1 = getDataFile(1, partitionValues1);
    InternalDataFile dataFile2 = getDataFile(2, partitionValues1);
    InternalDataFile dataFile3 = getDataFile(3, partitionValues2);
    InternalSnapshot snapshot = buildSnapshot(table, "0", dataFile1, dataFile2, dataFile3);

    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(icebergSchema)
            .identity(partitionField.getSourceField().getPath())
            .build();
    ArgumentCaptor<Schema> schemaArgumentCaptor = ArgumentCaptor.forClass(Schema.class);
    when(mockPartitionSpecExtractor.toIceberg(
            eq(Collections.singletonList(partitionField)), schemaArgumentCaptor.capture()))
        .thenReturn(partitionSpec);
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    mockColStatsForFile(dataFile3, 1);
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot);

    assertTrue(schemaArgumentCaptor.getValue().sameSchema(icebergSchema));
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile1, dataFile2),
        Expressions.equal(partitionField.getSourceField().getPath(), "value1"),
        icebergSchema);
  }

  @Test
  public void testSourceTargetMapping() throws Exception {
    // Prepare schemas
    List<InternalField> fields2 = new ArrayList<>(internalSchema.getFields());
    fields2.add(
        InternalField.builder()
            .name("long_field")
            .schema(InternalSchema.builder().name("long").dataType(InternalType.LONG).build())
            .build());
    InternalSchema schema2 = internalSchema.toBuilder().fields(fields2).build();
    List<Types.NestedField> fields = new ArrayList<>(icebergSchema.columns());
    fields.add(Types.NestedField.of(6, false, "long_field", Types.LongType.get()));
    Schema icebergSchema2 = new Schema(fields);

    InternalTable table1 =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);
    InternalTable table2 = getInternalTable(tableName, basePath, schema2, null, LAST_COMMIT_TIME);

    // Create data files and snapshots
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList());
    InternalSnapshot snapshot1 = buildSnapshot(table1, "0", dataFile1, dataFile2);
    InternalSnapshot snapshot2 = buildSnapshot(table2, "1", dataFile2, dataFile3);

    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    when(mockSchemaExtractor.toIceberg(schema2)).thenReturn(icebergSchema2);
    when(mockPartitionSpecExtractor.toIceberg(eq(null), any()))
        .thenReturn(PartitionSpec.unpartitioned());

    mockColStatsForFile(dataFile1, 2);
    mockColStatsForFile(dataFile2, 2);
    mockColStatsForFile(dataFile3, 1);

    // Sync first snapshot
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot1);
    Optional<String> targetIdentifier1 =
        conversionTarget.getTargetCommitIdentifier(snapshot1.getSourceIdentifier());
    assertTrue(targetIdentifier1.isPresent());
    assertEquals(
        targetIdentifier1.get(), String.valueOf(getTable(basePath).currentSnapshot().snapshotId()));

    // Sync second snapshot
    TableFormatSync.getInstance()
        .syncSnapshot(Collections.singletonList(conversionTarget), snapshot2);
    Optional<String> targetIdentifier2 =
        conversionTarget.getTargetCommitIdentifier(snapshot2.getSourceIdentifier());
    assertTrue(targetIdentifier2.isPresent());
    assertEquals(
        targetIdentifier2.get(), String.valueOf(getTable(basePath).currentSnapshot().snapshotId()));

    // Validate that an unknown source ID returns empty
    Optional<String> emptyTargetIdentifier = conversionTarget.getTargetCommitIdentifier("999");
    assertFalse(emptyTargetIdentifier.isPresent());
  }

  @Test
  public void testGetTargetCommitIdentifierWithNullSourceIdentifier() {
    // Prepare schemas
    List<InternalField> fields2 = new ArrayList<>(internalSchema.getFields());
    fields2.add(
        InternalField.builder()
            .name("long_field")
            .schema(InternalSchema.builder().name("long").dataType(InternalType.LONG).build())
            .build());
    InternalSchema schema2 = internalSchema.toBuilder().fields(fields2).build();
    List<Types.NestedField> fields = new ArrayList<>(icebergSchema.columns());
    fields.add(Types.NestedField.of(6, false, "long_field", Types.LongType.get()));
    Schema icebergSchema2 = new Schema(fields);

    InternalTable internalTable =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);

    // Create data files and snapshots
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalSnapshot snapshot = buildSnapshot(internalTable, "0", dataFile1);
    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    when(mockSchemaExtractor.toIceberg(schema2)).thenReturn(icebergSchema2);
    when(mockPartitionSpecExtractor.toIceberg(eq(null), any()))
        .thenReturn(PartitionSpec.unpartitioned());
    mockColStatsForFile(dataFile1, 2);

    // Mock the snapshot sync process like getSyncResult()
    conversionTarget.beginSync(internalTable);
    TableSyncMetadata tableSyncMetadata =
        TableSyncMetadata.of(internalTable.getLatestCommitTime(), snapshot.getPendingCommits());
    conversionTarget.syncMetadata(tableSyncMetadata);
    conversionTarget.syncSchema(internalTable.getReadSchema());
    conversionTarget.syncPartitionSpec(internalTable.getPartitioningFields());
    conversionTarget.syncFilesForSnapshot(snapshot.getPartitionedDataFiles());
    conversionTarget.completeSync();

    // No crash should happen during the process
    Optional<String> targetIdentifier = conversionTarget.getTargetCommitIdentifier("0");
    // The targetIdentifier is expected to not be found
    assertFalse(targetIdentifier.isPresent());
  }

  @Test
  public void testSnapshotsExpiredOnFirstCommitOfRunOnly() throws Exception {
    InternalTable table =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList());
    InternalDataFile dataFile4 = getDataFile(4, Collections.emptyList());
    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    when(mockPartitionSpecExtractor.toIceberg(eq(null), any()))
        .thenReturn(PartitionSpec.unpartitioned());
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    mockColStatsForFile(dataFile3, 1);
    mockColStatsForFile(dataFile4, 1);

    // one run: only its first commit expires, so the later commits keep every snapshot
    IcebergConversionTarget firstRun = getConversionTargetWithZeroRetention();
    syncSnapshot(firstRun, buildSnapshot(table, "0", dataFile1));
    syncSnapshot(firstRun, buildSnapshot(table, "1", dataFile1, dataFile2));
    syncSnapshot(firstRun, buildSnapshot(table, "2", dataFile1, dataFile2, dataFile3));
    assertEquals(3, Iterables.size(getTable(basePath).snapshots()));
    assertEquals(3, countManifestLists());

    // the next run's first commit expires everything past retention and cleans up its files
    IcebergConversionTarget secondRun = getConversionTargetWithZeroRetention();
    syncSnapshot(secondRun, buildSnapshot(table, "3", dataFile1, dataFile2, dataFile3, dataFile4));
    Table icebergTable = getTable(basePath);
    assertEquals(1, Iterables.size(icebergTable.snapshots()));
    assertEquals(1, countManifestLists());
    validateIcebergTable(
        tableName,
        table,
        Sets.newHashSet(dataFile1, dataFile2, dataFile3, dataFile4),
        null,
        icebergSchema);
  }

  @Test
  public void testSnapshotsExpiredOnEveryCommitWithZeroInterval() throws Exception {
    InternalTable table =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList());
    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    when(mockPartitionSpecExtractor.toIceberg(eq(null), any()))
        .thenReturn(PartitionSpec.unpartitioned());
    mockColStatsForFile(dataFile1, 1);
    mockColStatsForFile(dataFile2, 1);
    mockColStatsForFile(dataFile3, 1);

    IcebergConversionTarget target = getConversionTargetWithZeroRetention();
    target.setSnapshotExpiryInterval(Duration.ZERO);
    syncSnapshot(target, buildSnapshot(table, "0", dataFile1));
    syncSnapshot(target, buildSnapshot(table, "1", dataFile1, dataFile2));
    syncSnapshot(target, buildSnapshot(table, "2", dataFile1, dataFile2, dataFile3));
    assertEquals(1, Iterables.size(getTable(basePath).snapshots()));
    assertEquals(1, countManifestLists());
  }

  private IcebergConversionTarget getConversionTargetWithZeroRetention() {
    return new IcebergConversionTarget(
        TargetTable.builder()
            .basePath(basePath.toString())
            .name(tableName)
            .metadataRetention(Duration.ZERO)
            .formatName(TableFormat.ICEBERG)
            .build(),
        CONFIGURATION,
        mockSchemaExtractor,
        mockSchemaSync,
        mockPartitionSpecExtractor,
        mockPartitionSpecSync,
        IcebergDataFileUpdatesSync.of(
            mockColumnStatsConverter, IcebergPartitionValueConverter.getInstance()),
        IcebergTableManager.of(CONFIGURATION));
  }

  private void syncSnapshot(IcebergConversionTarget target, InternalSnapshot snapshot) {
    Map<String, SyncResult> results =
        TableFormatSync.getInstance().syncSnapshot(Collections.singletonList(target), snapshot);
    assertEquals(
        SyncResult.SyncStatus.SUCCESS,
        results.get(TableFormat.ICEBERG).getTableFormatSyncStatus(),
        "sync of " + snapshot.getSourceIdentifier() + " failed");
  }

  private long countManifestLists() throws IOException {
    try (Stream<Path> files = Files.list(basePath.resolve("metadata"))) {
      return files.filter(file -> file.getFileName().toString().startsWith("snap-")).count();
    }
  }

  @Test
  public void testConcurrentSyncOfSameCommitFailsInsteadOfListingFilesTwice() {
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList());
    InternalTable table = initTableForIncrementalSyncs(dataFile1);

    // Both runs load the table before either commits, as two overlapping conversions do.
    IcebergConversionTarget runA = getConversionTarget();
    IcebergConversionTarget runB = getConversionTarget();
    runA.setValidateConcurrentCommits(true);
    runB.setValidateConcurrentCommits(true);
    syncDiff(runA, table, "1", dataFile2, dataFile3);
    assertThrows(ValidationException.class, () -> syncDiff(runB, table, "1", dataFile2, dataFile3));

    Map<String, Long> entries = liveEntriesByPath();
    assertEquals(3, entries.size());
    entries.forEach((path, count) -> assertEquals(1L, count, path));
    // The next run starts from run A's commit and syncs normally.
    IcebergConversionTarget nextRun = getConversionTarget();
    nextRun.setValidateConcurrentCommits(true);
    syncDiff(nextRun, table, "2", getDataFile(4, Collections.emptyList()));
    assertEquals(4, liveEntriesByPath().size());
  }

  @Test
  public void testConcurrentSyncOfSameCommitListsFilesTwiceWithoutValidation() {
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalTable table = initTableForIncrementalSyncs(dataFile1);

    IcebergConversionTarget runA = getConversionTarget();
    IcebergConversionTarget runB = getConversionTarget();
    syncDiff(runA, table, "1", dataFile2);
    syncDiff(runB, table, "1", dataFile2);

    assertEquals(2L, liveEntriesByPath().get(dataFile2.getPhysicalPath()));
  }

  @Test
  public void testValidatedTargetSyncsConsecutiveCommits() {
    InternalTable table = initTableForIncrementalSyncs(getDataFile(1, Collections.emptyList()));

    IcebergConversionTarget run = getConversionTarget();
    run.setValidateConcurrentCommits(true);
    // Each commit builds on the one this target made before it, so none of them conflicts.
    syncDiff(run, table, "1", getDataFile(2, Collections.emptyList()));
    syncDiff(run, table, "2", getDataFile(3, Collections.emptyList()));
    syncDiff(run, table, "3", getDataFile(4, Collections.emptyList()));

    assertEquals(4, liveEntriesByPath().size());
  }

  @Test
  public void testFirstSyncFailsWhenAnotherRunCreatedTheTableFirst() {
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalTable table =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);
    stubForIncrementalSyncs();

    // Neither run finds a table, so both start from no snapshot at all.
    IcebergConversionTarget runA = getConversionTarget();
    IcebergConversionTarget runB = getConversionTarget();
    runA.setValidateConcurrentCommits(true);
    runB.setValidateConcurrentCommits(true);
    syncDiff(runA, table, "0", dataFile1);
    assertThrows(ValidationException.class, () -> syncDiff(runB, table, "0", dataFile1));

    assertEquals(1L, liveEntriesByPath().get(dataFile1.getPhysicalPath()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testFullSyncListsRepeatedFilesOnce(boolean validateConcurrentCommits) {
    InternalDataFile dataFile1 = getDataFile(1, Collections.emptyList());
    InternalDataFile dataFile2 = getDataFile(2, Collections.emptyList());
    InternalDataFile dataFile3 = getDataFile(3, Collections.emptyList());
    InternalDataFile dataFile4 = getDataFile(4, Collections.emptyList());
    InternalTable table = initTableForIncrementalSyncs(dataFile1, dataFile2, dataFile3);
    // Unvalidated runs that replay commits list files again, each time in another manifest.
    syncDiff(getConversionTarget(), table, "1", dataFile2, dataFile3);
    syncDiff(getConversionTarget(), table, "1", dataFile3);
    assertEquals(2L, liveEntriesByPath().get(dataFile2.getPhysicalPath()));
    assertEquals(3L, liveEntriesByPath().get(dataFile3.getPhysicalPath()));

    // The source now has files 1, 2 and 4: file 3 was removed and file 4 added.
    IcebergConversionTarget target = getConversionTarget();
    target.setValidateConcurrentCommits(validateConcurrentCommits);
    target.beginSync(table);
    target.syncSchema(table.getReadSchema());
    target.syncPartitionSpec(table.getPartitioningFields());
    target.syncMetadata(
        TableSyncMetadata.of(table.getLatestCommitTime(), Collections.emptyList(), "TEST", "2"));
    target.syncFilesForSnapshot(
        buildSnapshot(table, "2", dataFile1, dataFile2, dataFile4).getPartitionedDataFiles());
    target.completeSync();

    Map<String, Long> entries = liveEntriesByPath();
    assertEquals(
        Stream.of(dataFile1, dataFile2, dataFile4)
            .map(InternalDataFile::getPhysicalPath)
            .collect(Collectors.toSet()),
        entries.keySet());
    entries.forEach((path, count) -> assertEquals(1L, count, path));
  }

  /** Creates the table with the given files committed, as a first sync leaves it. */
  private InternalTable initTableForIncrementalSyncs(InternalDataFile... dataFiles) {
    InternalTable table =
        getInternalTable(tableName, basePath, internalSchema, null, LAST_COMMIT_TIME);
    stubForIncrementalSyncs();
    syncDiff(getConversionTarget(), table, "0", dataFiles);
    return table;
  }

  private void stubForIncrementalSyncs() {
    when(mockSchemaExtractor.toIceberg(internalSchema)).thenReturn(icebergSchema);
    when(mockPartitionSpecExtractor.toIceberg(eq(null), any(Schema.class)))
        .thenReturn(PartitionSpec.unpartitioned());
    when(mockColumnStatsConverter.toIceberg(any(Schema.class), anyLong(), anyList()))
        .thenAnswer(invocation -> new Metrics(invocation.getArgument(1), null, null, null, null));
  }

  /** One incremental sync round of one source commit, in the order TableFormatSync runs it. */
  private void syncDiff(
      IcebergConversionTarget target,
      InternalTable table,
      String sourceIdentifier,
      InternalDataFile... filesAdded) {
    target.beginSync(table);
    target.syncSchema(table.getReadSchema());
    target.syncPartitionSpec(table.getPartitioningFields());
    target.syncMetadata(
        TableSyncMetadata.of(
            table.getLatestCommitTime(), Collections.emptyList(), "TEST", sourceIdentifier));
    target.syncFilesForDiff(
        InternalFilesDiff.builder()
            .filesAdded(Arrays.asList(filesAdded))
            .filesRemoved(Collections.emptyList())
            .build());
    target.completeSync();
  }

  @SneakyThrows
  private Map<String, Long> liveEntriesByPath() {
    Table table = new HadoopTables(CONFIGURATION).load(basePath.toString());
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      return Stream.of(Iterables.toArray(tasks, FileScanTask.class))
          .collect(
              Collectors.groupingBy(task -> task.file().path().toString(), Collectors.counting()));
    }
  }

  private InternalSnapshot buildSnapshot(
      InternalTable table, String sourceIdentifier, InternalDataFile... dataFiles) {
    return InternalSnapshot.builder()
        .table(table)
        .partitionedDataFiles(PartitionFileGroup.fromFiles(Arrays.asList(dataFiles)))
        .sourceIdentifier(sourceIdentifier)
        .build();
  }

  private InternalDataFile getDataFile(int index, List<PartitionValue> partitionValues) {
    String physicalPath = "file:/physical" + index + ".parquet";
    return InternalDataFile.builder()
        .fileFormat(FileFormat.APACHE_PARQUET)
        .fileSizeBytes(RANDOM.nextInt(10000))
        .physicalPath(physicalPath)
        .recordCount(RANDOM.nextInt(10000) + 1)
        .partitionValues(partitionValues)
        .columnStats(Collections.emptyList())
        .build();
  }

  private InternalTable getInternalTable(
      String tableName,
      Path basePath,
      InternalSchema schema,
      List<InternalPartitionField> partitionFields,
      Instant lastCommitTime) {
    return InternalTable.builder()
        .name(tableName)
        .basePath(basePath.toString())
        .layoutStrategy(DataLayoutStrategy.FLAT)
        .tableFormat(TableFormat.HUDI)
        .readSchema(schema)
        .partitioningFields(partitionFields)
        .latestCommitTime(lastCommitTime)
        .build();
  }

  private void validateIcebergTable(
      String tableName,
      InternalTable table,
      Set<InternalDataFile> expectedFiles,
      Expression filterExpression,
      Schema expectedSchema)
      throws IOException {
    Path warehouseLocation = Paths.get(table.getBasePath()).getParent();
    try (HadoopCatalog catalog = new HadoopCatalog(CONFIGURATION, warehouseLocation.toString())) {
      TableIdentifier tableId = TableIdentifier.of(Namespace.empty(), tableName);
      assertTrue(catalog.tableExists(tableId));
      Table icebergTable = catalog.loadTable(tableId);
      assertTrue(expectedSchema.sameSchema(icebergTable.schema()));
      TableScan scan = icebergTable.newScan();
      if (filterExpression != null) {
        scan = scan.filter(filterExpression);
      }
      try (CloseableIterable<CombinedScanTask> tasks = scan.planTasks()) {
        assertEquals(1, Iterables.size(tasks), "1 combined scan task should be generated");
        for (CombinedScanTask combinedScanTask : tasks) {
          assertEquals(expectedFiles.size(), combinedScanTask.files().size());
          Map<String, InternalDataFile> pathToFile =
              expectedFiles.stream()
                  .collect(
                      Collectors.toMap(InternalDataFile::getPhysicalPath, Function.identity()));
          for (FileScanTask fileScanTask : combinedScanTask.files()) {
            // check that path and other stats match
            InternalDataFile expected = pathToFile.get(fileScanTask.file().path());
            assertNotNull(expected);
            assertEquals(expected.getFileSizeBytes(), fileScanTask.file().fileSizeInBytes());
            assertEquals(expected.getRecordCount(), fileScanTask.file().recordCount());
          }
        }
      }
    }
  }

  @SneakyThrows
  private Table getTable(Path basePath) {
    Path warehouseLocation = basePath.getParent();
    try (HadoopCatalog catalog = new HadoopCatalog(CONFIGURATION, warehouseLocation.toString())) {
      TableIdentifier tableId = TableIdentifier.of(Namespace.empty(), tableName);
      assertTrue(catalog.tableExists(tableId));
      return catalog.loadTable(tableId);
    }
  }

  private void mockColStatsForFile(InternalDataFile dataFile, int times) {
    Metrics response = new Metrics(dataFile.getRecordCount(), null, null, null, null);
    Metrics[] responses =
        IntStream.of(times - 1).mapToObj(unused -> response).toArray(Metrics[]::new);
    when(mockColumnStatsConverter.toIceberg(
            any(Schema.class), eq(dataFile.getRecordCount()), eq(Collections.emptyList())))
        .thenReturn(response, responses);
  }
}
