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

import java.io.File;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.serializer.KryoSerializer;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import org.apache.xtable.TestSparkDeltaTable;
import org.apache.xtable.delta.DeltaConversionSource;
import org.apache.xtable.utilities.CheckIcebergCopies.Result;
import org.apache.xtable.utilities.CheckIcebergCopies.Status;

@Execution(ExecutionMode.SAME_THREAD)
class ITCheckIcebergCopies {
  private static SparkSession sparkSession;

  @BeforeAll
  static void setupOnce() {
    sparkSession =
        SparkSession.builder()
            .appName("ITCheckIcebergCopies")
            .master("local[2]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.default.parallelism", "1")
            .config("spark.serializer", KryoSerializer.class.getName())
            .getOrCreate();
  }

  @AfterAll
  static void tearDown() {
    if (sparkSession != null) {
      sparkSession.close();
    }
  }

  @Test
  @ResourceLock(Resources.SYSTEM_PROPERTIES)
  void findsRepeatedFilesAndFullSyncRepairsThem(@TempDir Path tempDir) throws Exception {
    System.clearProperty(DeltaConversionSource.SKIP_RELISTED_FILES_PROPERTY);
    try (TestSparkDeltaTable table =
        TestSparkDeltaTable.forStandardSchemaAndPartitioning(
            "check_table", tempDir, sparkSession, "level")) {
      table.insertRows(20);
      table.insertRows(20);
      File config = writeConfigFile(tempDir, table);
      RunSync.main(new String[] {"--datasetConfig", config.getPath()});
      Map<String, String> row = new HashMap<>();
      row.put("table_name", "check_table");
      row.put("gcs_location", table.getBasePath());
      Result result = check(row);
      assertEquals(Status.OK, result.getStatus(), result.toString());
      assertEquals(40L, result.getIcebergRows());

      // Without skipping re-listed files, a backfill lists every existing file a second time.
      int filesBefore = table.getAllActiveFiles().size();
      table.relistAllFiles();
      table.insertRows(10);
      RunSync.main(new String[] {"--datasetConfig", config.getPath()});
      result = check(row);
      assertEquals(Status.DUPLICATES, result.getStatus(), result.toString());
      assertEquals((long) filesBefore, result.getRepeatedPaths());
      assertEquals(90L, result.getIcebergRows());
      assertEquals(50L, result.getDeltaRows());

      System.setProperty(DeltaConversionSource.SKIP_RELISTED_FILES_PROPERTY, "true");
      RunSync.main(new String[] {"--datasetConfig", config.getPath(), "--fullSync"});
      result = check(row);
      assertEquals(Status.OK, result.getStatus(), result.toString());
      assertEquals(50L, result.getIcebergRows());
    } finally {
      System.clearProperty(DeltaConversionSource.SKIP_RELISTED_FILES_PROPERTY);
    }
  }

  @Test
  void reportsTablesWithoutIcebergMetadataAndReverseTables(@TempDir Path tempDir) {
    Map<String, String> missing = new HashMap<>();
    missing.put("gcs_location", tempDir.resolve("no_table").toUri().toString());
    Map<String, String> reverse = new HashMap<>();
    reverse.put("gcs_location", tempDir.toUri().toString());
    reverse.put("source_format", "ICEBERG");
    List<Result> results =
        new CheckIcebergCopies(RunSync.loadHadoopConf(null))
            .checkAll(Arrays.asList(missing, reverse), 2, 1, "auto", 5);
    assertEquals(Status.NO_ICEBERG, results.get(0).getStatus());
    assertEquals(Status.SKIPPED, results.get(1).getStatus());
  }

  private static Result check(Map<String, String> row) {
    Configuration conf = RunSync.loadHadoopConf(null);
    return new CheckIcebergCopies(conf)
        .checkAll(Collections.singletonList(row), 1, 1, "auto", 5)
        .get(0);
  }

  private static File writeConfigFile(Path tempDir, TestSparkDeltaTable table) throws Exception {
    RunSync.DatasetConfig config =
        RunSync.DatasetConfig.builder()
            .sourceFormat("DELTA")
            .targetFormats(Collections.singletonList("ICEBERG"))
            .datasets(
                Collections.singletonList(
                    RunSync.DatasetConfig.Table.builder()
                        .tableBasePath(table.getBasePath())
                        .tableName("check_table")
                        .build()))
            .build();
    File configFile = tempDir.resolve("config.yaml").toFile();
    RunSync.YAML_MAPPER.writeValue(configFile, config);
    return configFile;
  }
}
