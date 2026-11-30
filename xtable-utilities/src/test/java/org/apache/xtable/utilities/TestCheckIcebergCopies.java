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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.xtable.utilities.CheckIcebergCopies.Result;
import org.apache.xtable.utilities.CheckIcebergCopies.Status;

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
}
