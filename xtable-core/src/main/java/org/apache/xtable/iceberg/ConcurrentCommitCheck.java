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

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;

import org.apache.iceberg.OverwriteFiles;

/**
 * Makes a sync's Iceberg commit fail when another writer added data files to the table after the
 * snapshot the sync started from.
 *
 * <p>Without it, two syncs of one table that both read the table before either commits apply the
 * same source commits: the later commit conflicts, Iceberg refreshes and re-applies its added files
 * on top of the earlier one, and every one of those files is then listed twice. With it, the later
 * commit fails with a {@link org.apache.iceberg.exceptions.ValidationException} and leaves the
 * table as the earlier sync wrote it; the next sync continues from there.
 */
@AllArgsConstructor(access = AccessLevel.PRIVATE)
final class ConcurrentCommitCheck {
  static final ConcurrentCommitCheck NONE = new ConcurrentCommitCheck(false, null);

  @Getter private final boolean enabled;
  // null when the sync started from a table without snapshots: any data added fails the commit
  private final Long baseSnapshotId;

  /** Fails the commit if any snapshot after {@code baseSnapshotId} added data files. */
  static ConcurrentCommitCheck noDataAddedSince(Long baseSnapshotId) {
    return new ConcurrentCommitCheck(true, baseSnapshotId);
  }

  void applyTo(OverwriteFiles overwriteFiles) {
    if (!enabled) {
      return;
    }
    if (baseSnapshotId != null) {
      overwriteFiles.validateFromSnapshot(baseSnapshotId);
    }
    overwriteFiles.validateNoConflictingData();
  }
}
