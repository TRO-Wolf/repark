// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;

use repark_iceberg_catalog::catalog::Catalog;
use repark_iceberg_format::expr::Predicate;
use repark_iceberg_format::spec::DataFile;
use repark_iceberg_scan::table::Table;
use repark_iceberg_write::dml::DmlError;

use super::{
    IsolationLevel, OPERATION_ID_PROP, commit_error, maybe_to_branch, maybe_validate_from_snapshot,
    optional_ref_snapshot_id, overwrite_isolation_level, refuse_reused_operation_id,
};
use crate::transaction::{ApplyTransactionAction, Transaction};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertMode {
    Append,
    Overwrite,
    Replace,
}

pub struct InsertCommit<'a> {
    pub table: &'a Table,
    pub catalog: &'a dyn Catalog,
    pub insert_op: InsertMode,
    pub data_files: Vec<DataFile>,
    pub supplied_operation_id: Option<&'a str>,
    pub caller_properties: &'a HashMap<String, String>,
    pub commit_branch: Option<&'a str>,
    pub stage_only: bool,
}

impl InsertCommit<'_> {
    pub async fn commit(self) -> Result<(), DmlError> {
        let InsertCommit {
            table,
            catalog,
            insert_op,
            data_files,
            supplied_operation_id,
            caller_properties,
            commit_branch,
            stage_only,
        } = self;
        // NOTE (empty-commit semantics, BUG-001/BUG-004): there is deliberately NO
        // `if data_files.is_empty() { return empty }` short-circuit here. A blanket early
        // return silently no-ops an empty `INSERT OVERWRITE` — but Spark's static full-table
        // overwrite must WIPE every existing row even with zero result rows (Java
        // `SparkWrite.OverwriteByFilter.commit`, apache-iceberg 1.10.0 L354-384, commits
        // `overwriteByRowFilter(alwaysTrue)` UNCONDITIONALLY — unlike `DynamicOverwrite.commit`
        // L313-316 which alone skips on empty). It also skips the empty-`INSERT INTO` snapshot
        // that Java `SparkWrite.BatchAppend.commit` (L292-306) stamps unconditionally via
        // `table.newAppend()` (`SnapshotProducer.commit` always adds a fresh snapshot). Instead
        // every insert op runs its normal transaction below: empty Overwrite → delete-all wipe
        // in one atomic snapshot (with the §5 OCC validations); empty Append → empty-append
        // snapshot stamp. Both are enabled by the non-empty `OPERATION_ID_PROP` snapshot
        // property, which keeps the producer's "truly-empty commit" guard from rejecting a
        // no-added-files commit. The returned count batch is `total_record_count` (0 for an
        // empty write), consistent with the non-empty path — never a zero-row batch.

        // One unique operation id per statement execution (§8): stamped into the produced
        // snapshot's summary so an ambiguous commit outcome can be reconciled by scanning recent
        // summaries for this id before re-running. The id is action state, so the transaction's
        // internal refresh-re-apply loop reuses the SAME id — a retried attempt can never mint a
        // second stamp (the idempotency evidence stays unique).
        let operation_id = match supplied_operation_id {
            Some(supplied) => {
                refuse_reused_operation_id(catalog, table, supplied).await?;
                supplied.to_string()
            }
            None => uuid::Uuid::new_v4().to_string(),
        };
        let snapshot_properties =
            HashMap::from([(OPERATION_ID_PROP.to_string(), operation_id.clone())]);

        // Create a transaction and commit the data files per the DML write operation.
        let tx = Transaction::new(table);
        let committed = match insert_op {
            // INSERT INTO — append the new data files. No §5 validations: an append neither
            // reads table state nor removes files, so nothing can conflict (Java
            // `SparkWrite.BatchAppend.commit` runs none).
            InsertMode::Append => {
                let mut snapshot_properties = snapshot_properties;
                for (key, value) in caller_properties {
                    if key != OPERATION_ID_PROP {
                        snapshot_properties.insert(key.clone(), value.clone());
                    }
                }
                let base = tx
                    .merge_append()
                    .add_data_files(data_files)
                    .set_snapshot_properties(snapshot_properties);
                let base = if stage_only { base.stage_only() } else { base };
                let action = maybe_to_branch(base, commit_branch, |action, branch| {
                    action.to_branch(branch)
                });
                action
                    .apply(tx)
                    .map_err(|error| commit_error(error, &operation_id))?
                    .commit(catalog)
                    .await
            }
            // INSERT OVERWRITE — replace ALL existing data: delete every live row (an
            // always-true overwrite filter removes all current data files) and add the new files
            // in one atomic snapshot. §5 static-overwrite recipe (Java
            // `SparkWrite.OverwriteByFilter.commit` L364-377): snapshot →
            // `validate_no_conflicting_deletes` (L374-375); serializable → +
            // `validate_no_conflicting_data` (L371-373). NO explicit conflict-detection filter —
            // Java never sets one here; the row filter itself is the default conflict filter.
            InsertMode::Overwrite => {
                let mut snapshot_properties = snapshot_properties;
                for (key, value) in caller_properties {
                    if key != OPERATION_ID_PROP {
                        snapshot_properties.insert(key.clone(), value.clone());
                    }
                }
                let mut action = tx
                    .overwrite_files()
                    .overwrite_by_row_filter(Predicate::AlwaysTrue)
                    .add_files(data_files)
                    .set_snapshot_properties(snapshot_properties);
                if stage_only {
                    action = action.stage_only();
                }
                if let Some(isolation) = overwrite_isolation_level(table)? {
                    action = action.validate_no_conflicting_deletes();
                    if isolation == IsolationLevel::Serializable {
                        action = action.validate_no_conflicting_data();
                    }
                    action = maybe_validate_from_snapshot(
                        action,
                        optional_ref_snapshot_id(table, commit_branch),
                        |action, snapshot_id| action.validate_from_snapshot(snapshot_id),
                    );
                }
                let action = maybe_to_branch(action, commit_branch, |action, branch| {
                    action.to_branch(branch)
                });
                action
                    .apply(tx)
                    .map_err(|error| commit_error(error, &operation_id))?
                    .commit(catalog)
                    .await
            }
            // `Replace` (upsert/ON CONFLICT) has no single Iceberg commit primitive — out of scope.
            InsertMode::Replace => {
                return Err(DmlError::Unsupported(
                    "INSERT ... Replace (upsert) is not supported for Iceberg tables".to_string(),
                ));
            }
        };
        committed.map_err(|error| commit_error(error, &operation_id))?;
        Ok(())
    }
}
