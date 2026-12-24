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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use arrow_schema::SchemaRef;
use repark_iceberg_catalog::catalog::Catalog;
use repark_iceberg_format::expr::Predicate;
use repark_iceberg_format::metadata_columns::{RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS};
use repark_iceberg_format::spec::{DataFile, Struct};
use repark_iceberg_scan::scan::ArrowRecordBatchStream;
use repark_iceberg_scan::table::Table;
use repark_iceberg_write::dml::{DmlError, push_lineage_scan_columns, sort_position_delete_pairs};

use super::{
    IsolationLevel, MergeOnReadDeleteKind, apply_dv_container_close, files_exist_set,
    maybe_to_branch, maybe_validate_from_snapshot, merge_on_read_delete_kind,
    resolve_scan_snapshot_id, write_merge_on_read_deletes,
};
use crate::delete_vector_container::DvContainerClose;
use crate::transaction::{ApplyTransactionAction, Transaction};

pub async fn mor_scan_stream(
    table: &Table,
    projection: Vec<String>,
    prune: Option<Predicate>,
    scan_snapshot_id: Option<i64>,
) -> Result<
    (
        ArrowRecordBatchStream,
        Arc<Mutex<HashMap<String, (i32, Struct)>>>,
    ),
    DmlError,
> {
    let mut builder = table.scan().select(projection).project_current_schema();
    if let Some(snapshot_id) = scan_snapshot_id {
        builder = builder.snapshot_id(snapshot_id);
    }
    if let Some(prune) = prune {
        builder = builder.with_file_prune_only(prune);
    }
    let scan = builder.build().map_err(DmlError::Iceberg)?;
    scan.to_arrow_with_file_partitions()
        .await
        .map_err(DmlError::Iceberg)
}

pub fn dv_partitions_for(
    kind: MergeOnReadDeleteKind,
    pairs: &[(String, i64)],
    shared: &Mutex<HashMap<String, (i32, Struct)>>,
) -> Result<HashMap<String, (i32, Struct)>, DmlError> {
    match kind {
        MergeOnReadDeleteKind::PositionDeletes => Ok(HashMap::new()),
        MergeOnReadDeleteKind::DeletionVectors => {
            let touched: HashSet<&str> = pairs.iter().map(|(path, _)| path.as_str()).collect();
            let mut known = shared
                .lock()
                .map_err(|error| {
                    DmlError::Invariant(format!("partition map lock failed: {error}"))
                })?
                .clone();
            known.retain(|path, _| touched.contains(path.as_str()));
            Ok(known)
        }
    }
}

pub struct MergeOnReadScan {
    pub delete_kind: MergeOnReadDeleteKind,
    pub scan_snapshot_id: Option<i64>,
    shared_partitions: Arc<Mutex<HashMap<String, (i32, Struct)>>>,
}

impl MergeOnReadScan {
    pub async fn open(
        table: &Table,
        table_schema: &SchemaRef,
        prune: Option<Predicate>,
        commit_branch: Option<&str>,
        row_lineage: bool,
    ) -> Result<(Self, ArrowRecordBatchStream), DmlError> {
        let delete_kind = merge_on_read_delete_kind(table)?;
        let scan_snapshot_id =
            resolve_scan_snapshot_id(table, commit_branch).map_err(DmlError::Iceberg)?;
        let mut projection: Vec<String> = table_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        projection.push(RESERVED_COL_NAME_FILE.to_string());
        projection.push(RESERVED_COL_NAME_POS.to_string());
        if row_lineage {
            push_lineage_scan_columns(&mut projection, table.metadata().format_version());
        }

        let (stream, shared_partitions) =
            mor_scan_stream(table, projection, prune, scan_snapshot_id).await?;
        Ok((
            Self {
                delete_kind,
                scan_snapshot_id,
                shared_partitions,
            },
            stream,
        ))
    }

    pub async fn commit_delete(
        self,
        table: &Table,
        catalog: &dyn Catalog,
        mut pairs: Vec<(String, i64)>,
        prune: Option<Predicate>,
        isolation: IsolationLevel,
        commit_branch: Option<&str>,
    ) -> Result<(u64, DvContainerClose), DmlError> {
        let delete_kind = self.delete_kind;
        let scan_snapshot_id = self.scan_snapshot_id;
        let shared_partitions = self.shared_partitions;
        // No matching rows → no-op (an empty RowDelta would be a pointless snapshot).
        if pairs.is_empty() {
            return Ok((0, DvContainerClose::default()));
        }

        // Position deletes MUST be sorted by (path, pos) per the spec.
        sort_position_delete_pairs(&mut pairs);
        let deleted = pairs.len() as u64;

        // The §5 `validate_data_files_exist` set. Java arms this for every command, DELETE included: a
        // referenced file rewritten away by a concurrent commit would silently lose these deletes.
        let known_partitions = dv_partitions_for(delete_kind, &pairs, &shared_partitions)?;
        let close = write_merge_on_read_deletes(
            table,
            delete_kind,
            &pairs,
            &known_partitions,
            scan_snapshot_id,
        )
        .await?;
        let referenced_files = files_exist_set(&close, &pairs);

        let tx = Transaction::new(table);
        let mut action = tx
            .row_delta()
            .conflict_detection_filter(prune.unwrap_or(Predicate::AlwaysTrue))
            .validate_data_files_exist(referenced_files);
        if delete_kind == MergeOnReadDeleteKind::DeletionVectors {
            action = action.validate_deleted_files();
        }
        action = apply_dv_container_close(action, &close);
        action = maybe_validate_from_snapshot(action, scan_snapshot_id, |action, snapshot_id| {
            action.validate_from_snapshot(snapshot_id)
        });
        if isolation == IsolationLevel::Serializable {
            action = action.validate_no_conflicting_data_files();
        }
        let action = maybe_to_branch(action, commit_branch, |action, branch| {
            action.to_branch(branch)
        });
        action
            .apply(tx)
            .map_err(DmlError::Iceberg)?
            .commit(catalog)
            .await
            .map_err(DmlError::Iceberg)?;

        Ok((deleted, close))
    }

    pub async fn write_update_deletes(
        &self,
        table: &Table,
        pairs: &mut [(String, i64)],
    ) -> Result<(DvContainerClose, HashSet<String>), DmlError> {
        sort_position_delete_pairs(pairs);
        let known_partitions = dv_partitions_for(self.delete_kind, pairs, &self.shared_partitions)?;
        let close = write_merge_on_read_deletes(
            table,
            self.delete_kind,
            pairs,
            &known_partitions,
            self.scan_snapshot_id,
        )
        .await?;
        let referenced_files = files_exist_set(&close, pairs);
        Ok((close, referenced_files))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn commit_update(
        &self,
        table: &Table,
        catalog: &dyn Catalog,
        data_files: Vec<DataFile>,
        close: &DvContainerClose,
        referenced_files: HashSet<String>,
        prune: Option<Predicate>,
        isolation: IsolationLevel,
        commit_branch: Option<&str>,
    ) -> Result<(), DmlError> {
        let scan_snapshot_id = self.scan_snapshot_id;
        // §5 row-delta recipe, MoR UPDATE. UPDATE arms the deleted-files checks at BOTH levels, because
        // the op READ the rows it rewrote: a concurrent delete of them conflicts. Java arms these for
        // UPDATE and MERGE only, never DELETE.
        let tx = Transaction::new(table);
        let mut action = tx
            .row_delta()
            .add_data_files(data_files)
            .conflict_detection_filter(prune.unwrap_or(Predicate::AlwaysTrue))
            .validate_data_files_exist(referenced_files)
            .validate_deleted_files()
            .validate_no_conflicting_delete_files();
        action = apply_dv_container_close(action, close);
        action = maybe_validate_from_snapshot(action, scan_snapshot_id, |action, snapshot_id| {
            action.validate_from_snapshot(snapshot_id)
        });
        if isolation == IsolationLevel::Serializable {
            action = action.validate_no_conflicting_data_files();
        }
        let action = maybe_to_branch(action, commit_branch, |action, branch| {
            action.to_branch(branch)
        });
        action
            .apply(tx)
            .map_err(DmlError::Iceberg)?
            .commit(catalog)
            .await
            .map_err(DmlError::Iceberg)?;

        Ok(())
    }
}
