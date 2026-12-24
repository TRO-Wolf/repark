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

use std::collections::HashSet;

use arrow_schema::SchemaRef;
use futures::TryStreamExt;
use repark_iceberg_catalog::catalog::Catalog;
use repark_iceberg_format::expr::Predicate;
use repark_iceberg_format::metadata_columns::RESERVED_COL_NAME_FILE;
use repark_iceberg_format::spec::{DataFile, PartitionSpecRef};
use repark_iceberg_scan::scan::{
    CombinedScanTask, FileScanTask, PartitionWork, ScanFilterMode, TableScan, assign_partition_work,
};
use repark_iceberg_scan::table::Table;
use repark_iceberg_write::dml::{DmlError, push_lineage_scan_columns};
use repark_iceberg_write::writer::partitioning::fanout_writer::ascending_partition_order;

use super::{
    IsolationLevel, maybe_to_branch, maybe_validate_from_snapshot, resolve_affected_data_files,
};
use crate::transaction::{ApplyTransactionAction, Transaction};

pub fn cow_scan(
    table: &Table,
    table_schema: &SchemaRef,
    scan_snapshot_id: Option<i64>,
    prune: Option<Predicate>,
) -> Result<TableScan, DmlError> {
    let mut projection: Vec<String> = table_schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    projection.push(RESERVED_COL_NAME_FILE.to_string());
    push_lineage_scan_columns(&mut projection, table.metadata().format_version());

    let mut builder = table.scan().select(projection).project_current_schema();
    if let Some(snapshot_id) = scan_snapshot_id {
        builder = builder.snapshot_id(snapshot_id);
    }
    if let Some(prune) = prune {
        builder = builder.with_file_prune_only(prune);
    }
    builder.build().map_err(DmlError::Iceberg)
}

pub async fn copy_on_write_tasks(
    table: &Table,
    table_schema: &SchemaRef,
    scan_snapshot_id: Option<i64>,
    prune: Option<Predicate>,
) -> Result<Vec<FileScanTask>, DmlError> {
    cow_scan(table, table_schema, scan_snapshot_id, prune)?
        .plan_files()
        .await
        .map_err(DmlError::Iceberg)?
        .try_collect()
        .await
        .map_err(DmlError::Iceberg)
}

pub fn split_files_by_size(
    tasks: &[FileScanTask],
    max_groups: usize,
    min_group_bytes: usize,
) -> Vec<Vec<FileScanTask>> {
    let size = |task: &FileScanTask| u128::from(task.file_size_in_bytes.max(1));
    let total: u128 = tasks.iter().map(size).sum();
    let filled = usize::try_from(total / min_group_bytes.max(1) as u128).unwrap_or(usize::MAX);
    let count = max_groups.min(tasks.len()).min(filled);
    if count <= 1 {
        return vec![tasks.to_vec()];
    }
    let mut tasks = tasks.to_vec();
    tasks.sort_by(|left, right| match (&left.partition, &right.partition) {
        (Some(left), Some(right)) => ascending_partition_order(left, right),
        (left, right) => left.is_some().cmp(&right.is_some()),
    });
    if count == tasks.len() {
        return tasks.into_iter().map(|task| vec![task]).collect();
    }
    let mut groups = vec![Vec::new(); count];
    let mut before = 0_u128;
    for task in tasks {
        let bytes = size(&task);
        let group = (2 * before + bytes) * count as u128 / (2 * total);
        let group = usize::try_from(group).map_or(count - 1, |group| group.min(count - 1));
        groups[group].push(task);
        before += bytes;
    }
    groups.retain(|group| !group.is_empty());
    groups
}

pub fn affected_tasks(tasks: &[FileScanTask], affected: &HashSet<String>) -> Vec<FileScanTask> {
    tasks
        .iter()
        .filter(|task| affected.contains(task.data_file_path()))
        .cloned()
        .collect()
}

pub fn writes_in_partitions(
    table: &Table,
    tasks: &[FileScanTask],
    partition_spec: &PartitionSpecRef,
    assigned: &[String],
) -> bool {
    let metadata = table.metadata();
    if !metadata.default_sort_order().is_unsorted() {
        return false;
    }
    if partition_spec.is_unpartitioned() {
        return true;
    }
    let columns = metadata.current_schema().as_struct();
    tasks.iter().all(|task| {
        task.partition_spec
            .as_ref()
            .is_some_and(|written| written.spec_id() == partition_spec.spec_id())
    }) && (assigned.is_empty()
        || partition_spec.fields().iter().all(|field| {
            columns
                .field_by_id(field.source_id)
                .is_some_and(|source| !assigned.contains(&source.name))
        }))
}

pub fn partition_work(
    tasks: &[FileScanTask],
    max_groups: usize,
    min_group_bytes: usize,
) -> Vec<PartitionWork> {
    let groups: Vec<CombinedScanTask> = split_files_by_size(tasks, max_groups, min_group_bytes)
        .into_iter()
        .map(CombinedScanTask::new)
        .collect();
    let count = groups.len();
    assign_partition_work(0, ScanFilterMode::FilePruneOnly, groups, count)
}

#[allow(clippy::too_many_arguments)]
pub async fn commit_copy_on_write_delete(
    table: &Table,
    catalog: &dyn Catalog,
    affected: &HashSet<String>,
    new_files: Vec<DataFile>,
    prune: Option<Predicate>,
    isolation: IsolationLevel,
    scan_snapshot_id: Option<i64>,
    commit_branch: Option<&str>,
) -> Result<(), DmlError> {
    // Commit: remove the affected source files, add the rewritten ones. The removals carry FULL
    // `DataFile` metadata, so the §5 conflicting-deletes check is LIVE. It tests concurrent delete
    // files against partition and metrics, which a bare path cannot carry.
    let removed_data_files = resolve_affected_data_files(table, affected, scan_snapshot_id).await?;
    let tx = Transaction::new(table);
    let mut action = tx
        .overwrite_files()
        .delete_data_files(removed_data_files)
        .add_files(new_files)
        .conflict_detection_filter(prune.unwrap_or(Predicate::AlwaysTrue))
        .validate_no_conflicting_deletes();
    action = maybe_validate_from_snapshot(action, scan_snapshot_id, |action, snapshot_id| {
        action.validate_from_snapshot(snapshot_id)
    });
    if isolation == IsolationLevel::Serializable {
        action = action.validate_no_conflicting_data();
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

#[allow(clippy::too_many_arguments)]
pub async fn commit_copy_on_write_update(
    table: &Table,
    catalog: &dyn Catalog,
    affected: &HashSet<String>,
    new_files: Vec<DataFile>,
    prune: Option<Predicate>,
    isolation: IsolationLevel,
    scan_snapshot_id: Option<i64>,
    commit_branch: Option<&str>,
) -> Result<(), DmlError> {
    // Commit: remove the affected source files, add the rewritten ones. The removals carry FULL
    // metadata, not bare paths, because the §5 conflicting-deletes check needs partition and metrics.
    // Java's isolation switch does not branch on the command, so this matches the DELETE recipe.
    let removed_data_files = resolve_affected_data_files(table, affected, scan_snapshot_id).await?;
    let tx = Transaction::new(table);
    let mut action = tx
        .overwrite_files()
        .delete_data_files(removed_data_files)
        .add_files(new_files)
        .conflict_detection_filter(prune.unwrap_or(Predicate::AlwaysTrue))
        .validate_no_conflicting_deletes();
    action = maybe_validate_from_snapshot(action, scan_snapshot_id, |action, snapshot_id| {
        action.validate_from_snapshot(snapshot_id)
    });
    if isolation == IsolationLevel::Serializable {
        action = action.validate_no_conflicting_data();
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
