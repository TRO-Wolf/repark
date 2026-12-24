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

//! `DELETE FROM` and `UPDATE` physical plans. One `UInt64` `count` row, per DataFusion's DML contract.
//!
//! | Mode | Writes | Commit |
//! |---|---|---|
//! | `merge-on-read` | position deletes or deletion vectors, plus new rows for UPDATE | `RowDelta` |
//! | `copy-on-write` (default) | rewrite of files that hold a matched row | `OverwriteFiles` |
//!
//! The original DataFusion `WHERE` is the contract. Iceberg pushdown is inexact and would over-delete.
//! Copy-on-write is two-pass: the affected set must be complete before the first survivor is written.
//! | Path | Always validates | Serializable adds |
//! |---|---|---|
//! | copy-on-write DELETE and UPDATE | no conflicting deletes | no conflicting data |
//! | merge-on-read DELETE (V2) | referenced data files exist; skip `Operation::Delete` | no conflicting data files |
//! | merge-on-read DELETE (V3) | every replacement DV reference exists; `validate_deleted_files` (F-17, named Java skip-delete divergence) | no conflicting data files |
//! | merge-on-read UPDATE | files exist, deleted files, no conflicting delete files | no conflicting data files |

use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt64Array};
use datafusion::arrow::compute::kernels::zip::zip;
use datafusion::arrow::compute::{filter_record_batch, not};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::TryStreamExt;
use iceberg::Catalog;
use iceberg::delete_vector_container::DvContainerClose;
pub(crate) use iceberg::dml::{
    IsolationLevel, WRITE_DELETE_ISOLATION_LEVEL, WRITE_DELETE_MODE, WRITE_UPDATE_ISOLATION_LEVEL,
    WRITE_UPDATE_MODE, WriteMode,
};
use iceberg::dml::{
    MergeOnReadScan, Unchanged, attach_lineage, attach_update_lineage, commit_copy_on_write_delete,
    commit_copy_on_write_update, filter_lineage_columns, matched_rows_per_file, push_deleted_pairs,
    push_updated_pairs, resolve_scan_snapshot_id,
};
use iceberg::expr::Predicate;
use iceberg::spec::PartitionSpecRef;
use iceberg::table::Table;

use super::file_groups::{CopyOnWriteFiles, MatchedRows, RewriteRows};
use super::nothing_changed::commit_if_asked;
use super::row_lineage::StreamingDataFileWriter;
use crate::error::dml_error;
use crate::to_datafusion_error;

/// `DELETE FROM` plan. It finds the matching rows, writes the deletes, commits, and counts.
pub(crate) struct IcebergDeleteExec {
    table: Table,
    catalog: Arc<dyn Catalog>,
    /// The EXACT row filter, or `None` to delete every row (`DELETE FROM t`).
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Iceberg file prune only. Never replaces [`predicate`].
    prune: Option<Predicate>,
    mode: WriteMode,
    /// The §5 isolation level, resolved at plan time from `write.delete.isolation-level`.
    isolation: IsolationLevel,
    /// The scan's projection base, and the schema the `predicate` is bound to.
    table_schema: SchemaRef,
    count_schema: SchemaRef,
    plan_properties: Arc<PlanProperties>,
    commit_branch: Option<String>,
    partition_spec: PartitionSpecRef,
}

impl IcebergDeleteExec {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        table: Table,
        catalog: Arc<dyn Catalog>,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        prune: Option<Predicate>,
        mode: WriteMode,
        isolation: IsolationLevel,
        table_schema: SchemaRef,
        commit_branch: Option<String>,
        partition_spec: PartitionSpecRef,
    ) -> Self {
        let count_schema = Self::make_count_schema();
        let plan_properties = Self::compute_properties(Arc::clone(&count_schema));
        Self {
            table,
            catalog,
            predicate,
            prune,
            mode,
            isolation,
            table_schema,
            count_schema,
            plan_properties,
            commit_branch,
            partition_spec,
        }
    }

    pub(crate) fn compute_properties(schema: SchemaRef) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ))
    }

    pub(crate) fn make_count_schema() -> SchemaRef {
        Arc::new(ArrowSchema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]))
    }

    pub(crate) fn make_count_batch(schema: SchemaRef, count: u64) -> DFResult<RecordBatch> {
        let count_array = Arc::new(UInt64Array::from(vec![count])) as ArrayRef;
        RecordBatch::try_new(schema, vec![count_array]).map_err(|e| {
            DataFusionError::ArrowError(
                Box::new(e),
                Some("Failed to make delete count batch".into()),
            )
        })
    }
}

impl Debug for IcebergDeleteExec {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "IcebergDeleteExec(table={}, mode={:?})",
            self.table.identifier(),
            self.mode
        )
    }
}

impl DisplayAs for IcebergDeleteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "IcebergDeleteExec: table={}, mode={:?}",
            self.table.identifier(),
            self.mode
        )
    }
}

impl ExecutionPlan for IcebergDeleteExec {
    fn name(&self) -> &str {
        "IcebergDeleteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "IcebergDeleteExec only has one partition, but got partition {partition}"
            )));
        }

        let table = self.table.clone();
        let catalog = Arc::clone(&self.catalog);
        let predicate = self.predicate.clone();
        let prune = self.prune.clone();
        let mode = self.mode;
        let isolation = self.isolation;
        let table_schema = Arc::clone(&self.table_schema);
        let count_schema = Arc::clone(&self.count_schema);
        let commit_branch = self.commit_branch.clone();
        let partition_spec = self.partition_spec.clone();

        let stream = futures::stream::once(async move {
            let (table, attempt) = table.begin_write().map_err(to_datafusion_error)?;
            let unchanged = Unchanged {
                table: &table,
                catalog: catalog.as_ref(),
                prune: prune.clone(),
                isolation,
                commit_branch: commit_branch.as_deref(),
            };
            let deleted = match mode {
                WriteMode::MergeOnRead => merge_on_read_delete(
                    &table,
                    catalog.as_ref(),
                    predicate,
                    prune,
                    &table_schema,
                    isolation,
                    commit_branch.as_deref(),
                )
                .await
                .map(|(deleted, _)| deleted),
                WriteMode::CopyOnWrite => {
                    copy_on_write_delete(
                        &table,
                        catalog.as_ref(),
                        predicate,
                        prune,
                        &table_schema,
                        isolation,
                        commit_branch.as_deref(),
                        partition_spec,
                        &context,
                    )
                    .await
                }
            };
            let deleted = match deleted {
                Ok(deleted) => commit_if_asked(unchanged, context.session_config(), deleted).await,
                Err(error) => Err(error),
            };
            let deleted = attempt.finish(deleted).await?;
            Self::make_count_batch(count_schema, deleted)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.count_schema),
            stream,
        )))
    }
}

/// Merge-on-read DELETE: finds the matching rows' `_file`/`_pos`, writes the delete files, and
/// commits a `RowDelta`. Returns the number of rows deleted.
///
/// The scan is consumed batch by batch. Only the matched `(path, pos)` pairs accumulate, so the
/// floor is O(matched rows), not O(1): `write_position_deletes` must group and sort the whole pair
/// set before it writes.
async fn merge_on_read_delete(
    table: &Table,
    catalog: &dyn Catalog,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    prune: Option<Predicate>,
    table_schema: &SchemaRef,
    isolation: IsolationLevel,
    commit_branch: Option<&str>,
) -> DFResult<(u64, DvContainerClose)> {
    let (scan, mut stream) =
        MergeOnReadScan::open(table, table_schema, prune.clone(), commit_branch, false)
            .await
            .map_err(dml_error)?;

    let mut pairs: Vec<(String, i64)> = Vec::new();
    while let Some(batch) = stream.try_next().await.map_err(to_datafusion_error)? {
        // Resolve the predicate's columns BY NAME. The scan's output column order is not fixed.
        let keep_mask = match &predicate {
            None => None, // `DELETE FROM t` — every row matches.
            Some(physical_expr) => {
                let columns: Vec<ArrayRef> = table_schema
                    .fields()
                    .iter()
                    .map(|field| {
                        batch.column_by_name(field.name()).cloned().ok_or_else(|| {
                            DataFusionError::Internal(format!(
                                "delete scan is missing table column '{}'",
                                field.name()
                            ))
                        })
                    })
                    .collect::<DFResult<_>>()?;
                let table_batch = super::promotion::widened_batch(table_schema, columns)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                let evaluated = physical_expr.evaluate(&table_batch)?;
                let array = evaluated.into_array(table_batch.num_rows())?;
                let mask = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "DELETE filter did not evaluate to a boolean".to_string(),
                        )
                    })?
                    .clone();
                Some(mask)
            }
        };

        push_deleted_pairs(&batch, keep_mask.as_ref(), &mut pairs).map_err(dml_error)?;
    }

    scan.commit_delete(table, catalog, pairs, prune, isolation, commit_branch)
        .await
        .map_err(dml_error)
}

/// Copy-on-write DELETE: a file-level rewrite. It finds the data files holding at least one deleted
/// row, rewrites only those files' survivors, and commits an `OverwriteFiles`. Unaffected files stay
/// untouched. The survivors span many partitions and one batch may interleave files, so the
/// [`TaskWriter`] runs with `fanout_enabled = true` and routes each row without pre-sorting.
#[allow(clippy::too_many_arguments)]
async fn copy_on_write_delete(
    table: &Table,
    catalog: &dyn Catalog,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    prune: Option<Predicate>,
    table_schema: &SchemaRef,
    isolation: IsolationLevel,
    commit_branch: Option<&str>,
    partition_spec: PartitionSpecRef,
    context: &Arc<TaskContext>,
) -> DFResult<u64> {
    let scan_snapshot_id =
        resolve_scan_snapshot_id(table, commit_branch).map_err(to_datafusion_error)?;

    let files = CopyOnWriteFiles::plan(
        table,
        table_schema,
        scan_snapshot_id,
        prune.clone(),
        Arc::clone(context),
    )
    .await?;
    let (deleted, affected) = files
        .matched_rows(matched_rows_by_file(predicate.clone(), table_schema))
        .await?;

    // No deleted rows → no-op. This also skips the second scan: a zero-match DELETE reads once.
    if deleted == 0 {
        return Ok(0);
    }

    // Pass 2 — re-scan the same snapshot and stream the survivors of affected files into the writer.
    // A row is kept when it is not deleted AND comes from an affected file. Nothing accumulates.
    //
    // `DELETE FROM t` (no predicate) is short-circuited. `match_mask` is then all-true by
    // construction, so no row can be kept: pass 2 is provably empty, not approximated.
    let new_files = if predicate.is_none() {
        Vec::new()
    } else {
        files
            .rewrite(
                &affected,
                partition_spec,
                &[],
                surviving_rows(predicate, table_schema),
            )
            .await?
    };

    commit_copy_on_write_delete(
        table,
        catalog,
        &affected,
        new_files,
        prune,
        isolation,
        scan_snapshot_id,
        commit_branch,
    )
    .await
    .map_err(dml_error)?;

    Ok(deleted)
}

fn matched_rows_by_file(
    predicate: Option<Arc<dyn PhysicalExpr>>,
    table_schema: &SchemaRef,
) -> MatchedRows {
    let table_schema = Arc::clone(table_schema);
    Arc::new(move |batch| {
        let mask = match_mask(&predicate, &table_column_batch(batch, &table_schema)?)?;
        matched_rows_per_file(batch, &mask).map_err(dml_error)
    })
}

fn surviving_rows(
    predicate: Option<Arc<dyn PhysicalExpr>>,
    table_schema: &SchemaRef,
) -> RewriteRows {
    let table_schema = Arc::clone(table_schema);
    Arc::new(move |batch| {
        let table_batch = table_column_batch(batch, &table_schema)?;
        let keep = not(&match_mask(&predicate, &table_batch)?)?;
        if keep.true_count() == 0 {
            return Ok(None);
        }
        let surviving = filter_record_batch(&table_batch, &keep)?;
        Ok(Some(
            match filter_lineage_columns(batch, &keep).map_err(dml_error)? {
                Some((row_id, last_updated)) => {
                    attach_lineage(surviving, row_id, last_updated).map_err(dml_error)?
                }
                None => surviving,
            },
        ))
    })
}

fn updated_rows(
    predicate: Option<Arc<dyn PhysicalExpr>>,
    assignments: &[(usize, Arc<dyn PhysicalExpr>)],
    table_schema: &SchemaRef,
) -> RewriteRows {
    let table_schema = Arc::clone(table_schema);
    let assignments = assignments.to_vec();
    Arc::new(move |batch| {
        let table_batch = table_column_batch(batch, &table_schema)?;
        let mask = match_mask(&predicate, &table_batch)?;
        let rewritten = apply_assignments(&table_batch, &assignments, &table_schema, Some(&mask))?;
        let every_row = BooleanArray::from(vec![true; batch.num_rows()]);
        attach_update_lineage(batch, &every_row, rewritten, Some(&mask))
            .map(Some)
            .map_err(dml_error)
    })
}

/// Evaluate the `WHERE` predicate (or all-true when `None`) over `table_batch` to a NULL-free keep mask
/// (`true` ⇒ the row matches — a NULL result is NOT a match, per SQL three-valued logic).
fn match_mask(
    predicate: &Option<Arc<dyn PhysicalExpr>>,
    table_batch: &RecordBatch,
) -> DFResult<BooleanArray> {
    let num_rows = table_batch.num_rows();
    match predicate {
        None => Ok(BooleanArray::from(vec![true; num_rows])),
        Some(physical_expr) => {
            let array = physical_expr.evaluate(table_batch)?.into_array(num_rows)?;
            let raw = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("filter did not evaluate to a boolean".to_string())
                })?;
            Ok((0..num_rows)
                .map(|row| raw.is_valid(row) && raw.value(row))
                .collect())
        }
    }
}

/// Rebuilds a batch of exactly the table columns, resolved BY NAME, in table-schema order. That is
/// the schema the `PhysicalExpr`s are bound to and the writer matches against.
fn table_column_batch(batch: &RecordBatch, table_schema: &SchemaRef) -> DFResult<RecordBatch> {
    let columns: Vec<ArrayRef> = table_schema
        .fields()
        .iter()
        .map(|field| {
            batch.column_by_name(field.name()).cloned().ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "scan is missing table column '{}'",
                    field.name()
                ))
            })
        })
        .collect::<DFResult<_>>()?;
    super::promotion::widened_batch(table_schema, columns)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// Applies the `SET` assignments to `table_batch`. With `Some(mask)` only masked-true rows take the
/// new value: copy-on-write, whose batch holds matching and non-matching rows. With `None` every row
/// is updated, because merge-on-read already filtered the batch.
fn apply_assignments(
    table_batch: &RecordBatch,
    assignments: &[(usize, Arc<dyn PhysicalExpr>)],
    table_schema: &SchemaRef,
    mask: Option<&BooleanArray>,
) -> DFResult<RecordBatch> {
    let num_rows = table_batch.num_rows();
    let mut columns: Vec<ArrayRef> = table_batch.columns().to_vec();
    for (col_idx, value_expr) in assignments {
        let new_values = value_expr.evaluate(table_batch)?.into_array(num_rows)?;
        let assigned = match mask {
            None => new_values,
            Some(mask) => zip(mask, &new_values, &columns[*col_idx])
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
        };
        // An assignment must not put a NULL into a REQUIRED column. Use `logical_null_count`: the
        // physical count is 0 for a dictionary- or REE-encoded array whose VALUES carry the NULL,
        // and `RecordBatch::try_new`'s own check is physical too, so the NULL clears both gates.
        let field = table_schema.field(*col_idx);
        if !field.is_nullable() && assigned.logical_null_count() > 0 {
            return Err(DataFusionError::Plan(format!(
                "UPDATE cannot assign NULL to required column '{}'",
                field.name()
            )));
        }
        columns[*col_idx] = assigned;
    }
    RecordBatch::try_new(Arc::clone(table_schema), columns)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// Merge-on-read UPDATE: position-delete the OLD matching rows and insert NEW rows with the updated
/// values, in one `RowDelta`. Returns the number of rows updated. The new rows go through
/// [`StreamingDataFileWriter`], which reads partition values from the POST-assignment columns.
/// Position deletes are keyed by `(path, pos)` and are partition-agnostic.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn merge_on_read_update(
    table: &Table,
    catalog: &dyn Catalog,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    prune: Option<Predicate>,
    assignments: &[(usize, Arc<dyn PhysicalExpr>)],
    table_schema: &SchemaRef,
    isolation: IsolationLevel,
    commit_branch: Option<&str>,
    partition_spec: PartitionSpecRef,
) -> DFResult<(u64, DvContainerClose)> {
    let (scan, mut stream) =
        MergeOnReadScan::open(table, table_schema, prune.clone(), commit_branch, true)
            .await
            .map_err(dml_error)?;

    // The delete side buffers the matched pairs, because `write_position_deletes` must group and
    // sort them. The new-row side streams into the writer per batch.
    let mut pairs: Vec<(String, i64)> = Vec::new();
    let mut data_writer = StreamingDataFileWriter::try_new(table, partition_spec)?;
    while let Some(batch) = stream.try_next().await.map_err(to_datafusion_error)? {
        let table_batch = table_column_batch(&batch, table_schema)?;
        let mask = match_mask(&predicate, &table_batch)?;
        if mask.true_count() == 0 {
            continue;
        }

        push_updated_pairs(&batch, &mask, &mut pairs).map_err(dml_error)?;

        // All rows here match, so the assignments need no per-row mask.
        let matching = filter_record_batch(&table_batch, &mask)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        let new_rows_batch = apply_assignments(&matching, assignments, table_schema, None)?;
        let new_rows_batch =
            attach_update_lineage(&batch, &mask, new_rows_batch, None).map_err(dml_error)?;
        data_writer.write_batch(new_rows_batch).await?;
    }

    let updated = pairs.len() as u64;
    if updated == 0 {
        // No batch ever reached the writer, so `finish` produces no file. Nothing to commit.
        let empty = data_writer.finish().await?;
        debug_assert!(empty.is_empty());
        return Ok((0, DvContainerClose::default()));
    }

    // Grouping and sorting need the whole pair set up front. Both sides complete BEFORE the single
    // commit below.
    let (close, referenced_files) = scan
        .write_update_deletes(table, &mut pairs)
        .await
        .map_err(dml_error)?;
    let data_files = data_writer.finish().await?;

    scan.commit_update(
        table,
        catalog,
        data_files,
        &close,
        referenced_files,
        prune,
        isolation,
        commit_branch,
    )
    .await
    .map_err(dml_error)?;

    Ok((updated, close))
}

/// Copy-on-write UPDATE: a file-level rewrite. It finds the data files holding at least one updated
/// row and rewrites those files in full: matched rows take the new values, the rest are carried
/// unchanged. It then commits an `OverwriteFiles`. A SET on a partition-key column moves the row to
/// its new partition, because [`StreamingDataFileWriter`] reads the post-assignment columns.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn copy_on_write_update(
    table: &Table,
    catalog: &dyn Catalog,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    prune: Option<Predicate>,
    assignments: &[(usize, Arc<dyn PhysicalExpr>)],
    table_schema: &SchemaRef,
    isolation: IsolationLevel,
    commit_branch: Option<&str>,
    partition_spec: PartitionSpecRef,
    context: &Arc<TaskContext>,
) -> DFResult<u64> {
    let scan_snapshot_id =
        resolve_scan_snapshot_id(table, commit_branch).map_err(to_datafusion_error)?;

    let files = CopyOnWriteFiles::plan(
        table,
        table_schema,
        scan_snapshot_id,
        prune.clone(),
        Arc::clone(context),
    )
    .await?;
    let (updated, affected) = files
        .matched_rows(matched_rows_by_file(predicate.clone(), table_schema))
        .await?;

    // No updated rows → no-op, and the second scan is skipped.
    if updated == 0 {
        return Ok(0);
    }

    // Pass 2 — re-scan and rewrite affected files only. Matched rows take the new SET values; other
    // rows of the SAME affected file keep their original values. Nothing accumulates.
    let assigned: Vec<String> = assignments
        .iter()
        .map(|(column, _)| table_schema.field(*column).name().clone())
        .collect();
    let new_files = files
        .rewrite(
            &affected,
            partition_spec,
            &assigned,
            updated_rows(predicate, assignments, table_schema),
        )
        .await?;

    commit_copy_on_write_update(
        table,
        catalog,
        &affected,
        new_files,
        prune,
        isolation,
        scan_snapshot_id,
        commit_branch,
    )
    .await
    .map_err(dml_error)?;

    Ok(updated)
}
#[cfg(test)]
#[path = "delete_tests.rs"]
mod tests;
