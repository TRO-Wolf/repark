use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::error::Result;
use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
use datafusion::prelude::SessionContext;
use iceberg::Catalog;
use iceberg::table::Table;

use super::rewrite::{affected_files, plan_file_rewrite};
use super::{PredicateDmlSpec, affected_rewrite_scan, spec_snapshot_id};
use crate::write::empty_commit::commits_when_nothing_changes;
use crate::write::merge::cow_scratch::quote_scratch_name;
use crate::write::merge::{
    CommitScope, commit_overwrite_on_ref, quote_ident, resolve_affected_data_files,
};
use crate::write::position_delete::PositionDeletePair;
use crate::write::position_delete_batch::position_delete_batch_rows;
use crate::write::row_level::RowLevelWrite;
use crate::write::session_write_conf::resolve_empty_session_write;

pub(super) struct IdentityRewrite<'a> {
    pub(super) pairs: Vec<PositionDeletePair>,
    pub(super) updated: Vec<RecordBatch>,
    pub(super) assigned: &'a [String],
}

impl IdentityRewrite<'_> {
    pub(super) fn without_rows(pairs: Vec<PositionDeletePair>) -> Self {
        Self {
            pairs,
            updated: Vec::new(),
            assigned: &[],
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_identity_cow(
    ctx: &SessionContext,
    catalog: &Arc<dyn Catalog>,
    table: &Table,
    write_schema: &datafusion::arrow::datatypes::SchemaRef,
    snapshot_id: Option<i64>,
    rewrite: IdentityRewrite<'_>,
    scope: &CommitScope,
    branch: Option<&str>,
) -> Result<()> {
    position_delete_batch_rows(table.metadata().properties())?;
    let affected = affected_files(&rewrite.pairs);
    let (snapshot_extra, staging) = resolve_empty_session_write(ctx)?;
    let write = RowLevelWrite::new(ctx, table, write_schema, &staging);
    let files = plan_file_rewrite(
        table,
        write_schema,
        affected_rewrite_scan(ctx, table, snapshot_id, write_schema, &affected),
        &ctx.copied_config(),
        &rewrite.pairs,
        rewrite.updated,
        rewrite.assigned,
    )
    .await?;
    let new_files = write
        .write_rewritten_files(files.plan, files.rows_keep_their_partition)
        .await?;
    let affected_entries = resolve_affected_data_files(table, snapshot_id, &affected).await?;
    commit_overwrite_on_ref(
        catalog,
        table,
        snapshot_id,
        affected_entries,
        new_files,
        scope,
        branch,
        &snapshot_extra,
    )
    .await
}

pub(super) async fn commit_unchanged(
    ctx: &SessionContext,
    catalog: &Arc<dyn Catalog>,
    table: &Table,
    scope: &CommitScope,
    target_name: &str,
    spec: &PredicateDmlSpec,
) -> Result<()> {
    if !commits_when_nothing_changes(ctx)
        || (spec.assignments.is_none() && never_matches(ctx, target_name, spec).await?)
    {
        return Ok(());
    }
    let (snapshot_extra, _) = resolve_empty_session_write(ctx)?;
    commit_overwrite_on_ref(
        catalog,
        table,
        spec_snapshot_id(table, spec),
        Vec::new(),
        Vec::new(),
        &scope.clone().committing_nothing(),
        spec.branch.as_deref(),
        &snapshot_extra,
    )
    .await
}

async fn never_matches(
    ctx: &SessionContext,
    target_name: &str,
    spec: &PredicateDmlSpec,
) -> Result<bool> {
    let sql = format!(
        "SELECT 1 FROM {scratch} AS {alias} WHERE {selection}",
        scratch = quote_scratch_name(target_name),
        alias = quote_ident(&spec.target_alias),
        selection = spec.selection_sql,
    );
    let plan = ctx.sql(&sql).await?.into_optimized_plan()?;
    let mut current = &plan;
    while let LogicalPlan::Projection(projection) = current {
        current = projection.input.as_ref();
    }
    Ok(matches!(
        current,
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            ..
        })
    ))
}
