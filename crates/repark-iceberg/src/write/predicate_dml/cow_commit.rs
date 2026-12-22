use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use iceberg::Catalog;
use iceberg::table::Table;

use super::affected_rewrite_scan;
use super::rewrite::{affected_files, plan_file_rewrite};
use crate::write::merge::{CommitScope, commit_overwrite_on_ref, resolve_affected_data_files};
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
