use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use iceberg::Catalog;
use iceberg::table::Table;

use crate::write::concurrency::concurrency_from_ctx;
use crate::write::merge::{
    CommitScope, KnownPartitions, RowDeltaKind, commit_row_delta_kind_on_ref,
};
use crate::write::position_delete::PositionDeletePair;
use crate::write::row_level::{RowLevelWrite, rows_in_memory};
use crate::write::session_write_conf::resolve_empty_session_write;

#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_identity_delete_mor(
    ctx: &SessionContext,
    catalog: &Arc<dyn Catalog>,
    table: &Table,
    snapshot_id: Option<i64>,
    pairs: Vec<PositionDeletePair>,
    scope: &CommitScope,
    known_partitions: KnownPartitions,
    branch: Option<&str>,
) -> Result<()> {
    let (snapshot_extra, staging) = resolve_empty_session_write(ctx)?;
    commit_row_delta_kind_on_ref(
        catalog,
        table,
        snapshot_id,
        pairs,
        Vec::new(),
        concurrency_from_ctx(ctx),
        &scope.row_delta(RowDeltaKind::Delete),
        branch,
        known_partitions,
        &snapshot_extra,
        &staging,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_identity_update_mor(
    ctx: &SessionContext,
    catalog: &Arc<dyn Catalog>,
    table: &Table,
    write_schema: &datafusion::arrow::datatypes::SchemaRef,
    snapshot_id: Option<i64>,
    rewrite: (Vec<PositionDeletePair>, Vec<RecordBatch>),
    scope: &CommitScope,
    known_partitions: KnownPartitions,
    branch: Option<&str>,
) -> Result<()> {
    let (pairs, data_batches) = rewrite;
    let (snapshot_extra, staging) = resolve_empty_session_write(ctx)?;
    let write = RowLevelWrite::new(ctx, table, write_schema, &staging);
    let rows = rows_in_memory(data_batches)?;
    let data_files = write.write_new_rows(rows.into_iter().collect()).await?;
    commit_row_delta_kind_on_ref(
        catalog,
        table,
        snapshot_id,
        pairs,
        data_files,
        concurrency_from_ctx(ctx),
        &scope.row_delta(RowDeltaKind::Merge),
        branch,
        known_partitions,
        &snapshot_extra,
        &staging,
    )
    .await
}
