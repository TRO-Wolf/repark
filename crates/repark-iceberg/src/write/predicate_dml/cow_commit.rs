use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use iceberg::Catalog;
use iceberg::table::Table;

use super::lineage::{rewrite_column_names, survivor_sql, update_values_schema};
use super::{register_affected_rewrite_target, register_identity_table};
use crate::write::concurrency::concurrency_from_ctx;
use crate::write::merge::cow_scratch::quote_scratch_name;
use crate::write::merge::row_lineage::table_carries_merge_lineage;
use crate::write::merge::session_staging::write_new_data_files_from_stream_with;
use crate::write::merge::{
    CommitScope, cast_one_batch_to_write_schema, commit_overwrite_on_ref, deregister_merge_scratch,
    quote_ident, resolve_affected_data_files,
};
use crate::write::position_delete::PositionDeletePair;
use crate::write::position_delete_batch::position_delete_batch_rows;
use crate::write::session_write_conf::resolve_empty_session_write;

#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_identity_update_cow(
    ctx: &SessionContext,
    catalog: &Arc<dyn Catalog>,
    table: &Table,
    write_schema: &datafusion::arrow::datatypes::SchemaRef,
    snapshot_id: Option<i64>,
    rewrite: (Vec<PositionDeletePair>, Vec<RecordBatch>),
    scope: &CommitScope,
    branch: Option<&str>,
) -> Result<()> {
    let batch_rows = position_delete_batch_rows(table.metadata().properties())?;
    let (pairs, data_batches) = rewrite;
    let mut affected: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (path, _) in &pairs {
        if seen.insert(path.clone()) {
            affected.push(path.to_string());
        }
    }
    let ident_table = register_identity_table(ctx, &pairs, batch_rows)?;
    let rewrite_name =
        register_affected_rewrite_target(ctx, table, snapshot_id, write_schema, &affected)?;
    let carry_lineage = table_carries_merge_lineage(table);
    let values_schema = update_values_schema(write_schema, carry_lineage);
    let new_table = register_update_values_table(ctx, &values_schema, data_batches)?;
    let columns = rewrite_column_names(write_schema, carry_lineage)
        .iter()
        .map(|name| quote_ident(name))
        .collect::<Vec<_>>()
        .join(", ");
    let rewrite_sql = format!(
        "{survivors} UNION ALL SELECT {columns} FROM {newvals}",
        survivors = survivor_sql(write_schema, &rewrite_name, &ident_table, carry_lineage),
        newvals = quote_scratch_name(&new_table),
    );
    let rewrite_result = async {
        let stream = ctx.sql(&rewrite_sql).await?.execute_stream().await?;
        let (_, staging) = resolve_empty_session_write(ctx)?;
        write_new_data_files_from_stream_with(
            table,
            write_schema,
            stream,
            concurrency_from_ctx(ctx).with_max_concurrent_files(1)?,
            &staging,
        )
        .await
    }
    .await;
    let _ = ctx.deregister_table(ident_table.as_str());
    let _ = ctx.deregister_table(new_table.as_str());
    let _ = deregister_merge_scratch(ctx, &rewrite_name);
    let new_files = rewrite_result?;
    let affected_entries = resolve_affected_data_files(table, snapshot_id, &affected).await?;
    let (snapshot_extra, _) = resolve_empty_session_write(ctx)?;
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

fn register_update_values_table(
    ctx: &SessionContext,
    values_schema: &SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<String> {
    if batches.is_empty() {
        return Err(DataFusionError::Internal(
            "identity UPDATE COW rewrite has no new-value batches".to_string(),
        ));
    }
    let batches = batches
        .into_iter()
        .map(|batch| cast_one_batch_to_write_schema(values_schema, &batch))
        .collect::<Result<Vec<_>>>()?;
    let provider = MemTable::try_new(Arc::clone(values_schema), vec![batches])?;
    crate::write::merge::cow_scratch::register_scratch_provider(ctx, Arc::new(provider), "pred_upd")
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_identity_cow(
    ctx: &SessionContext,
    catalog: &Arc<dyn Catalog>,
    table: &Table,
    write_schema: &datafusion::arrow::datatypes::SchemaRef,
    snapshot_id: Option<i64>,
    pairs: &[PositionDeletePair],
    scope: &CommitScope,
    branch: Option<&str>,
) -> Result<()> {
    let batch_rows = position_delete_batch_rows(table.metadata().properties())?;
    let mut affected: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (path, _) in pairs {
        if seen.insert(path.clone()) {
            affected.push(path.to_string());
        }
    }
    let ident_table = register_identity_table(ctx, pairs, batch_rows)?;
    let rewrite_name =
        register_affected_rewrite_target(ctx, table, snapshot_id, write_schema, &affected)?;
    let rewrite_sql = survivor_sql(
        write_schema,
        &rewrite_name,
        &ident_table,
        table_carries_merge_lineage(table),
    );
    let rewrite_result = async {
        let stream = ctx.sql(&rewrite_sql).await?.execute_stream().await?;
        let concurrency = concurrency_from_ctx(ctx);
        let (_, staging) = resolve_empty_session_write(ctx)?;
        write_new_data_files_from_stream_with(table, write_schema, stream, concurrency, &staging)
            .await
    }
    .await;
    let _ = ctx.deregister_table(ident_table.as_str());
    let _ = deregister_merge_scratch(ctx, &rewrite_name);
    let new_files = rewrite_result?;
    let affected_entries = resolve_affected_data_files(table, snapshot_id, &affected).await?;
    let (snapshot_extra, _) = resolve_empty_session_write(ctx)?;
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
