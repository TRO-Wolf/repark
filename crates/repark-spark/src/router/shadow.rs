use std::collections::HashSet;
use std::hash::BuildHasher;
use std::time::Instant;

use datafusion::error::Result;
use datafusion::prelude::{DataFrame, SessionContext};
use repark_core::{CatalogRegistry, EngineContext, StatementOrigin, TempViewSession};

use crate::write_options::StatementWriteOptions;

mod adapter;
mod bind;
mod bridge;
mod functions;
mod physical;
mod record;
mod rows;
mod settings;
mod types;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Said<'a> {
    pub(crate) origin: StatementOrigin,
    pub(crate) original: Option<&'a str>,
}

impl<'a> Said<'a> {
    pub(crate) fn of(cx: &EngineContext<'a>) -> Said<'a> {
        Said {
            origin: cx.origin,
            original: cx.original_text,
        }
    }

    pub(crate) fn plumbing() -> Said<'static> {
        Said {
            origin: StatementOrigin::Plumbing,
            original: None,
        }
    }
}

pub(crate) async fn execute_in_session<S: BuildHasher>(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    sql: &str,
    read_only_catalogs: &HashSet<String, S>,
    write_options: &StatementWriteOptions,
    temp_views: Option<&dyn TempViewSession>,
) -> Result<DataFrame> {
    execute_said(
        ctx,
        catalogs,
        sql,
        read_only_catalogs,
        write_options,
        temp_views,
        Said::plumbing(),
    )
    .await
}

pub(crate) async fn execute_said<S: BuildHasher>(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    sql: &str,
    read_only_catalogs: &HashSet<String, S>,
    write_options: &StatementWriteOptions,
    temp_views: Option<&dyn TempViewSession>,
    said: Said<'_>,
) -> Result<DataFrame> {
    let Some((dir, mode)) = crate::dialect::engine_shadow::shadow_of(ctx) else {
        return Box::pin(super::execute_on_old_route(
            ctx,
            catalogs,
            sql,
            read_only_catalogs,
            write_options,
            temp_views,
        ))
        .await;
    };
    let started = Instant::now();
    let result = Box::pin(super::execute_on_old_route(
        ctx,
        catalogs,
        sql,
        read_only_catalogs,
        write_options,
        temp_views,
    ))
    .await;
    let old = started.elapsed();
    let seen = bind::Seen {
        ctx,
        catalogs,
        temp_views,
        said,
        sql,
        result: &result,
        old,
        rows: mode == crate::dialect::engine_shadow::ShadowMode::Rows,
    };
    record::append(&dir, &bind::shadow(&seen).await);
    result
}
