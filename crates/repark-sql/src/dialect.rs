//! [`AnsiDialect`] — the ANSI door's [`SqlDialect`] implementation.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::logical_expr::planner::TypePlanner;
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::{DataFrame, SessionContext};
use repark_core::{EngineContext, SqlDialect};

/// The ANSI/Trino-flavoured statement front end.
#[derive(Debug, Clone, Copy, Default)]
pub struct AnsiDialect;

#[async_trait(?Send)]
impl SqlDialect for AnsiDialect {
    fn type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
        Some(repark_functions::spark_type_planner::ansi_type_planner())
    }

    fn configure_analyzer_rules(
        &self,
        rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
    ) -> datafusion::error::Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
        let rules = repark_functions::analyzer_rules_with_timestamp_unit_widen(rules)?;
        let mut rules = repark_functions::collection::insert_map_subscript_before_coercion(rules)?;
        rules.push(Arc::new(repark_functions::collection::SparkMapRewrite));
        Ok(rules)
    }

    fn on_session_built(&self, ctx: &SessionContext) {
        repark_functions::spark_type_planner::install_ansi_planned_timestamp_cast(ctx);
        repark_functions::integer_spark::install_integer_overflow(ctx);
        repark_functions::spark_log1p::register(ctx);
        repark_functions::cast_map::register(ctx);
        repark_iceberg::write::store_cast::register_store_cast_udfs(ctx);
        ctx.register_udf(
            repark_functions::timestamp_ntz_cast::timestamp_ntz_cast_udf(false)
                .as_ref()
                .clone(),
        );
        ctx.register_udf(
            repark_functions::zone_seam::zone_seam_udf(false)
                .as_ref()
                .clone(),
        );
        ctx.register_udf(
            repark_functions::timestamp_ns_cast::narrow_timestamp_ns_udf()
                .as_ref()
                .clone(),
        );
        for zoned in [false, true] {
            ctx.register_udf(
                repark_functions::timestamp_ns_cast::timestamp_ns_cast_udf(zoned)
                    .as_ref()
                    .clone(),
            );
        }
        for safe in [false, true] {
            ctx.register_udf(
                repark_functions::timestamp_ns_cast::nested_timestamp_ns_cast_udf(safe)
                    .as_ref()
                    .clone(),
            );
        }
    }

    async fn execute(
        &self,
        cx: EngineContext<'_>,
        query: &str,
    ) -> datafusion::error::Result<DataFrame> {
        crate::router::execute(cx, query).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use datafusion::prelude::SessionContext;
    use repark_core::CatalogRegistry;

    use super::*;

    /// The dialect reaches the router: a plain read runs through `execute` unchanged.
    #[tokio::test]
    async fn ansi_dialect_execute_runs_the_router() {
        let ctx = SessionContext::new();
        let catalogs = CatalogRegistry::new();
        let read_only = HashSet::new();
        let frame = AnsiDialect
            .execute(
                EngineContext::new(&ctx, &catalogs, &read_only),
                "SELECT 1 AS a",
            )
            .await
            .expect("a plain SELECT must run");
        let batches = frame.collect().await.expect("collect");
        assert_eq!(batches[0].num_rows(), 1);
    }

    /// The dialect carries the router's guards, so scripts refuse through the seam.
    #[tokio::test]
    async fn dialect_carries_the_guard_set() {
        let ctx = SessionContext::new();
        let catalogs = CatalogRegistry::new();
        let read_only = HashSet::new();
        let err = AnsiDialect
            .execute(
                EngineContext::new(&ctx, &catalogs, &read_only),
                "SELECT 1; SELECT 2",
            )
            .await
            .expect_err("a script must refuse through the seam")
            .to_string();
        assert!(err.contains("[PARSE_SYNTAX_ERROR]"), "guard class: {err}");
    }
}
