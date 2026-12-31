use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::execution::SessionStateBuilder;
use datafusion::optimizer::Analyzer;
use datafusion::prelude::{SessionConfig, SessionContext};

use super::collect_nulls::insert_native_collect_list_before_coercion;

const ROWS: &str = "(VALUES (1, 1, 1, true), (1, CAST(NULL AS INT), 2, false), (1, 1, 3, false), \
                    (2, 5, 1, false)) AS t(g, v, o, f)";

fn context(
    rules: Vec<std::sync::Arc<dyn datafusion::optimizer::AnalyzerRule + Send + Sync>>,
) -> SessionContext {
    let mut config = SessionConfig::new();
    config.options_mut().sql_parser.dialect = datafusion::config::Dialect::Databricks;
    SessionContext::new_with_state(
        SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_analyzer_rules(rules)
            .build(),
    )
}

fn spark() -> SessionContext {
    let rules = crate::analyzer_rules_with_higher_order_preparation(Analyzer::new().rules)
        .expect("spark rules");
    let ctx = context(rules);
    crate::register_all(&ctx);
    ctx
}

async fn text(ctx: &SessionContext, sql: &str) -> Result<String, String> {
    let frame = ctx.sql(sql).await.map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    Ok(pretty_format_batches(&batches)
        .map_err(|error| error.to_string())?
        .to_string())
}

#[tokio::test]
async fn an_ignore_nulls_clause_on_a_spark_collect_refuses_by_spark_s_class() {
    let ctx = spark();
    for (call, name) in [
        ("array_agg(DISTINCT v) IGNORE NULLS", "collect_list"),
        ("collect_list(v) IGNORE NULLS", "collect_list"),
    ] {
        for sql in [
            format!("SELECT g, {call} AS r FROM {ROWS} GROUP BY g"),
            format!("SELECT {call} AS r FROM {ROWS}"),
            format!("SELECT g, {call} OVER (PARTITION BY g) AS r FROM {ROWS}"),
        ] {
            let error = text(&ctx, &sql).await.expect_err(&sql);
            assert!(
                error.contains(&format!(
                    "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The \
                     function `{name}` does not support IGNORE NULLS. SQLSTATE: 42000"
                )),
                "{sql}: {error}"
            );
        }
    }
    let answer = text(
        &ctx,
        &format!(
            "SELECT g, collect_set(v) AS s, collect_list(v) AS l, \
             coalesce(array_agg(v) IGNORE NULLS, make_array()) AS a FROM {ROWS} GROUP BY g ORDER BY g"
        ),
    )
    .await
    .expect("collects without the clause answer");
    assert!(answer.contains("| 1 | [1] | [1, 1] | [1, 1] |"), "{answer}");
}

#[tokio::test]
async fn the_native_rule_gives_back_the_engine_s_own_array_agg() {
    let native = context(Analyzer::new().rules);
    let swapped = context(
        insert_native_collect_list_before_coercion(Analyzer::new().rules).expect("native rules"),
    );
    let kept = context(Analyzer::new().rules);
    for ctx in [&swapped, &kept] {
        ctx.register_udaf(
            super::spark_collect::array_agg_udaf_spark()
                .as_ref()
                .clone(),
        );
    }
    for (sql, spark_departs) in [
        (
            format!(
                "SELECT g, array_agg(v) FILTER (WHERE f) AS r FROM {ROWS} GROUP BY g ORDER BY g"
            ),
            true,
        ),
        (
            format!(
                "SELECT g, o, array_agg(v) FILTER (WHERE f) OVER (PARTITION BY g ORDER BY o ROWS \
                 BETWEEN 1 PRECEDING AND CURRENT ROW) AS r FROM {ROWS} ORDER BY g, o"
            ),
            true,
        ),
        (
            format!("SELECT g, array_agg(v) IGNORE NULLS AS r FROM {ROWS} GROUP BY g ORDER BY g"),
            false,
        ),
    ] {
        let expected = text(&native, &sql).await.expect("native");
        assert_eq!(
            text(&swapped, &sql).await.expect("swapped"),
            expected,
            "{sql}"
        );
        let kept = text(&kept, &sql).await.expect("kept");
        assert_eq!(kept != expected, spark_departs, "{sql}: {kept}");
    }
}
