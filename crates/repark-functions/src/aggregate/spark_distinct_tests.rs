use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::prelude::SessionContext;

use super::native_distinct::NativeDistinctAggregateGuard;

const PAIRS: &str = "(VALUES \
    (1, CAST('1.0' AS DOUBLE), CAST('2.0' AS DOUBLE)), \
    (1, CAST('1.0' AS DOUBLE), CAST('2.0' AS DOUBLE)), \
    (1, CAST('-0.0' AS DOUBLE), CAST('5.0' AS DOUBLE)), \
    (1, CAST('0.0' AS DOUBLE), CAST('5.0' AS DOUBLE)), \
    (1, CAST('NaN' AS DOUBLE), CAST('1.0' AS DOUBLE)), \
    (1, -CAST('NaN' AS DOUBLE), CAST('1.0' AS DOUBLE)), \
    (1, CAST('3.0' AS DOUBLE), CAST(NULL AS DOUBLE)), \
    (1, CAST('4.0' AS DOUBLE), CAST('2.0' AS DOUBLE)), \
    (2, CAST('1.0' AS DOUBLE), CAST('1.0' AS DOUBLE)), \
    (2, CAST('1.0' AS DOUBLE), CAST('1.0' AS DOUBLE)), \
    (2, CAST('2.0' AS DOUBLE), CAST('2.0' AS DOUBLE)), \
    (2, CAST('3.0' AS DOUBLE), CAST('3.0' AS DOUBLE)), \
    (2, CAST('-0.0' AS DOUBLE), CAST('0.0' AS DOUBLE)), \
    (2, CAST('0.0' AS DOUBLE), CAST('-0.0' AS DOUBLE))) AS t(g, y, x)";

fn render(batches: &[RecordBatch]) -> Vec<String> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| match ScalarValue::try_from_array(column, row) {
                    Ok(value) if value.is_null() => "NULL".to_string(),
                    Ok(ScalarValue::Float64(Some(value))) => format!("{value:?}"),
                    Ok(ScalarValue::Float32(Some(value))) => format!("{value:?}"),
                    Ok(value) => value.to_string(),
                    Err(error) => panic!("cell: {error}"),
                })
                .collect();
            rows.push(cells.join(" | "));
        }
    }
    rows
}

async fn answer(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let frame = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    render(
        &frame
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}")),
    )
}

async fn refusal(ctx: &SessionContext, sql: &str) -> String {
    match ctx.sql(sql).await {
        Err(error) => error.to_string(),
        Ok(frame) => match frame.collect().await {
            Err(error) => error.to_string(),
            Ok(batches) => panic!("{sql} answered {:?}", render(&batches)),
        },
    }
}

fn spark() -> SessionContext {
    let ctx = SessionContext::new();
    crate::register_all(&ctx);
    ctx
}

#[tokio::test]
async fn a_distinct_pair_aggregate_dedupes_its_tuples_with_zeros_and_nans_folded() {
    let ctx = spark();
    assert_eq!(
        answer(
            &ctx,
            &format!(
                "SELECT g, regr_count(DISTINCT y, x), regr_count(y, x), covar_pop(DISTINCT y, x), \
                 count(y) FROM {PAIRS} GROUP BY g ORDER BY g"
            ),
        )
        .await,
        vec!["1 | 4 | 7 | NaN | 8", "2 | 4 | 6 | 1.25 | 6"]
    );
    assert_eq!(
        answer(
            &ctx,
            &format!("SELECT covar_pop(DISTINCT y, x) FROM {PAIRS} WHERE g = 2"),
        )
        .await,
        vec!["1.25"]
    );
}

#[tokio::test]
async fn a_regression_spark_rewrites_to_one_side_dedupes_that_side_alone() {
    let ctx = spark();
    assert_eq!(
        answer(
            &ctx,
            &format!(
                "SELECT regr_avgx(DISTINCT y, x), regr_avgy(DISTINCT x, y), regr_avgx(y, x) \
                 FROM {PAIRS} WHERE g = 1"
            ),
        )
        .await,
        vec!["2.666666666666667 | 2.666666666666667 | 2.5714285714285716"]
    );
}

#[tokio::test]
async fn avg_distinct_answers_beside_another_aggregate_for_each_numeric_type() {
    let ctx = spark();
    for (cast, expected) in [
        ("TINYINT", "2 | 1.5 | 6"),
        ("INT", "2 | 1.5 | 6"),
        ("BIGINT", "2 | 1.5 | 6"),
        ("FLOAT", "2 | 1.5 | 6"),
        ("DOUBLE", "2 | 1.5 | 6"),
        ("DECIMAL(10,2)", "2 | 1.500000 | 6"),
    ] {
        assert_eq!(
            answer(
                &ctx,
                &format!(
                    "SELECT g, CAST(avg(DISTINCT CAST(y AS {cast})) AS VARCHAR), count(y) \
                     FROM {PAIRS} WHERE g = 2 GROUP BY g"
                ),
            )
            .await,
            vec![expected],
            "{cast}"
        );
    }
}

#[tokio::test]
async fn nth_value_with_distinct_refuses_by_spark_s_class() {
    let ctx = spark();
    let error = refusal(
        &ctx,
        &format!("SELECT g, nth_value(DISTINCT y, 2) FROM {PAIRS} GROUP BY g"),
    )
    .await;
    assert!(
        error.contains(
            "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The \
             function `nth_value` does not support DISTINCT."
        ),
        "{error}"
    );
}

#[tokio::test]
async fn the_native_guard_refuses_each_aggregate_that_ignores_distinct_by_name() {
    let ctx = SessionContext::new();
    ctx.add_analyzer_rule(Arc::new(NativeDistinctAggregateGuard));
    for (call, name) in [
        ("corr(DISTINCT y, x)", "corr"),
        ("covar_pop(DISTINCT y, x)", "covar_pop"),
        ("regr_count(DISTINCT y, x)", "regr_count"),
        (
            "approx_percentile_cont(DISTINCT y, 0.5)",
            "approx_percentile_cont",
        ),
    ] {
        for sql in [
            format!("SELECT g, {call} FROM {PAIRS} GROUP BY g"),
            format!("SELECT * FROM (SELECT {call} AS c FROM {PAIRS}) AS s"),
        ] {
            let error = refusal(&ctx, &sql).await;
            assert!(
                error.contains(&format!(
                    "{name}(DISTINCT ...) is refused: the aggregate computes it over every row \
                     of the group and ignores DISTINCT"
                )),
                "{sql}: {error}"
            );
        }
    }
    assert_eq!(
        answer(
            &ctx,
            &format!(
                "SELECT count(DISTINCT y), regr_count(y, x) FROM {PAIRS} WHERE g = 2 AND y > 0"
            ),
        )
        .await,
        vec!["3 | 4"]
    );
}
