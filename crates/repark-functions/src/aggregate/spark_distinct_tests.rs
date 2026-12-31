use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array};
use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::execution::SessionStateBuilder;
use datafusion::functions_aggregate::covariance::covar_pop_udaf;
use datafusion::logical_expr::Accumulator;
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::optimizer::{Analyzer, AnalyzerRule};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::prelude::SessionContext;

use super::native_distinct::{
    NativeDistinctAggregateGuard, insert_native_distinct_kernels_before_coercion,
};

const PAIRS: &str = "(VALUES \
    (1, CAST('1.0' AS DOUBLE), CAST('2.0' AS DOUBLE)), \
    (1, CAST('1.0' AS DOUBLE), CAST('2.0' AS DOUBLE)), \
    (1, CAST('-0.0' AS DOUBLE), CAST('5.0' AS DOUBLE)), \
    (1, CAST('0.0' AS DOUBLE), CAST('5.0' AS DOUBLE)), \
    (1, CAST('NaN' AS DOUBLE), CAST('1.0' AS DOUBLE)), \
    (1, -CAST('NaN' AS DOUBLE), CAST('1.0' AS DOUBLE)), \
    (1, CAST('3.0' AS DOUBLE), CAST(NULL AS DOUBLE)), \
    (1, CAST(NULL AS DOUBLE), CAST('7.0' AS DOUBLE)), \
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
        vec!["2.6666666666666665 | 2.6666666666666665 | 2.5714285714285716"]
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

async fn outcome(ctx: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
    let frame = ctx.sql(sql).await.map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    Ok(render(&batches))
}

fn spark_kernels_under(rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>) -> SessionContext {
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new()
            .with_default_features()
            .with_analyzer_rules(rules)
            .build(),
    );
    crate::register_all(&ctx);
    ctx
}

#[tokio::test]
async fn the_native_rule_gives_back_the_engine_s_own_kernel_for_a_distinct_aggregate() {
    let native = SessionContext::new();
    let swapped = spark_kernels_under(
        insert_native_distinct_kernels_before_coercion(Analyzer::new().rules)
            .expect("native rules"),
    );
    let kept = spark_kernels_under(Analyzer::new().rules);
    for (sql, refused) in [
        (
            format!(
                "SELECT g, stddev(DISTINCT y) AS r, count(y) AS n FROM {PAIRS} GROUP BY g ORDER BY g"
            ),
            true,
        ),
        (
            format!(
                "SELECT g, stddev(DISTINCT y) OVER (PARTITION BY g) AS r FROM {PAIRS} ORDER BY g"
            ),
            true,
        ),
        (
            format!(
                "SELECT g, var_samp(DISTINCT y) AS r, var_pop(DISTINCT x) AS q FROM {PAIRS} \
                 GROUP BY g ORDER BY g"
            ),
            false,
        ),
    ] {
        let expected = outcome(&native, &sql).await;
        assert_eq!(expected.is_err(), refused, "{sql}: {expected:?}");
        assert_eq!(outcome(&swapped, &sql).await, expected, "{sql}");
        if refused {
            let kept = outcome(&kept, &sql).await;
            assert!(kept.is_ok(), "{sql}: {kept:?}");
        }
    }
}

const EDGES: &str = "(VALUES \
    (104, CAST('Infinity' AS DOUBLE), CAST('1.0' AS DOUBLE)), \
    (104, CAST('1.0' AS DOUBLE), CAST('2.0' AS DOUBLE)), \
    (104, CAST('2.0' AS DOUBLE), CAST('-Infinity' AS DOUBLE)), \
    (104, CAST('3.0' AS DOUBLE), CAST('4.0' AS DOUBLE)), \
    (104, CAST('3.0' AS DOUBLE), CAST('4.0' AS DOUBLE)), \
    (108, CAST('1e300' AS DOUBLE), CAST('1e300' AS DOUBLE)), \
    (108, CAST('-1e300' AS DOUBLE), CAST('2e300' AS DOUBLE)), \
    (108, CAST('1e300' AS DOUBLE), CAST('-1e300' AS DOUBLE)), \
    (108, CAST('5.0' AS DOUBLE), CAST('6.0' AS DOUBLE))) AS t(g, x, y)";

#[tokio::test]
async fn a_distinct_mean_or_spread_over_infinite_or_huge_values_answers_by_spark_s_formulas() {
    let ctx = spark();
    for (call, low, high) in [
        ("regr_avgx(DISTINCT x, y)", "-inf", "5e299"),
        ("regr_avgy(DISTINCT y, x)", "-inf", "5e299"),
        ("regr_sxx(DISTINCT x, y)", "NaN", "NaN"),
        ("regr_syy(DISTINCT x, y)", "NaN", "inf"),
        ("var_samp(DISTINCT x)", "NaN", "inf"),
        ("var_pop(DISTINCT y)", "NaN", "NaN"),
        ("stddev_pop(DISTINCT y)", "NaN", "NaN"),
        ("stddev(DISTINCT x)", "NaN", "inf"),
    ] {
        assert_eq!(
            answer(
                &ctx,
                &format!("SELECT g, {call}, count(*) FROM {EDGES} GROUP BY g ORDER BY g"),
            )
            .await,
            vec![format!("104 | {low} | 5"), format!("108 | {high} | 4")],
            "{call}"
        );
    }
}

fn distinct_covariance() -> Box<dyn Accumulator> {
    let fields: Vec<FieldRef> = vec![
        Arc::new(Field::new("y", DataType::Float64, true)),
        Arc::new(Field::new("x", DataType::Float64, true)),
    ];
    let schema = Schema::new(fields.clone());
    let exprs: Vec<Arc<dyn PhysicalExpr>> =
        vec![Arc::new(Column::new("y", 0)), Arc::new(Column::new("x", 1))];
    let udaf = covar_pop_udaf();
    let return_field = udaf.return_field(&fields).expect("a field");
    let args = AccumulatorArgs {
        return_field,
        schema: &schema,
        ignore_nulls: false,
        order_bys: &[],
        is_reversed: false,
        name: "covar_pop",
        is_distinct: true,
        exprs: &exprs,
        expr_fields: &fields,
    };
    super::spark_distinct::accumulator(udaf, &args).expect("an accumulator")
}

fn pair_columns(rows: std::ops::Range<usize>) -> Vec<ArrayRef> {
    let ys: Vec<Option<f64>> = rows
        .clone()
        .map(|row| match row {
            4096 => Some(-0.0),
            4097 => Some(0.0),
            4098 => None,
            row => Some(f64::from(u16::try_from(row % 2048).expect("small")) * 0.5),
        })
        .collect();
    let xs: Vec<Option<f64>> = rows
        .map(|row| match row {
            4096 | 4097 => Some(1.0),
            4098 => Some(5.0),
            row => Some(f64::from(u16::try_from(row % 1024).expect("small"))),
        })
        .collect();
    vec![
        Arc::new(Float64Array::from(ys)),
        Arc::new(Float64Array::from(xs)),
    ]
}

#[test]
fn a_distinct_pair_aggregate_over_doubles_keeps_a_small_typed_set_and_merges_to_one_answer() {
    let mut whole = distinct_covariance();
    whole.update_batch(&pair_columns(0..4099)).expect("update");
    let mut first = distinct_covariance();
    first.update_batch(&pair_columns(0..2000)).expect("update");
    let mut second = distinct_covariance();
    second
        .update_batch(&pair_columns(2000..4099))
        .expect("update");
    let mut merged = distinct_covariance();
    for part in [&mut first, &mut second] {
        let states: Vec<ArrayRef> = part
            .state()
            .expect("a state")
            .iter()
            .map(|state| state.to_array().expect("an array"))
            .collect();
        merged.merge_batch(&states).expect("merge");
    }
    let answer = whole.evaluate().expect("evaluate");
    let ScalarValue::Float64(Some(value)) = answer else {
        panic!("covar_pop answered {answer:?}");
    };
    assert_eq!(merged.evaluate().expect("evaluate"), answer);
    assert_eq!(value.to_bits(), 0x40e5_6297_b089_7ee5, "{value:?}");
    let distinct_pairs = 2048 + 2;
    assert!(
        whole.size() < distinct_pairs * 80,
        "{} bytes for {distinct_pairs} pairs",
        whole.size()
    );
}
