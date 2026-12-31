use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, AsArray, Float64Array, Int32Array, Int64Array, RecordBatch,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Schema};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr, LogicalPlan, WindowFunctionDefinition};
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;

use crate::ReparkSession;

const ROWS: usize = 3000;

fn walk() -> Vec<Option<f64>> {
    let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut price = 50.0;
    (0..ROWS)
        .map(|row| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let step = f64::from(u32::try_from(seed >> 40).unwrap()) / f64::from(1u32 << 24) - 0.5;
            price += step;
            (row % 97 != 13).then_some(price)
        })
        .collect()
}

async fn walk_context(batch_size: usize) -> SessionContext {
    let session = ReparkSession::new().unwrap();
    let context = session.context().clone();
    context
        .sql(&format!(
            "SET datafusion.execution.batch_size = {batch_size}"
        ))
        .await
        .unwrap();
    context.register_batch("walk", walk_batch()).unwrap();
    context
}

fn walk_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("g", DataType::Int64, false),
        Field::new("p", DataType::Float64, true),
    ]));
    let ids: Vec<i32> = (0..i32::try_from(ROWS).unwrap()).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids.clone())) as ArrayRef,
            Arc::new(Int64Array::from(
                ids.iter()
                    .map(|id| i64::from(*id / 1000))
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Float64Array::from(walk())) as ArrayRef,
        ],
    )
    .unwrap()
}

async fn answers(context: &SessionContext, query: &str) -> Vec<Option<f64>> {
    let batches = context.sql(query).await.unwrap().collect().await.unwrap();
    let mut found = Vec::new();
    for batch in batches {
        let column = cast(batch.column(0), &DataType::Float64).unwrap();
        found.extend(column.as_primitive::<Float64Type>().iter());
    }
    found
}

fn window_functions(plan: &LogicalPlan) -> Vec<String> {
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Window(window) = node {
            for expr in &window.window_expr {
                expr.apply(|inner| {
                    if let Expr::WindowFunction(function) = inner {
                        found.push(match &function.fun {
                            WindowFunctionDefinition::AggregateUDF(udaf) => {
                                let shown = format!("{:?}", udaf.inner());
                                let seat = shown.split([' ', '(', '{']).next().unwrap_or("");
                                format!("aggregate:{}:{seat}", udaf.name())
                            }
                            WindowFunctionDefinition::WindowUDF(udwf) => {
                                let shown = format!("{:?}", udwf.inner());
                                let seat = shown.split([' ', '(', '{']).next().unwrap_or("");
                                format!("window:{}:{seat}", udwf.name())
                            }
                        });
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    found
}

async fn planned(context: &SessionContext, call: &str, frame: &str) -> Vec<String> {
    let query = format!("SELECT {call} OVER (PARTITION BY g ORDER BY id {frame}) AS r FROM walk");
    let plan = context
        .sql(&query)
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    window_functions(&plan)
}

#[tokio::test]
async fn a_double_aggregate_over_a_moving_frame_is_planned_as_the_moving_frame_window() {
    let context = walk_context(8192).await;
    for (call, frame, seat) in [
        (
            "sum(p)",
            "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW",
            "window:sum:MovingFrameWindow",
        ),
        (
            "avg(p)",
            "ROWS BETWEEN 1 FOLLOWING AND 5 FOLLOWING",
            "window:avg:MovingFrameWindow",
        ),
        (
            "var_samp(p)",
            "RANGE BETWEEN 4 PRECEDING AND CURRENT ROW",
            "window:var:MovingFrameWindow",
        ),
        (
            "stddev_pop(p)",
            "GROUPS BETWEEN 2 PRECEDING AND 2 FOLLOWING",
            "window:stddev_pop:MovingFrameWindow",
        ),
        (
            "regr_slope(p, id)",
            "ROWS BETWEEN 19 PRECEDING AND CURRENT ROW",
            "window:regr_slope:MovingFrameWindow",
        ),
        (
            "corr(p, id)",
            "ROWS BETWEEN 19 PRECEDING AND CURRENT ROW",
            "window:corr:MovingFrameWindow",
        ),
        (
            "avg(id)",
            "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW",
            "window:avg:MovingFrameWindow",
        ),
        (
            "sum(p)",
            "RANGE BETWEEN 5 PRECEDING AND 1 PRECEDING",
            "window:sum:MovingFrameWindow",
        ),
        (
            "min(p)",
            "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW",
            "aggregate:min:SlidingGuard",
        ),
        (
            "max(p)",
            "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW",
            "aggregate:max:Max",
        ),
        (
            "max(p) FILTER (WHERE p > 50)",
            "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW",
            "aggregate:max:SlidingGuard",
        ),
        (
            "regr_count(p, p)",
            "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW",
            "aggregate:regr_count:SlidingGuard",
        ),
        (
            "sum(id)",
            "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW",
            "aggregate:sum:Sum",
        ),
        (
            "count(p)",
            "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW",
            "aggregate:count:Count",
        ),
        (
            "sum(p)",
            "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            "aggregate:sum:Sum",
        ),
        (
            "var_pop(p)",
            "ROWS BETWEEN UNBOUNDED PRECEDING AND 4 FOLLOWING",
            "aggregate:var_pop:VariancePopulation",
        ),
    ] {
        assert_eq!(
            planned(&context, call, frame).await,
            vec![seat.to_string()],
            "{call} {frame}"
        );
    }
}

async fn shown(context: &SessionContext, query: &str) -> String {
    let frame = context.sql(query).await.unwrap();
    let logical = frame.clone().into_optimized_plan().unwrap();
    let physical = frame.create_physical_plan().await.unwrap();
    format!(
        "{}\n{}",
        logical.display_indent(),
        displayable(physical.as_ref()).indent(true)
    )
}

#[tokio::test]
async fn max_min_and_count_over_a_moving_frame_plan_the_text_and_the_aggregates_datafusion_plans() {
    let repark = walk_context(8192).await;
    let plain = SessionContext::new_with_config(repark.copied_config());
    plain.register_batch("walk", walk_batch()).unwrap();
    let frame = "ROWS BETWEEN 99 PRECEDING AND CURRENT ROW";
    for (call, seat) in [
        ("max(p)", "aggregate:max:Max"),
        ("count(p)", "aggregate:count:Count"),
        ("min(p)", "aggregate:min:SlidingGuard"),
    ] {
        let query =
            format!("SELECT {call} OVER (PARTITION BY g ORDER BY id {frame}) AS r FROM walk");
        assert_eq!(
            shown(&repark, &query).await,
            shown(&plain, &query).await,
            "{call}"
        );
        assert_eq!(planned(&repark, call, frame).await, [seat], "{call}");
        assert_eq!(
            planned(&plain, call, frame).await,
            [seat.replace("SlidingGuard", "Min")],
            "{call}"
        );
    }
}

#[tokio::test]
async fn a_moving_frame_window_keeps_bounded_execution() {
    let context = walk_context(8192).await;
    let frame = context
        .sql(
            "SELECT var_samp(p) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 9 PRECEDING \
             AND CURRENT ROW) AS r FROM walk",
        )
        .await
        .unwrap();
    let physical = frame.create_physical_plan().await.unwrap();
    let shown = displayable(physical.as_ref()).indent(true).to_string();
    assert!(shown.contains("BoundedWindowAggExec"), "{shown}");
}

fn close(found: &[Option<f64>], expected: &[Option<f64>], bar: f64) -> bool {
    found.len() == expected.len()
        && found.iter().zip(expected).all(|pair| match pair {
            (Some(found), Some(expected)) if expected.is_nan() => found.is_nan(),
            (Some(found), Some(expected)) => {
                found.to_bits() == expected.to_bits()
                    || (found - expected).abs() <= bar * expected.abs()
            }
            (None, None) => true,
            _ => false,
        })
}

#[tokio::test]
async fn small_batches_answer_as_one_batch_within_the_bar_and_small_sums_to_the_bit() {
    let one = walk_context(8192).await;
    let small = walk_context(37).await;
    for (call, frame, bar) in [
        ("sum(p)", "ROWS BETWEEN 9 PRECEDING AND CURRENT ROW", 0.0),
        ("avg(p)", "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING", 0.0),
        (
            "sum(p)",
            "ROWS BETWEEN 299 PRECEDING AND CURRENT ROW",
            1e-12,
        ),
        (
            "var_samp(p)",
            "ROWS BETWEEN 49 PRECEDING AND CURRENT ROW",
            1e-9,
        ),
        (
            "stddev_pop(p)",
            "RANGE BETWEEN 30 PRECEDING AND 3 PRECEDING",
            1e-9,
        ),
        (
            "regr_slope(p, id)",
            "ROWS BETWEEN 19 PRECEDING AND CURRENT ROW",
            1e-9,
        ),
        (
            "regr_intercept(p, id)",
            "ROWS BETWEEN 1 FOLLOWING AND 40 FOLLOWING",
            1e-9,
        ),
    ] {
        let query = format!(
            "SELECT {call} OVER (PARTITION BY g ORDER BY id {frame}) AS r FROM walk ORDER BY id"
        );
        let whole = answers(&one, &query).await;
        let sliced = answers(&small, &query).await;
        assert!(close(&sliced, &whole, bar), "{call} {frame}");
    }
}

async fn values(call: &str, frame: &str, rows: &str) -> Vec<Option<f64>> {
    let session = ReparkSession::new().unwrap();
    let query = format!(
        "SELECT {call} OVER (ORDER BY i {frame}) AS r FROM (VALUES {rows}) AS t(i, v) ORDER BY i"
    );
    answers(session.context(), &query).await
}

#[tokio::test]
async fn a_min_max_or_bit_xor_answers_null_once_no_valued_row_is_left_in_its_frame() {
    let doubles = "(1, CAST(1.0 AS DOUBLE)), (2, CAST(NULL AS DOUBLE)), (3, CAST(NULL AS DOUBLE)), \
                   (4, CAST(2.0 AS DOUBLE)), (5, CAST(NULL AS DOUBLE)), (6, CAST(NULL AS DOUBLE))";
    let frame = "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";
    let spark = [Some(1.0), Some(1.0), None, Some(2.0), Some(2.0), None];
    assert_eq!(values("min(v)", frame, doubles).await, spark);
    assert_eq!(values("max(v)", frame, doubles).await, spark);
    let longs = "(1, CAST(6 AS BIGINT)), (2, CAST(NULL AS BIGINT)), (3, CAST(NULL AS BIGINT)), \
                 (4, CAST(3 AS BIGINT)), (5, CAST(5 AS BIGINT)), (6, CAST(NULL AS BIGINT))";
    let spark = [Some(6.0), Some(6.0), None, Some(3.0), Some(6.0), Some(5.0)];
    assert_eq!(values("bit_xor(v)", frame, longs).await, spark);
    let filtered = "(1, CAST(1.0 AS DOUBLE)), (2, CAST(8.0 AS DOUBLE)), (3, CAST(9.0 AS DOUBLE)), \
                    (4, CAST(2.0 AS DOUBLE))";
    let spark = [Some(1.0), Some(1.0), None, Some(2.0)];
    assert_eq!(
        values("max(v) FILTER (WHERE v < 5)", frame, filtered).await,
        spark
    );
}

#[tokio::test]
async fn regr_count_over_a_frame_that_holds_no_row_answers_zero_as_spark_does() {
    let rows = "(1, CAST(1.0 AS DOUBLE)), (2, CAST(2.0 AS DOUBLE)), (3, CAST(NULL AS DOUBLE))";
    let found = values(
        "regr_count(v, v)",
        "ROWS BETWEEN 1 FOLLOWING AND 5 FOLLOWING",
        rows,
    )
    .await;
    assert_eq!(found, [Some(1.0), Some(0.0), Some(0.0)]);
}

const SPREADLESS: &str = "(VALUES (1, 1.0, 1.0), (2, 1.0, 2.0), (3, 2.0, 3.0)) AS t(i, y, x)";

#[tokio::test]
async fn corr_answers_null_where_a_frame_holds_no_spread_on_a_session_without_the_ansi_carrier() {
    let session = ReparkSession::new().unwrap();
    let moving = answers(
        session.context(),
        &format!(
            "SELECT corr(y, x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
             AS r FROM {SPREADLESS} ORDER BY i"
        ),
    )
    .await;
    assert_eq!(moving, [None, None, Some(1.0)]);
    let running = answers(
        session.context(),
        &format!(
            "SELECT corr(y, x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT \
             ROW) AS r FROM {SPREADLESS} ORDER BY i"
        ),
    )
    .await;
    assert_eq!(running[..2], [None, None]);
    let grouped = answers(
        session.context(),
        "SELECT corr(y, x) AS r FROM (VALUES (1, 1.0, 1.0), (2, 1.0, 2.0)) AS t(i, y, x)",
    )
    .await;
    assert_eq!(grouped, [None]);
}

#[tokio::test]
async fn corr_raises_divide_by_zero_where_a_frame_holds_no_spread_on_a_session_whose_ansi_carrier_is_on()
 {
    let query = format!(
        "SELECT corr(y, x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS r \
         FROM {SPREADLESS}"
    );
    for (enabled, raises) in [(true, true), (false, false)] {
        let session = ReparkSession::new().unwrap();
        session
            .context()
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .extensions
            .insert(crate::spark_nullable::PartitionPruningAnsiConfig { enabled });
        let found = session.context().sql(&query).await.unwrap().collect().await;
        assert_eq!(
            found.is_err_and(|error| error.to_string().contains("[DIVIDE_BY_ZERO]")),
            raises,
            "carrier enabled: {enabled}"
        );
    }
}

const A: f64 = 1e9 + 1.0 / 4_194_304.0;
const B: f64 = 1e9 + 1.0 / 8_388_608.0;

fn edge_context() -> SessionContext {
    let session = ReparkSession::new().unwrap();
    let context = session.context().clone();
    let schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int32, false),
        Field::new("x", DataType::Float64, false),
        Field::new("y", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])) as ArrayRef,
            Arc::new(Float64Array::from(vec![A, B, A, B, A, B])) as ArrayRef,
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 5.0, 4.0, 9.0])) as ArrayRef,
        ],
    )
    .unwrap();
    context.register_batch("edge", batch).unwrap();
    context
}

#[tokio::test]
async fn the_edge_series_answers_its_exact_spread_where_spark_rounds_it_away() {
    let context = edge_context();
    let lift = 2f64.powi(-46);
    for (call, exact) in [
        (
            "var_pop(x)",
            [Some(0.0), Some(lift / 4.0), Some(2.0 / 9.0 * lift)],
        ),
        (
            "var_samp(x)",
            [None, Some(lift / 2.0), Some(1.0 / 3.0 * lift)],
        ),
        ("regr_slope(y, x)", [None, Some(-8_388_608.0), Some(0.0)]),
        ("corr(x, y)", [None, Some(-1.0), Some(0.0)]),
    ] {
        let found = answers(
            &context,
            &format!(
                "SELECT {call} OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS r \
                 FROM edge ORDER BY i"
            ),
        )
        .await;
        assert_eq!(
            found[..3]
                .iter()
                .map(|value| value.map(f64::to_bits))
                .collect::<Vec<_>>(),
            exact
                .iter()
                .map(|value| value.map(f64::to_bits))
                .collect::<Vec<_>>(),
            "{call}"
        );
    }
}

fn uniform(rows: usize) -> Vec<f64> {
    let mut seed: u64 = 0x5851_f42d_4c95_7f2d;
    (0..rows)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let high = f64::from(u32::try_from(seed >> 43).unwrap());
            let low = f64::from(u32::try_from((seed >> 11) & 0xffff_ffff).unwrap());
            64.0 + (high * 2f64.powi(32) + low) / 2f64.powi(47)
        })
        .collect()
}

#[tokio::test]
async fn a_frame_wider_than_the_old_cliff_answers_the_exact_sum_in_every_row() {
    let rows = 95_000;
    let width = 90_000;
    let values = uniform(rows);
    let session = ReparkSession::new().unwrap();
    let context = session.context().clone();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("p", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(
                (0..i32::try_from(rows).unwrap()).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Float64Array::from(values.clone())) as ArrayRef,
        ],
    )
    .unwrap();
    context.register_batch("cliff", batch).unwrap();
    let found = answers(
        &context,
        &format!(
            "SELECT sum(p) OVER (ORDER BY id ROWS BETWEEN {} PRECEDING AND CURRENT ROW) AS r \
             FROM cliff ORDER BY id",
            width - 1
        ),
    )
    .await;
    let unit = 2f64.powi(46);
    let mut prefix = vec![0i128];
    for value in &values {
        let scaled = value * unit;
        assert!(scaled.fract() == 0.0);
        prefix.push(prefix[prefix.len() - 1] + format!("{scaled:.0}").parse::<i128>().unwrap());
    }
    for (row, sum) in found.iter().enumerate() {
        let start = (row + 1).saturating_sub(width);
        let expected = if row < 60 {
            values[start..=row]
                .iter()
                .fold(0.0, |total, value| total + value)
        } else {
            (prefix[row + 1] - prefix[start])
                .to_string()
                .parse::<f64>()
                .unwrap()
                / unit
        };
        assert_eq!(
            sum.map(f64::to_bits),
            Some(expected.to_bits()),
            "row {row}: {sum:?} where the exact sum is {expected}"
        );
    }
}

#[tokio::test]
async fn a_frame_that_only_grows_keeps_its_aggregate_and_its_answers_to_the_bit() {
    let context = walk_context(8192).await;
    let frame = "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
    assert_eq!(
        planned(&context, "sum(p)", frame).await,
        vec!["aggregate:sum:Sum".to_string()]
    );
    let found = answers(
        &context,
        &format!(
            "SELECT sum(p) OVER (PARTITION BY g ORDER BY id {frame}) AS r FROM walk ORDER BY id"
        ),
    )
    .await;
    let prices = walk();
    let mut expected = Vec::new();
    let mut running: Option<f64> = None;
    for (row, price) in prices.iter().enumerate() {
        if row % 1000 == 0 {
            running = None;
        }
        if let Some(price) = price {
            running = Some(running.unwrap_or(0.0) + price);
        }
        expected.push(running);
    }
    assert_eq!(
        found
            .iter()
            .map(|value| value.map(f64::to_bits))
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|value| value.map(f64::to_bits))
            .collect::<Vec<_>>()
    );
}

const NEAR_SPARK_FRAMES: [[(f64, f64); 2]; 5] = [
    [(31.7029, 24.1403), (-0.0, 2.097_586_357_250_498)],
    [(66.1533, -36.02), (70.1869, -27.9769)],
    [(-66.0288, -38.7352), (-64.1266, -53.8042)],
    [(-0.0, 2.097_586_357_250_498), (-26.1288, -1.3388)],
    [(39.9128, 19.6305), (54.975, 17.3949)],
];

const EXACT_STATE_BITS: [(u64, u64); 5] = [
    (0x3ff0_0000_0000_0000, 0x3ff0_0000_0000_0000),
    (0x3ff0_0000_0000_0000, 0x3ff0_0000_0000_0000),
    (0xbff0_0000_0000_0000, 0x3fef_ffff_ffff_ffff),
    (0x3ff0_0000_0000_0000, 0x3ff0_0000_0000_0001),
    (0xbff0_0000_0000_0000, 0x3ff0_0000_0000_0001),
];

const NEAR_SPARK_BITS: [(u64, u64); 5] = [
    (0x3ff0_0000_0000_0001, 0x3ff0_0000_0000_0000),
    (0x3fef_ffff_ffff_fff0, 0x3ff0_0000_0000_0010),
    (0xbff0_0000_0000_0000, 0x3fef_ffff_ffff_ffff),
    (0x3ff0_0000_0000_0000, 0x3ff0_0000_0000_0000),
    (0xbff0_0000_0000_0003, 0x3ff0_0000_0000_0001),
];

fn near_spark_context(carrier: Option<bool>) -> SessionContext {
    let session = ReparkSession::new().unwrap();
    if let Some(enabled) = carrier {
        session
            .context()
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .extensions
            .insert(crate::spark_nullable::PartitionPruningAnsiConfig { enabled });
    }
    let context = session.context().clone();
    let rows = NEAR_SPARK_FRAMES.iter().flatten();
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("o", DataType::Int64, false),
        Field::new("x", DataType::Float64, false),
        Field::new("y", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values((0..5).flat_map(|g| [g, g]))) as ArrayRef,
            Arc::new(Int64Array::from_iter_values((0..5).flat_map(|_| [0, 1]))) as ArrayRef,
            Arc::new(Float64Array::from_iter_values(
                rows.clone().map(|(x, _)| *x),
            )) as ArrayRef,
            Arc::new(Float64Array::from_iter_values(rows.map(|(_, y)| *y))) as ArrayRef,
        ],
    )
    .unwrap();
    context.register_batch("frames", batch).unwrap();
    context
}

async fn second_rows(context: &SessionContext, call: &str) -> Vec<Option<u64>> {
    answers(
        context,
        &format!(
            "SELECT r FROM (SELECT g, o, {call} OVER (PARTITION BY g ORDER BY o \
             ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS r FROM frames) WHERE o = 1 ORDER BY g"
        ),
    )
    .await
    .into_iter()
    .map(|value| value.map(f64::to_bits))
    .collect()
}

#[tokio::test]
async fn a_small_moving_corr_or_regr_r2_keeps_the_exact_state_on_a_session_without_the_ansi_carrier()
 {
    let context = near_spark_context(None);
    assert_eq!(
        second_rows(&context, "corr(x, y)").await,
        EXACT_STATE_BITS.map(|(corr, _)| Some(corr)).to_vec()
    );
    assert_eq!(
        second_rows(&context, "regr_r2(y, x)").await,
        EXACT_STATE_BITS.map(|(_, r2)| Some(r2)).to_vec()
    );
}

#[tokio::test]
async fn a_small_moving_corr_or_regr_r2_takes_spark_s_order_within_sixteen_ulps_on_a_session_with_the_ansi_carrier()
 {
    for enabled in [false, true] {
        let context = near_spark_context(Some(enabled));
        assert_eq!(
            second_rows(&context, "corr(x, y)").await,
            NEAR_SPARK_BITS.map(|(corr, _)| Some(corr)).to_vec(),
            "ansi {enabled}"
        );
        assert_eq!(
            second_rows(&context, "regr_r2(y, x)").await,
            NEAR_SPARK_BITS.map(|(_, r2)| Some(r2)).to_vec(),
            "ansi {enabled}"
        );
    }
}
