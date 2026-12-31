use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Int32Array, Int64Array, RecordBatch,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::function::{
    AccumulatorArgs, PartitionEvaluatorArgs, StateFieldsArgs,
};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Expr, LogicalPlan, Signature, Volatility,
    WindowFunctionDefinition,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;

use crate::ReparkSession;

const FRAME: &str = "ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";
const EMPTY_FRAME_SENTINEL: f64 = -1.0;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ThrowawayNonRetractableSum {
    signature: Signature,
}

impl ThrowawayNonRetractableSum {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Float64], Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for ThrowawayNonRetractableSum {
    #[allow(clippy::unnecessary_literal_bound)]
    fn name(&self) -> &str {
        "winslide_probe_sum"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DataFusionResult<DataType> {
        Ok(DataType::Float64)
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> DataFusionResult<Box<dyn Accumulator>> {
        Ok(Box::new(ThrowawaySumAccumulator::default()))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DataFusionResult<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}[total]", args.name),
            DataType::Float64,
            true,
        ))])
    }

    fn default_value(&self, _data_type: &DataType) -> DataFusionResult<ScalarValue> {
        Ok(ScalarValue::Float64(Some(EMPTY_FRAME_SENTINEL)))
    }
}

#[derive(Debug, Default)]
struct ThrowawaySumAccumulator {
    total: f64,
    seen: bool,
}

impl Accumulator for ThrowawaySumAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DataFusionResult<()> {
        let column = values[0].as_primitive::<Float64Type>();
        for index in 0..column.len() {
            if column.is_valid(index) {
                self.total += column.value(index);
                self.seen = true;
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DataFusionResult<()> {
        self.update_batch(states)
    }

    fn state(&mut self) -> DataFusionResult<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Float64(self.seen.then_some(self.total))])
    }

    fn evaluate(&mut self) -> DataFusionResult<ScalarValue> {
        Ok(ScalarValue::Float64(self.seen.then_some(self.total)))
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }
}

fn probe_context() -> SessionContext {
    let session = ReparkSession::new().unwrap();
    let context = session.context().clone();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("v", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            Arc::new(Float64Array::from(vec![
                Some(1.0),
                Some(2.0),
                None,
                Some(4.0),
            ])) as ArrayRef,
        ],
    )
    .unwrap();
    context.register_batch("winslide_probe", batch).unwrap();
    context
}

fn window_function_kinds(plan: &LogicalPlan) -> Vec<String> {
    let mut kinds = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Window(window) = node {
            for expr in &window.window_expr {
                expr.apply(|inner| {
                    if let Expr::WindowFunction(function) = inner {
                        kinds.push(match &function.fun {
                            WindowFunctionDefinition::AggregateUDF(udaf) => {
                                format!("aggregate:{}", udaf.name())
                            }
                            WindowFunctionDefinition::WindowUDF(udwf) => {
                                format!("rescan:{}", udwf.name())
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
    kinds
}

#[tokio::test]
async fn an_unregistered_non_retractable_aggregate_answers_over_a_sliding_frame() {
    let context = probe_context();
    context.register_udaf(AggregateUDF::new_from_impl(
        ThrowawayNonRetractableSum::new(),
    ));
    let query =
        format!("SELECT winslide_probe_sum(v) OVER ({FRAME}) AS w FROM winslide_probe ORDER BY id");
    let frame = context.sql(&query).await.unwrap();
    let batches = frame.collect().await.unwrap();
    let column = batches[0].column(0).as_primitive::<Float64Type>();
    let answers: Vec<Option<f64>> = (0..column.len())
        .map(|index| column.is_valid(index).then(|| column.value(index)))
        .collect();
    assert_eq!(
        answers,
        vec![Some(1.0), Some(3.0), Some(2.0), Some(4.0)],
        "a freshly registered aggregate with no retract_batch must fall back to the frame re-scan"
    );
}

#[tokio::test]
async fn a_non_retractable_aggregate_is_planned_as_a_frame_rescan() {
    let context = probe_context();
    context.register_udaf(AggregateUDF::new_from_impl(
        ThrowawayNonRetractableSum::new(),
    ));
    let query = format!("SELECT winslide_probe_sum(v) OVER ({FRAME}) AS w FROM winslide_probe");
    let plan = context
        .sql(&query)
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    assert_eq!(
        window_function_kinds(&plan),
        vec!["rescan:winslide_probe_sum".to_string()]
    );
}

#[tokio::test]
async fn a_retractable_aggregate_keeps_datafusions_sliding_accumulator() {
    let context = probe_context();
    let query = format!("SELECT sum(id) OVER ({FRAME}) AS w FROM winslide_probe");
    let plan = context
        .sql(&query)
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    assert_eq!(
        window_function_kinds(&plan),
        vec!["aggregate:sum".to_string()],
        "sum retracts; the fallback must leave DataFusion's sliding accumulator in place"
    );
}

#[tokio::test]
async fn an_ever_expanding_frame_is_never_rewritten() {
    let context = probe_context();
    context.register_udaf(AggregateUDF::new_from_impl(
        ThrowawayNonRetractableSum::new(),
    ));
    let query = "SELECT winslide_probe_sum(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED \
         PRECEDING AND CURRENT ROW) AS w FROM winslide_probe";
    let plan = context
        .sql(query)
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    assert_eq!(
        window_function_kinds(&plan),
        vec!["aggregate:winslide_probe_sum".to_string()],
        "an ever-expanding frame never asks for retraction, so it keeps the plain accumulator"
    );
}

#[tokio::test]
async fn an_empty_frame_answers_a_fresh_accumulator_not_the_aggregate_default() {
    let context = probe_context();
    context.register_udaf(AggregateUDF::new_from_impl(
        ThrowawayNonRetractableSum::new(),
    ));
    let query = "SELECT winslide_probe_sum(v) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 \
         PRECEDING) AS w FROM winslide_probe ORDER BY id";
    let frame = context.sql(query).await.unwrap();
    let batches = frame.collect().await.unwrap();
    let column = batches[0].column(0).as_primitive::<Float64Type>();
    assert!(
        !column.is_valid(0),
        "an empty frame evaluates a fresh accumulator, never the aggregate default value"
    );
    assert!(column.is_valid(3));
    assert!((column.value(3) - 3.0).abs() < f64::EPSILON);
}

#[tokio::test]
async fn a_filtered_non_retractable_aggregate_answers_the_masked_frame() {
    let context = probe_context();
    context.register_udaf(AggregateUDF::new_from_impl(
        ThrowawayNonRetractableSum::new(),
    ));
    let query = format!(
        "SELECT winslide_probe_sum(v) FILTER (WHERE v > 1.5) OVER ({FRAME}) AS w \
         FROM winslide_probe ORDER BY id"
    );
    let frame = context.sql(&query).await.unwrap();
    let batches = frame.collect().await.unwrap();
    let column = batches[0].column(0).as_primitive::<Float64Type>();
    let answers: Vec<Option<f64>> = (0..column.len())
        .map(|index| column.is_valid(index).then(|| column.value(index)))
        .collect();
    assert_eq!(
        answers,
        vec![None, Some(2.0), Some(2.0), Some(4.0)],
        "FILTER (WHERE ...) rides through the frame re-scan as a per-frame mask"
    );
}

const GAP_KEYS: [i32; 7] = [1, 2, 10, 11, 12, 30, 31];

async fn gap_context(batch_size: usize) -> SessionContext {
    let session = ReparkSession::new().unwrap();
    let context = session.context().clone();
    context
        .sql(&format!(
            "SET datafusion.execution.batch_size = {batch_size}"
        ))
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int32, false),
        Field::new("v", DataType::Int64, false),
        Field::new("x", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1; GAP_KEYS.len()])) as ArrayRef,
            Arc::new(Int64Array::from(
                GAP_KEYS
                    .iter()
                    .map(|key| i64::from(*key))
                    .collect::<Vec<i64>>(),
            )) as ArrayRef,
            Arc::new(Float64Array::from(
                GAP_KEYS
                    .iter()
                    .map(|key| f64::from(*key))
                    .collect::<Vec<f64>>(),
            )) as ArrayRef,
        ],
    )
    .unwrap();
    context.register_batch("gap_probe", batch).unwrap();
    context
}

fn gap_query(aggregate: &str, order: &str, frame: &str) -> String {
    format!(
        "SELECT {aggregate} OVER (PARTITION BY g ORDER BY v {order} RANGE BETWEEN {frame}) AS r \
         FROM gap_probe ORDER BY v"
    )
}

async fn gap_answers(context: &SessionContext, query: &str) -> Vec<Option<f64>> {
    let batches = context.sql(query).await.unwrap().collect().await.unwrap();
    let mut answers = Vec::new();
    for batch in batches {
        let column = cast(batch.column(0), &DataType::Float64).unwrap();
        answers.extend(column.as_primitive::<Float64Type>().iter());
    }
    answers
}

async fn assert_spark_answers(order: &str, frame: &str, cells: &[(&str, [Option<f64>; 7])]) {
    for batch_size in [8192, 2] {
        let context = gap_context(batch_size).await;
        for (aggregate, spark) in cells {
            let query = gap_query(aggregate, order, frame);
            assert_eq!(
                gap_answers(&context, &query).await,
                spark.to_vec(),
                "{query} with batches of {batch_size} rows"
            );
        }
    }
}

#[tokio::test]
async fn a_range_frame_wholly_before_the_current_row_answers_as_spark_after_an_empty_frame() {
    assert_spark_answers(
        "",
        "2 PRECEDING AND 1 PRECEDING",
        &[
            (
                "sum(x)",
                [
                    None,
                    Some(1.0),
                    None,
                    Some(10.0),
                    Some(21.0),
                    None,
                    Some(30.0),
                ],
            ),
            (
                "count(x)",
                [
                    Some(0.0),
                    Some(1.0),
                    Some(0.0),
                    Some(1.0),
                    Some(2.0),
                    Some(0.0),
                    Some(1.0),
                ],
            ),
            (
                "avg(x)",
                [
                    None,
                    Some(1.0),
                    None,
                    Some(10.0),
                    Some(10.5),
                    None,
                    Some(30.0),
                ],
            ),
            (
                "min(x)",
                [
                    None,
                    Some(1.0),
                    None,
                    Some(10.0),
                    Some(10.0),
                    None,
                    Some(30.0),
                ],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_range_frame_wholly_after_the_current_row_answers_as_spark_after_an_empty_frame() {
    assert_spark_answers(
        "",
        "1 FOLLOWING AND 2 FOLLOWING",
        &[
            (
                "sum(x)",
                [
                    Some(2.0),
                    None,
                    Some(23.0),
                    Some(12.0),
                    None,
                    Some(31.0),
                    None,
                ],
            ),
            (
                "count(x)",
                [
                    Some(1.0),
                    Some(0.0),
                    Some(2.0),
                    Some(1.0),
                    Some(0.0),
                    Some(1.0),
                    Some(0.0),
                ],
            ),
            (
                "avg(x)",
                [
                    Some(2.0),
                    None,
                    Some(11.5),
                    Some(12.0),
                    None,
                    Some(31.0),
                    None,
                ],
            ),
            (
                "min(x)",
                [
                    Some(2.0),
                    None,
                    Some(11.0),
                    Some(12.0),
                    None,
                    Some(31.0),
                    None,
                ],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_descending_range_frame_answers_as_spark_after_an_empty_frame() {
    assert_spark_answers(
        "DESC",
        "2 PRECEDING AND 1 PRECEDING",
        &[
            (
                "sum(x)",
                [
                    Some(2.0),
                    None,
                    Some(23.0),
                    Some(12.0),
                    None,
                    Some(31.0),
                    None,
                ],
            ),
            (
                "max(x)",
                [
                    Some(2.0),
                    None,
                    Some(12.0),
                    Some(12.0),
                    None,
                    Some(31.0),
                    None,
                ],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_retractable_aggregate_over_a_frame_that_can_refill_is_planned_as_a_bounded_rescan() {
    let context = gap_context(8192).await;
    for (order, frame, kind) in [
        ("", "2 PRECEDING AND 1 PRECEDING", "rescan:sum"),
        ("", "1 FOLLOWING AND 2 FOLLOWING", "rescan:sum"),
        ("DESC", "2 PRECEDING AND 1 PRECEDING", "rescan:sum"),
        ("", "2 PRECEDING AND CURRENT ROW", "aggregate:sum"),
        ("", "UNBOUNDED PRECEDING AND 1 PRECEDING", "aggregate:sum"),
    ] {
        let frame_of = context
            .sql(&gap_query("sum(v)", order, frame))
            .await
            .unwrap();
        let plan = frame_of.clone().into_optimized_plan().unwrap();
        assert_eq!(
            window_function_kinds(&plan),
            vec![kind.to_string()],
            "{frame}"
        );
        let physical = frame_of.create_physical_plan().await.unwrap();
        let shown = displayable(physical.as_ref()).indent(true).to_string();
        assert!(shown.contains("BoundedWindowAggExec"), "{frame}: {shown}");
    }
}

#[tokio::test]
async fn a_frame_that_holds_no_row_answers_what_the_aggregate_answers_over_no_rows() {
    assert_spark_answers(
        "",
        "2 PRECEDING AND 1 PRECEDING",
        &[(
            "regr_count(x, x)",
            [
                Some(0.0),
                Some(1.0),
                Some(0.0),
                Some(1.0),
                Some(2.0),
                Some(0.0),
                Some(1.0),
            ],
        )],
    )
    .await;
    let context = gap_context(8192).await;
    let query = gap_query(
        "sum(DISTINCT CAST(x AS BIGINT))",
        "",
        "2 PRECEDING AND 1 PRECEDING",
    );
    let refused = context
        .sql(&query)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(
        matches!(refused.find_root(), DataFusionError::NotImplemented(message)
        if message.starts_with(
            "sum(DISTINCT ...) OVER (... RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)"
        )),
        "{query}: {refused}"
    );
}

async fn values_numbers(aggregate: &str, rows: &str) -> Vec<Option<f64>> {
    let session = ReparkSession::new().unwrap();
    let query = format!(
        "SELECT {aggregate} OVER (ORDER BY v RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) AS r \
         FROM (VALUES {rows}) AS t(v, x) ORDER BY v"
    );
    let batches = session
        .context()
        .sql(&query)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut answers = Vec::new();
    for batch in batches {
        let column = cast(batch.column(0), &DataType::Float64).unwrap();
        answers.extend(column.as_primitive::<Float64Type>().iter());
    }
    answers
}

async fn values_answers(aggregate: &str, rows: &str) -> Vec<String> {
    values_numbers(aggregate, rows)
        .await
        .into_iter()
        .map(|value| format!("{value:?}"))
        .collect()
}

fn close_to_spark(found: &[Option<f64>], spark: &[Option<f64>]) -> bool {
    found.len() == spark.len()
        && found.iter().zip(spark).all(|pair| match pair {
            (Some(found), Some(spark)) => {
                (found - spark).abs() <= 1e-9 * found.abs().max(spark.abs())
            }
            (None, None) => true,
            _ => false,
        })
}

#[tokio::test]
async fn a_sum_or_average_whose_state_is_not_exact_starts_afresh_once_no_value_is_left() {
    let residue = "(1, CAST('1048576' AS DOUBLE)), (2, CAST('0.3' AS DOUBLE)), \
                   (3, CAST(NULL AS DOUBLE)), (4, CAST(NULL AS DOUBLE)), \
                   (5, CAST('0.001' AS DOUBLE)), (6, CAST('0.002' AS DOUBLE)), \
                   (7, CAST(NULL AS DOUBLE)), (8, CAST(NULL AS DOUBLE))";
    let sums = [
        None,
        Some(1_048_576.0),
        Some(1_048_576.3),
        Some(0.3),
        None,
        Some(0.001),
        Some(0.003),
        Some(0.002),
    ];
    let averages = [
        None,
        Some(1_048_576.0),
        Some(524_288.15),
        Some(0.3),
        None,
        Some(0.001),
        Some(0.0015),
        Some(0.002),
    ];
    for (aggregate, spark) in [
        ("sum(x)", sums),
        ("sum(x) FILTER (WHERE x IS NOT NULL)", sums),
        ("avg(x)", averages),
        ("avg(x) FILTER (WHERE x IS NOT NULL)", averages),
        ("mean(x)", averages),
    ] {
        let found = values_numbers(aggregate, residue).await;
        assert!(close_to_spark(&found, &spark), "{aggregate}: {found:?}");
    }
}

#[tokio::test]
async fn a_value_that_is_not_finite_leaves_nothing_behind_once_it_left_the_frame() {
    let infinity = "(1, CAST('1' AS DOUBLE)), (2, CAST('Infinity' AS DOUBLE)), \
                    (3, CAST('2' AS DOUBLE)), (4, CAST('3' AS DOUBLE)), (5, CAST('4' AS DOUBLE))";
    let large = "(1, CAST('1E308' AS DOUBLE)), (2, CAST('1E308' AS DOUBLE)), \
                 (3, CAST('1' AS DOUBLE)), (4, CAST('5' AS DOUBLE))";
    for (aggregate, rows, spark) in [
        (
            "sum(x)",
            infinity,
            &["None", "Some(1.0)", "Some(inf)", "Some(inf)", "Some(5.0)"][..],
        ),
        (
            "avg(x)",
            infinity,
            &["None", "Some(1.0)", "Some(inf)", "Some(inf)", "Some(2.5)"][..],
        ),
        (
            "var_pop(x)",
            infinity,
            &["None", "Some(0.0)", "Some(NaN)", "Some(NaN)", "Some(0.25)"][..],
        ),
        (
            "sum(x)",
            large,
            &["None", "Some(1e308)", "Some(inf)", "Some(1e308)"][..],
        ),
    ] {
        assert_eq!(
            values_answers(aggregate, rows).await,
            spark,
            "{aggregate} over {rows}"
        );
    }
}

#[tokio::test]
async fn a_filtered_max_answers_null_once_no_row_that_passes_its_filter_is_left_in_the_frame() {
    let rows = "(1, CAST('5' AS DOUBLE)), (2, CAST('7' AS DOUBLE)), (3, CAST('8' AS DOUBLE)), \
                (4, CAST('2' AS DOUBLE)), (5, CAST('9' AS DOUBLE))";
    let spark = ["None", "Some(5.0)", "Some(5.0)", "None", "Some(2.0)"];
    for aggregate in [
        "max(x) FILTER (WHERE x < 6)",
        "max(CASE WHEN x < 6 THEN x END)",
    ] {
        assert_eq!(
            values_answers(aggregate, rows).await,
            spark,
            "{aggregate} over {rows}"
        );
    }
}

fn reversal_context() -> SessionContext {
    let session = ReparkSession::new().unwrap();
    let context = session.context().clone();
    let keys = [
        Some(1),
        Some(2),
        Some(2),
        Some(5),
        Some(6),
        Some(6),
        Some(7),
        Some(20),
        Some(21),
        None,
        None,
        Some(3),
    ];
    let values = [
        Some(1.0),
        Some(2.0),
        Some(4.0),
        Some(8.0),
        None,
        Some(16.0),
        Some(32.0),
        Some(64.0),
        Some(128.0),
        Some(256.0),
        Some(512.0),
        Some(1024.0),
    ];
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("x", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(keys.to_vec())) as ArrayRef,
            Arc::new(Float64Array::from(values.to_vec())) as ArrayRef,
        ],
    )
    .unwrap();
    context.register_batch("reversal_probe", batch).unwrap();
    context
}

async fn sorted_rows(context: &SessionContext, query: &str) -> Vec<String> {
    let batches = context.sql(query).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|column| cast(column, &DataType::Float64).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = columns
                .iter()
                .map(|column| {
                    let column = column.as_primitive::<Float64Type>();
                    format!("{:?}", column.is_valid(row).then(|| column.value(row)))
                })
                .collect();
            rows.push(cells.join("|"));
        }
    }
    rows.sort();
    rows
}

#[tokio::test]
async fn a_window_over_an_input_sorted_the_other_way_is_reversed_and_answers_as_the_forward_one() {
    let context = reversal_context();
    let window = "ORDER BY k ASC NULLS FIRST RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING";
    let calls = format!(
        "sum(x) OVER ({window}) AS s, min(x) OVER ({window}) AS m, count(x) OVER ({window}) AS c"
    );
    let forward = format!("SELECT k, x, {calls} FROM reversal_probe");
    let reversed = format!(
        "SELECT k, x, {calls} FROM (SELECT k, x FROM reversal_probe \
         ORDER BY k DESC NULLS LAST LIMIT 1000) AS sd"
    );
    assert_eq!(
        sorted_rows(&context, &reversed).await,
        sorted_rows(&context, &forward).await
    );
    let physical = context
        .sql(&reversed)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let shown = displayable(physical.as_ref()).indent(true).to_string();
    assert_eq!(shown.matches("SortExec").count(), 1, "{shown}");
    assert!(
        shown.contains("frame: RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING"),
        "{shown}"
    );
}

fn door_context(ansi: Option<bool>) -> SessionContext {
    let context = probe_context();
    if let Some(enabled) = ansi {
        context
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .extensions
            .insert(crate::spark_nullable::PartitionPruningAnsiConfig { enabled });
    }
    context
}

fn frame_evaluators(plan: &LogicalPlan) -> Vec<String> {
    let fields: Vec<FieldRef> = vec![Arc::new(Field::new("v", DataType::Float64, true))];
    let exprs: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("v", 0))];
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Window(window) = node {
            for expr in &window.window_expr {
                expr.apply(|inner| {
                    if let Expr::WindowFunction(function) = inner
                        && let WindowFunctionDefinition::WindowUDF(udwf) = &function.fun
                    {
                        let args = PartitionEvaluatorArgs::new(&exprs, &fields, false, false);
                        let evaluator = udwf.partition_evaluator_factory(args).unwrap();
                        let shown = format!("{evaluator:?}");
                        found.push(shown.split([' ', '{']).next().unwrap().to_string());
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

#[tokio::test]
async fn a_list_over_rows_between_two_offsets_is_built_afresh_for_each_frame_on_the_spark_door() {
    for frame in [
        "ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
        "ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
        "ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING",
        "ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING",
    ] {
        let query =
            format!("SELECT id, array_agg(v) OVER ({frame}) AS w FROM winslide_probe ORDER BY id");
        let native = door_context(None).sql(&query).await.unwrap();
        let native_plan = native.clone().into_optimized_plan().unwrap();
        assert_eq!(
            window_function_kinds(&native_plan),
            vec!["aggregate:array_agg".to_string()],
            "{frame}"
        );
        let expected = pretty_format_batches(&native.collect().await.unwrap())
            .unwrap()
            .to_string();
        for ansi in [false, true] {
            let spark = door_context(Some(ansi)).sql(&query).await.unwrap();
            let plan = spark.clone().into_optimized_plan().unwrap();
            assert_eq!(
                window_function_kinds(&plan),
                vec!["rescan:array_agg".to_string()],
                "{frame}"
            );
            assert_eq!(
                frame_evaluators(&plan),
                vec!["FrameReScanEvaluator".to_string()],
                "{frame}"
            );
            let found = pretty_format_batches(&spark.collect().await.unwrap())
                .unwrap()
                .to_string();
            assert_eq!(found, expected, "{frame}, ANSI {ansi}");
        }
    }
    for frame in [
        "ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
        "ORDER BY id ROWS BETWEEN 2 PRECEDING AND UNBOUNDED FOLLOWING",
        "ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
    ] {
        let query = format!("SELECT array_agg(v) OVER ({frame}) AS w FROM winslide_probe");
        let plan = door_context(Some(false))
            .sql(&query)
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        assert_eq!(
            window_function_kinds(&plan),
            vec!["aggregate:array_agg".to_string()],
            "{frame}"
        );
    }
}
