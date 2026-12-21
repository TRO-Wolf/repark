use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, ScalarUDF, Volatility, create_udf,
};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::{DataFrame, SessionContext, cast, col, lit};
use tokio::runtime::Runtime;

use super::super::super::record::Compared;
use super::super::{ORDER_SENSITIVE, QUERY, SENSITIVE, compare, first_line, order_sensitive};
use super::{
    A_PANIC, Against, CAP, Cell, DIFFER, EQUAL, Kept, LIMIT, NOT_COMPARED, batch, condition_of,
    doubles, frame, ints, judge_rows, judged, keep_plan, measured, ordered, same_types, walk,
    writes,
};

#[derive(Debug)]
struct Stalled(SchemaRef);

impl PartitionStream for Stalled {
    fn schema(&self) -> &SchemaRef {
        &self.0
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.0),
            futures::stream::pending::<Result<RecordBatch>>(),
        ))
    }
}

fn refusing() -> ScalarUDF {
    create_udf(
        "refuse",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|_: &[ColumnarValue]| -> Result<ColumnarValue> {
            Err(DataFusionError::Execution(
                "[BOOM_ERROR] the old route failed".to_string(),
            ))
        }),
    )
}

fn exploding() -> ScalarUDF {
    create_udf(
        "explode",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|_: &[ColumnarValue]| panic!("the old route panicked")),
    )
}

fn through(udf: &ScalarUDF) -> DataFrame {
    frame(ints(vec![1]))
        .select(vec![udf.call(vec![col("a")]).alias("a")])
        .expect("a select")
}

fn run(old: &DataFrame, text: &str, new: Vec<i64>) -> Compared {
    compare(
        &Runtime::new().expect("a runtime"),
        old.logical_plan(),
        Kept::Rows(batch(ints(new))),
        &Against { old, text },
    )
}

fn random() -> Expr {
    datafusion::functions::math::random().call(vec![])
}

fn built(builder: Result<LogicalPlanBuilder>) -> LogicalPlan {
    builder.and_then(LogicalPlanBuilder::build).expect("a plan")
}

async fn kept(parts: Vec<Vec<i64>>) -> Option<Vec<usize>> {
    let frame = SessionContext::new()
        .read_batches(parts.into_iter().map(|part| batch(ints(part)).remove(0)))
        .expect("a frame");
    let plan = frame.clone().create_physical_plan().await.expect("a plan");
    match keep_plan(plan, Arc::new(frame.task_ctx()))
        .await
        .expect("kept")
    {
        Kept::Rows(kept) => Some(kept.iter().map(RecordBatch::num_rows).collect()),
        Kept::Dropped => None,
    }
}

fn counted(rows: usize) -> Vec<i64> {
    (0..i64::try_from(rows).expect("rows")).collect()
}

#[test]
fn the_record_words_are_the_ones_the_rows_gate_reads() {
    assert_eq!(
        [QUERY, EQUAL, DIFFER, NOT_COMPARED, A_PANIC, SENSITIVE],
        [
            "Query",
            "rows equal",
            "rows differ",
            "rows not compared",
            "a panic in the comparison",
            "order-sensitive",
        ]
    );
}

#[test]
fn a_text_that_names_an_order_sensitive_function_in_any_case_is_order_sensitive() {
    let words = [
        "first(",
        "last(",
        "first_value(",
        "last_value(",
        "any_value(",
        "collect_list(",
        "collect_set(",
        "array_agg(",
        "max_by(",
        "min_by(",
        "string_agg(",
        "listagg(",
        "row_number(",
        "nth_value(",
        "lag(",
        "lead(",
    ];
    assert_eq!(ORDER_SENSITIVE, words);
    for word in words {
        assert!(
            order_sensitive(&format!("SELECT {word}a) FROM t")),
            "{word}"
        );
        let shouted = word.to_ascii_uppercase();
        assert!(
            order_sensitive(&format!("SELECT {shouted}a) FROM t")),
            "{shouted}"
        );
    }
    assert!(!order_sensitive("SELECT max(a), sum(a) FROM t"));
}

#[test]
fn a_condition_is_a_bracketed_run_of_capitals_underscores_and_dots() {
    for (said, condition) in [
        ("Execution error: [DIVIDE_BY_ZERO] x", " [DIVIDE_BY_ZERO]"),
        (
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] x",
            " [DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]",
        ),
        ("x [ONE] then [TWO]", " [ONE]"),
        ("[] x", ""),
        ("[OPEN without a close", ""),
        ("[aBC]", ""),
        ("[AbC]", ""),
        ("[ABc]", ""),
        ("[A1]", ""),
    ] {
        assert_eq!(condition_of(said), condition, "{said}");
    }
}

#[test]
fn the_types_flag_reads_every_column_and_the_column_count() {
    let three = RecordBatch::try_from_iter([
        ("a", ints(vec![1])),
        ("b", ints(vec![2])),
        ("c", ints(vec![3])),
    ])
    .expect("a batch");
    let old = SessionContext::new().read_batch(three).expect("a frame");
    let names = ["a", "b", "c"];
    let narrowed = |at: usize| {
        let columns = names.iter().enumerate().map(|(seen, name)| {
            if seen == at {
                cast(col(*name), DataType::Int32).alias(*name)
            } else {
                col(*name)
            }
        });
        built(LogicalPlanBuilder::from(old.logical_plan().clone()).project(columns))
    };
    assert!(same_types(&old, old.logical_plan()));
    for at in 0..names.len() {
        assert!(!same_types(&old, &narrowed(at)), "{at}");
    }
    let fewer =
        built(LogicalPlanBuilder::from(old.logical_plan().clone()).project([col("a"), col("b")]));
    assert!(!same_types(&old, &fewer));
}

#[test]
fn the_first_line_of_the_root_error_is_kept() {
    let root = DataFusionError::Execution("[BOOM_ERROR] first\nsecond".to_string());
    assert_eq!(first_line(&root), "Execution error: [BOOM_ERROR] first");
    let wrapped = DataFusionError::Execution("one line".to_string()).context("while reading");
    assert_eq!(first_line(&wrapped), "Execution error: one line");
}

#[tokio::test]
async fn every_batch_of_a_run_is_kept_in_order() {
    assert_eq!(
        kept(vec![vec![1, 2], vec![3], vec![4, 5, 6]]).await,
        Some(vec![2, 1, 3])
    );
}

#[tokio::test]
async fn the_cap_counts_the_rows_of_every_batch() {
    let half = CAP / 2;
    let total = kept(vec![counted(half), counted(half)])
        .await
        .map(|sizes| sizes.iter().sum::<usize>());
    assert_eq!(total, Some(CAP));
    assert_eq!(kept(vec![counted(half), counted(half + 1)]).await, None);
}

#[test]
fn compare_names_an_unsure_statement_without_running_the_old_route() {
    let old = through(&exploding());
    let found = run(&old, "SELECT rand()", vec![1]);
    assert_eq!(
        (found.outcome, found.reason.as_str(), found.types),
        (NOT_COMPARED, "text rand", Some(true))
    );
    assert!(found.spent > Duration::ZERO);
}

#[test]
fn compare_runs_the_old_route_again_and_reads_the_types_and_the_time() {
    let old = frame(ints(vec![1, 2]));
    let found = run(&old, "SELECT a FROM t", vec![2, 1]);
    assert_eq!(
        (
            found.outcome,
            found.reason.as_str(),
            found.types,
            found.old_rows,
            found.new_rows
        ),
        (EQUAL, "-", Some(true), Some(2), Some(2))
    );
    assert!(found.spent > Duration::ZERO);
    let narrowed = built(
        LogicalPlanBuilder::from(old.logical_plan().clone()).project([cast(
            col("a"),
            DataType::Int32,
        )
        .alias("a")]),
    );
    let found = compare(
        &Runtime::new().expect("a runtime"),
        &narrowed,
        Kept::Rows(batch(Arc::new(Int32Array::from(vec![1, 2])))),
        &Against {
            old: &old,
            text: "SELECT a FROM t",
        },
    );
    assert_eq!((found.outcome, found.types), (EQUAL, Some(false)));
}

#[test]
fn compare_records_an_old_route_that_fails_or_panics() {
    let found = run(&through(&refusing()), "SELECT refuse(a) FROM t", vec![1]);
    assert_eq!(
        (found.outcome, found.reason.as_str(), found.new_rows),
        (DIFFER, "old route errors [BOOM_ERROR]", Some(1))
    );
    let found = run(&through(&exploding()), "SELECT explode(a) FROM t", vec![1]);
    assert_eq!(
        (found.outcome, found.reason.as_str()),
        (NOT_COMPARED, "old route panic")
    );
}

#[test]
fn compare_records_an_old_route_that_runs_past_the_limit() {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    let streams: Vec<Arc<dyn PartitionStream>> = vec![Arc::new(Stalled(Arc::clone(&schema)))];
    let table = StreamingTable::try_new(schema, streams).expect("a table");
    let old = SessionContext::new()
        .read_table(Arc::new(table))
        .expect("a frame");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("a paused clock");
    let _entered = runtime.enter();
    let start = tokio::time::Instant::now();
    let found = compare(
        &runtime,
        old.logical_plan(),
        Kept::Rows(batch(ints(vec![1]))),
        &Against {
            old: &old,
            text: "SELECT a FROM t",
        },
    );
    assert_eq!(
        (found.outcome, found.reason.as_str()),
        (NOT_COMPARED, "old route timeout")
    );
    assert!(start.elapsed() >= LIMIT);
    assert!(start.elapsed() < LIMIT + Duration::from_secs(1));
}

#[test]
fn measured_reads_the_column_count_of_both_plans() {
    let old = frame(ints(vec![1]));
    let wider = built(
        LogicalPlanBuilder::from(old.logical_plan().clone())
            .project([col("a"), col("a").alias("b")]),
    );
    let two =
        RecordBatch::try_from_iter([("a", ints(vec![1])), ("b", ints(vec![1]))]).expect("a batch");
    let against = Against {
        old: &old,
        text: "SELECT a, a AS b FROM t",
    };
    let found = measured(
        Kept::Rows(vec![two]),
        Ok(Kept::Rows(batch(ints(vec![1])))),
        &against,
        &wider,
    );
    assert_eq!(
        (found.outcome, found.reason.as_str()),
        (DIFFER, "column count")
    );
}

#[test]
fn a_row_count_difference_carries_both_counts() {
    let rows = |count: usize| vec![vec![Cell::Int(1)]; count];
    let found = judge_rows(rows(3), rows(1), (1, 1), false);
    assert_eq!(
        (found.reason.as_str(), found.old_rows, found.new_rows),
        ("row count new fewer", Some(3), Some(1))
    );
}

#[test]
fn an_ordered_plan_names_the_first_difference_in_the_old_order() {
    let (old, new) = (vec![-0.0, 3.0], vec![3.0, 0.0]);
    assert_eq!(
        judged(doubles(old.clone()), doubles(new.clone()), true),
        format!("{DIFFER} value float beyond tolerance")
    );
    assert_eq!(
        judged(doubles(old), doubles(new), false),
        format!("{DIFFER} value float zero sign")
    );
}

#[test]
fn a_sort_at_the_root_counts() {
    let values = LogicalPlanBuilder::values(vec![vec![lit(2)], vec![lit(1)]]);
    let sorted = built(values.and_then(|plan| plan.sort(vec![col("column1").sort(true, false)])));
    assert!(ordered(&sorted));
}

#[test]
fn the_walk_reads_every_node_every_expression_and_every_part_of_one() {
    let volatile = Some("function volatile another");
    let alone = built(LogicalPlanBuilder::values(vec![vec![random()]]));
    let below = built(
        LogicalPlanBuilder::values(vec![vec![random()]])
            .and_then(|plan| plan.project([col("column1").alias("r")])),
    );
    let second = built(
        LogicalPlanBuilder::values(vec![vec![lit(1.0)]])
            .and_then(|plan| plan.project([col("column1"), random().alias("r")])),
    );
    let inside = built(
        LogicalPlanBuilder::values(vec![vec![lit(1.0)]])
            .and_then(|plan| plan.project([(lit(1.0) + random()).alias("r")])),
    );
    for plan in [&alone, &below, &second, &inside] {
        assert_eq!(walk(plan).as_deref(), volatile, "{plan}");
    }
    let first_found = built(
        LogicalPlanBuilder::values(vec![vec![lit(2)], vec![lit(1)]])
            .and_then(|plan| plan.limit(0, Some(1)))
            .and_then(|plan| plan.project([random().alias("r")])),
    );
    assert_eq!(walk(&first_found).as_deref(), volatile);
}

#[tokio::test]
async fn a_write_below_the_root_is_found() {
    let ctx = SessionContext::new();
    ctx.register_batch("t", batch(ints(vec![1])).remove(0))
        .expect("a table");
    let plan = ctx
        .state()
        .create_logical_plan("EXPLAIN INSERT INTO t VALUES (2)")
        .await
        .expect("a plan");
    assert!(matches!(plan, LogicalPlan::Explain(_)));
    assert!(writes(&plan));
    let texts: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
    assert!(!writes(
        SessionContext::new()
            .read_batch(RecordBatch::try_from_iter([("s", texts)]).expect("a batch"))
            .expect("a frame")
            .logical_plan()
    ));
}

#[tokio::test]
async fn neither_side_can_execute_a_write_in_the_comparison() {
    let ctx = SessionContext::new();
    ctx.register_batch("t", batch(ints(vec![1])).remove(0))
        .expect("table");
    let read = ctx.sql("SELECT a FROM t").await.expect("read");
    for text in [
        "INSERT INTO t VALUES (2)",
        "EXPLAIN INSERT INTO t VALUES (3)",
        "CREATE VIEW v AS SELECT 1",
    ] {
        let write = ctx.state().create_logical_plan(text).await.expect("write");
        let write = DataFrame::new(ctx.state(), write);
        for (old, new) in [(&read, &write), (&write, &read)] {
            let against = Against { old, text };
            let said = super::physical::compared(new.logical_plan(), &ctx.state(), &against);
            assert!(
                said.starts_with("C\trows not compared\tnot a read-only plan\t"),
                "{said}"
            );
        }
    }
    assert_eq!(
        ctx.table("t")
            .await
            .expect("t")
            .count()
            .await
            .expect("rows"),
        1
    );
    assert!(!ctx.table_exist("v").expect("catalog"));
}

#[test]
fn changing_statements_do_not_run_the_new_side_either() {
    let old = frame(ints(vec![1]));
    let volatile = create_udf(
        "effect",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(|_: &[ColumnarValue]| panic!("must never be called")),
    );
    for (new, text, reason) in [
        (
            through(&volatile),
            "SELECT effect(a) FROM t",
            "function volatile another",
        ),
        (through(&exploding()), "SELECT rand()", "text rand"),
    ] {
        let against = Against { old: &old, text };
        let said =
            super::physical::compared(new.logical_plan(), &SessionContext::new().state(), &against);
        assert!(
            said.starts_with(&format!("C\trows not compared\t{reason}\t")),
            "{said}"
        );
    }
}

#[tokio::test]
async fn exceeding_the_cap_releases_the_stream_before_the_next_batch() {
    let first = batch(ints(counted(CAP + 1))).remove(0);
    let schema = first.schema();
    let stream = RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter([
            Ok(first),
            Err(DataFusionError::Execution(
                "unexpected second poll".to_owned(),
            )),
        ]),
    );
    let result = super::super::keep(Box::pin(stream))
        .await
        .expect("no second poll");
    assert!(matches!(result, Kept::Dropped));
}
