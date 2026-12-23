use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BinaryArray, Date32Array, Date64Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int64Array, ListArray, RecordBatch, StringArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt32Array,
};
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion::logical_expr::{ColumnarValue, LogicalPlanBuilder, Volatility, create_udf};
use datafusion::prelude::{DataFrame, SessionContext, cast, col, lit};
use repark_functions::random::spark_rand_udf;
use repark_functions::timestamp_ns_cast::{timestamp_ns_cast_expr, timestamp_ns_cast_udf};

use super::super::bind::SHADOW_THREAD;
use super::super::physical;
use super::cells::{self, Cell};
use super::{
    A_PANIC, Against, CAP, DETERMINISTIC, DIFFER, EQUAL, Fault, Kept, LIMIT, NOT_COMPARED, again,
    changing, changing_text, condition_of, judge_rows, keep_plan, measured, ordered, same_types,
    walk, writes,
};

mod coverage;
mod kinds;
mod maps;
mod nulls;
mod runs;
mod seam;
mod session;
mod signs;
mod sweep;
mod wide;

const KINDS: [&str; 37] = [
    "Query",
    "Insert",
    "MultiInsert",
    "Delete",
    "Update",
    "Merge",
    "CreateTable",
    "CreateView",
    "CreateNamespace",
    "CreateFunction",
    "CreateVariable",
    "Drop",
    "AlterTable",
    "AlterView",
    "AlterNamespace",
    "Describe",
    "Show",
    "Use",
    "SetConfig",
    "Reset",
    "SetVariable",
    "Cache",
    "Uncache",
    "ClearCache",
    "IsCached",
    "ObjectExists",
    "Refresh",
    "Analyze",
    "Truncate",
    "Repair",
    "Call",
    "Explain",
    "ExecuteImmediate",
    "Write",
    "Parameterized",
    "With",
    "-",
];

fn batch(column: ArrayRef) -> Vec<RecordBatch> {
    vec![RecordBatch::try_from_iter(vec![("a", column)]).expect("a batch")]
}

fn judged(old: ArrayRef, new: ArrayRef, in_order: bool) -> String {
    let old = cells::cells(&batch(old)).expect("old cells");
    let new = cells::cells(&batch(new)).expect("new cells");
    let found = judge_rows(old, new, (1, 1), in_order);
    format!("{} {}", found.outcome, found.reason)
}

fn same(old: ArrayRef, new: ArrayRef) {
    assert_eq!(judged(old, new, false), format!("{EQUAL} -"));
}

fn differs(old: ArrayRef, new: ArrayRef, reason: &str) {
    assert_eq!(judged(old, new, false), format!("{DIFFER} {reason}"));
}

fn frame(column: ArrayRef) -> DataFrame {
    SessionContext::new()
        .read_batch(batch(column).remove(0))
        .expect("a frame")
}

fn ints(values: Vec<i64>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn doubles(values: Vec<f64>) -> ArrayRef {
    Arc::new(Float64Array::from(values))
}

fn decimal(value: i128, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(vec![value])
            .with_precision_and_scale(precision, scale)
            .expect("a decimal"),
    )
}

#[test]
fn the_limits_are_two_hundred_fifty_thousand_rows_and_one_hundred_twenty_seconds() {
    assert_eq!(CAP, 250_000);
    assert_eq!(LIMIT.as_secs(), 120);
}

#[test]
fn rows_in_another_order_are_equal_unless_the_old_plan_is_sorted() {
    same(ints(vec![1, 2, 3]), ints(vec![3, 1, 2]));
    assert_eq!(
        judged(ints(vec![1, 2, 3]), ints(vec![3, 1, 2]), true),
        format!("{DIFFER} order only")
    );
    assert_eq!(
        judged(ints(vec![1, 2]), ints(vec![1, 2]), true),
        format!("{EQUAL} -")
    );
    assert_eq!(
        judged(ints(vec![1, 2]), ints(vec![2, 5]), true),
        format!("{DIFFER} value number")
    );
}

#[test]
fn a_sort_counts_only_through_projection_alias_and_limit() {
    let values = || LogicalPlanBuilder::values(vec![vec![lit(2)], vec![lit(1)]]).expect("values");
    let sorted = values()
        .sort(vec![col("column1").sort(true, false)])
        .expect("sort")
        .limit(0, Some(1))
        .expect("limit")
        .alias("t")
        .expect("alias")
        .project(vec![col("column1")])
        .expect("project")
        .build()
        .expect("plan");
    assert!(ordered(&sorted));
    let filtered = values()
        .sort(vec![col("column1").sort(true, false)])
        .expect("sort")
        .filter(col("column1").gt(lit(0)))
        .expect("filter")
        .build()
        .expect("plan");
    assert!(!ordered(&filtered));
    assert!(!ordered(&values().build().expect("plan")));
}

#[test]
fn integers_of_any_width_compare_by_value() {
    same(Arc::new(Int8Array::from(vec![5, -1])), ints(vec![5, -1]));
    same(Arc::new(UInt32Array::from(vec![7])), ints(vec![7]));
    differs(
        Arc::new(Int8Array::from(vec![5])),
        ints(vec![6]),
        "value number",
    );
}

#[test]
fn a_decimal_drops_its_trailing_zeros_and_scale_zero_is_an_integer() {
    same(decimal(150, 5, 2), decimal(15, 4, 1));
    same(decimal(1500, 6, 3), decimal(15, 2, 1));
    same(decimal(42, 38, 0), ints(vec![42]));
    differs(decimal(15, 4, 1), ints(vec![1]), "value number");
    assert_eq!(cells::exact(1500, 3), Cell::Exact(15, 1));
    assert_eq!(cells::exact(100, 2), Cell::Int(1));
}

#[test]
fn a_double_against_a_double_is_within_one_part_in_a_billion() {
    same(doubles(vec![1.0]), doubles(vec![1.0 + 1e-10]));
    differs(
        doubles(vec![1.0]),
        doubles(vec![1.0 + 1e-8]),
        "value float beyond tolerance",
    );
    same(doubles(vec![0.0]), doubles(vec![1e-16]));
}

#[test]
fn a_single_or_a_float_against_an_exact_number_is_within_one_part_in_a_million() {
    same(
        Arc::new(Float32Array::from(vec![1.0f32])),
        doubles(vec![1.0 + 1e-7]),
    );
    differs(
        Arc::new(Float32Array::from(vec![1.0f32])),
        doubles(vec![1.0 + 1e-5]),
        "value float beyond tolerance",
    );
    same(decimal(1, 2, 1), doubles(vec![0.1 + 1e-8]));
    differs(
        decimal(1, 2, 1),
        doubles(vec![0.1 + 1e-6]),
        "value float beyond tolerance",
    );
}

#[test]
fn nan_equals_nan_and_infinities_compare_by_sign() {
    same(doubles(vec![f64::NAN]), doubles(vec![f64::NAN]));
    same(doubles(vec![f64::INFINITY]), doubles(vec![f64::INFINITY]));
    differs(
        doubles(vec![f64::INFINITY]),
        doubles(vec![f64::NEG_INFINITY]),
        "value float special",
    );
    differs(
        doubles(vec![f64::NAN]),
        doubles(vec![1.0]),
        "value float special",
    );
}

#[test]
fn a_timestamp_is_an_instant_whatever_its_unit_and_zone_label() {
    same(
        Arc::new(TimestampSecondArray::from(vec![1]).with_timezone("Asia/Tokyo")),
        Arc::new(TimestampNanosecondArray::from(vec![1_000_000_000])),
    );
    differs(
        Arc::new(TimestampSecondArray::from(vec![1])),
        Arc::new(TimestampNanosecondArray::from(vec![1_000_000_001])),
        "value timestamp",
    );
}

#[test]
fn a_date_is_a_day_whatever_its_width() {
    same(
        Arc::new(Date32Array::from(vec![3])),
        Arc::new(Date64Array::from(vec![3 * 86_400_000])),
    );
    differs(
        Arc::new(Date32Array::from(vec![3])),
        Arc::new(Date32Array::from(vec![4])),
        "value date",
    );
}

#[test]
fn strings_and_binary_compare_exactly() {
    same(
        Arc::new(StringArray::from(vec!["a"])),
        Arc::new(StringArray::from(vec!["a"])),
    );
    differs(
        Arc::new(StringArray::from(vec!["a"])),
        Arc::new(StringArray::from(vec!["A"])),
        "value text",
    );
    differs(
        Arc::new(BinaryArray::from_vec(vec![b"a"])),
        Arc::new(BinaryArray::from_vec(vec![b"b"])),
        "value binary",
    );
    differs(
        Arc::new(StringArray::from(vec!["1"])),
        ints(vec![1]),
        "value kind text vs number",
    );
}

#[test]
fn lists_compare_element_by_element_in_order() {
    let list = |values: Vec<i32>| -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(values.into_iter().map(Some).collect::<Vec<_>>()),
        ]))
    };
    same(list(vec![1, 2]), list(vec![1, 2]));
    differs(list(vec![1, 2]), list(vec![2, 1]), "value nested number");
    differs(list(vec![1, 2]), list(vec![1]), "value nested length");
}

#[test]
fn null_equals_only_null() {
    same(
        Arc::new(Int64Array::from(vec![None])),
        Arc::new(Int64Array::from(vec![None])),
    );
    differs(
        Arc::new(Int64Array::from(vec![None])),
        ints(vec![0]),
        "value old null new value",
    );
    differs(
        ints(vec![0]),
        Arc::new(Int64Array::from(vec![None])),
        "value old value new null",
    );
}

#[test]
fn the_column_count_and_the_row_count_come_first() {
    let found = judge_rows(Vec::new(), Vec::new(), (1, 2), false);
    assert_eq!(
        (found.outcome, found.reason.as_str()),
        (DIFFER, "column count")
    );
    for (old, new, reason) in [
        (vec![1], vec![], "row count new has none"),
        (vec![], vec![1], "row count old has none"),
        (vec![1, 2], vec![1], "row count new fewer"),
        (vec![1], vec![1, 2], "row count new more"),
    ] {
        differs(ints(old), ints(new), reason);
    }
}

#[test]
fn the_types_flag_says_whether_each_column_has_the_same_arrow_type() {
    let old = frame(ints(vec![1]));
    assert!(same_types(&old, old.logical_plan()));
    let cast = LogicalPlanBuilder::from(old.logical_plan().clone())
        .project(vec![cast(col("a"), DataType::Int32)])
        .expect("project")
        .build()
        .expect("plan");
    assert!(!same_types(&old, &cast));
}

#[test]
fn a_text_that_names_a_changing_function_is_not_compared() {
    for (text, reason) in [
        ("SELECT rand()", "text rand"),
        ("SELECT randn(1)", "text randn"),
        ("select RANDOM()", "text random"),
        ("SELECT uuid()", "text uuid"),
        ("SELECT shuffle(array(1, 2))", "text shuffle"),
        ("SELECT current_timestamp()", "text current_timestamp"),
        ("SELECT current_date", "text current_date"),
        ("SELECT current_time()", "text current_time"),
        ("SELECT localtimestamp()", "text localtimestamp"),
        ("SELECT now()", "text now"),
        ("SELECT curdate()", "text curdate"),
        ("SELECT unix_timestamp()", "text unix_timestamp"),
        (
            "SELECT monotonically_increasing_id()",
            "text monotonically_increasing_id",
        ),
        ("SELECT spark_partition_id()", "text spark_partition_id"),
        ("SELECT input_file_name()", "text input_file_name"),
        ("SELECT * FROM t TABLESAMPLE (1 ROWS)", "text tablesample"),
    ] {
        assert_eq!(changing_text(text).as_deref(), Some(reason), "{text}");
    }
    assert_eq!(changing_text("SELECT unix_timestamp(a) FROM t"), None);
}

fn called(name: &str, volatility: Volatility) -> datafusion::logical_expr::Expr {
    let udf = create_udf(
        name,
        vec![DataType::Int64],
        DataType::Int64,
        volatility,
        Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
    );
    udf.call(vec![lit(1i64)])
}

#[test]
fn a_function_that_is_not_immutable_is_not_compared_unless_it_is_listed() {
    assert_eq!(changing(&called("f", Volatility::Immutable)), None);
    assert_eq!(
        changing(&called("f", Volatility::Stable)).as_deref(),
        Some("function stable another")
    );
    assert_eq!(
        changing(&called("f", Volatility::Volatile)).as_deref(),
        Some("function volatile another")
    );
    assert_eq!(
        changing(&called("__repark_other__", Volatility::Volatile)).as_deref(),
        Some("function volatile __repark_other__")
    );
    for name in DETERMINISTIC {
        assert_eq!(changing(&called(name, Volatility::Volatile)), None);
    }
}

#[tokio::test]
async fn rand_and_random_are_changing_in_the_plan_walk_without_the_text_words() {
    for udf in [spark_rand_udf(), datafusion::functions::math::random()] {
        let call = udf.call(vec![]);
        assert_eq!(
            changing(&call).as_deref(),
            Some("function volatile another"),
            "{}",
            udf.name()
        );
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![call.alias("r")])
            .expect("project")
            .build()
            .expect("plan");
        assert_eq!(
            walk(&plan).as_deref(),
            Some("function volatile another"),
            "{}",
            udf.name()
        );
    }
    let ctx = SessionContext::new();
    ctx.register_udf(spark_rand_udf().as_ref().clone());
    for text in ["SELECT rand() AS r", "SELECT random() AS r"] {
        let frame = ctx.sql(text).await.expect("a plan");
        assert_eq!(
            walk(frame.logical_plan()).as_deref(),
            Some("function volatile another"),
            "{text}"
        );
    }
}

#[test]
fn the_functions_deterministic_within_one_statement_are_eight() {
    assert_eq!(
        DETERMINISTIC,
        [
            "__repark_cast_timestamp_ns__",
            "__repark_cast_timestamp_ntz__",
            "__repark_cast_timestamptz_ns__",
            "__repark_scalar_nullable__",
            "__repark_timestamp_to_date__",
            "__repark_timestamp_to_string__",
            "__repark_try_zone_seam__",
            "__repark_zone_seam__",
        ]
    );
}

#[tokio::test]
async fn the_nanosecond_casts_are_compared_because_one_statement_gives_them_one_answer() {
    for zoned in [false, true] {
        let udf = timestamp_ns_cast_udf(zoned);
        assert_eq!(udf.signature().volatility, Volatility::Volatile);
        assert!(DETERMINISTIC.contains(&udf.name()), "{}", udf.name());
        let cast = timestamp_ns_cast_expr(col("text"), zoned);
        assert_eq!(changing(&cast), None);
        let texts: ArrayRef = Arc::new(StringArray::from(vec![
            Some("2026-03-08 02:30:00.123456789"),
            Some("2026-12-15T01:02:03.000000001Z"),
            None,
        ]));
        let old = SessionContext::new()
            .read_batch(RecordBatch::try_from_iter([("text", texts)]).expect("batch"))
            .expect("frame")
            .select(vec![cast.alias("ns")])
            .expect("select");
        assert_eq!(walk(old.logical_plan()), None);
        let first = old.clone().collect().await.expect("first run");
        let second = old.collect().await.expect("second run");
        assert_eq!(first, second);
        assert_eq!(first.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    }
}

#[test]
fn a_limit_over_unsorted_rows_is_not_compared() {
    let values = || LogicalPlanBuilder::values(vec![vec![lit(2)], vec![lit(1)]]).expect("values");
    let unsorted = values()
        .limit(0, Some(1))
        .expect("limit")
        .build()
        .expect("plan");
    assert_eq!(walk(&unsorted).as_deref(), Some("limit without order"));
    let sorted = values()
        .sort(vec![col("column1").sort(true, false)])
        .expect("sort")
        .limit(0, Some(1))
        .expect("limit")
        .build()
        .expect("plan");
    assert_eq!(walk(&sorted), None);
}

#[tokio::test]
async fn more_than_the_cap_of_rows_is_not_compared() {
    for (rows, kept) in [(CAP, true), (CAP + 1, false)] {
        let values: Vec<i64> = (0..i64::try_from(rows).expect("rows")).collect();
        let old = frame(ints(values));
        let plan = old.clone().create_physical_plan().await.expect("plan");
        let task = Arc::new(old.task_ctx());
        let found = keep_plan(plan, task).await.expect("kept");
        assert_eq!(matches!(found, Kept::Rows(_)), kept, "{rows}");
    }
}

fn measure(old: std::result::Result<Kept, Fault>, new: Vec<i64>, text: &str) -> String {
    let frame = frame(ints(vec![1]));
    let against = Against { old: &frame, text };
    let found = measured(
        Kept::Rows(batch(ints(new))),
        old,
        &against,
        frame.logical_plan(),
    );
    format!("{} {}", found.outcome, found.reason)
}

#[test]
fn the_old_route_failing_a_timeout_a_panic_or_too_many_rows_is_recorded() {
    let said = "Execution error: [CAST_INVALID_INPUT] The value 'x' cannot be cast".to_string();
    assert_eq!(
        measure(Err(Fault::Error(said)), vec![1], "SELECT 1"),
        format!("{DIFFER} old route errors [CAST_INVALID_INPUT]")
    );
    assert_eq!(
        measure(Err(Fault::Timeout), vec![1], "SELECT 1"),
        format!("{NOT_COMPARED} old route timeout")
    );
    assert_eq!(
        measure(Err(Fault::Panic), vec![1], "SELECT 1"),
        format!("{NOT_COMPARED} old route panic")
    );
    assert_eq!(
        measure(Ok(Kept::Dropped), vec![1], "SELECT 1"),
        format!("{NOT_COMPARED} too many rows")
    );
    assert_eq!(condition_of("no condition here"), "");
    assert_eq!(condition_of("[lower_case] text"), "");
}

#[test]
fn a_value_difference_under_an_order_sensitive_function_is_tagged() {
    let old = || Ok(Kept::Rows(batch(ints(vec![1]))));
    assert_eq!(
        measure(old(), vec![2], "SELECT first(a) FROM t"),
        format!("{DIFFER} order-sensitive value number")
    );
    assert_eq!(
        measure(old(), vec![2], "SELECT a FROM t"),
        format!("{DIFFER} value number")
    );
    assert_eq!(
        measure(old(), vec![1, 2], "SELECT lead(a) OVER (ORDER BY a) FROM t"),
        format!("{DIFFER} row count new more")
    );
}

#[test]
fn only_a_query_the_old_route_answered_runs_a_second_time() {
    let answered = Ok(frame(ints(vec![1])));
    for kind in KINDS {
        assert_eq!(again(kind, &answered).is_some(), kind == "Query", "{kind}");
    }
    let failed = Err(datafusion::error::DataFusionError::Plan("no".to_string()));
    for kind in KINDS {
        assert!(again(kind, &failed).is_none(), "{kind}");
    }
}

#[tokio::test]
async fn a_query_whose_old_plan_writes_never_runs_a_second_time() {
    let ctx = SessionContext::new();
    ctx.register_batch("t", batch(ints(vec![1])).remove(0))
        .expect("table");
    for text in [
        "INSERT INTO t VALUES (2)",
        "CREATE VIEW v AS SELECT 1",
        "CREATE TABLE u (a INT)",
        "SET datafusion.execution.batch_size = 10",
        "COPY t TO 'unused.parquet'",
    ] {
        let plan = ctx.state().create_logical_plan(text).await.expect("a plan");
        assert!(writes(&plan), "{text}");
        let held = Ok(DataFrame::new(ctx.state(), plan));
        assert!(again("Query", &held).is_none(), "{text}");
    }
    let read = ctx.sql("SELECT a FROM t").await.expect("a read");
    assert!(!writes(read.logical_plan()));
    let rows = ctx
        .table("t")
        .await
        .expect("t")
        .count()
        .await
        .expect("rows");
    assert_eq!(rows, 1, "nothing was written");
}

#[test]
fn a_panic_in_the_bridged_plans_run_is_caught_and_recorded() {
    let boom = create_udf(
        "boom",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|_: &[ColumnarValue]| panic!("the run panicked")),
    );
    let old = frame(ints(vec![1]));
    let plan = LogicalPlanBuilder::from(old.logical_plan().clone())
        .project(vec![boom.call(vec![col("a")]).alias("a")])
        .expect("project")
        .build()
        .expect("plan");
    let state = SessionContext::new().state();
    let against = Against {
        old: &old,
        text: "SELECT boom(a) AS a FROM t",
    };
    let lines = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name(SHADOW_THREAD.to_string())
            .spawn_scoped(scope, || physical::compared(&plan, &state, &against))
            .expect("a thread")
            .join()
            .expect("caught")
    });
    let mut lines = lines.lines();
    assert_eq!(
        lines.next(),
        Some(format!("C\t{NOT_COMPARED}\tnew plan panic\t-\t-\t-\t0").as_str())
    );
    assert_eq!(lines.next(), Some("E\tthe run panicked"));
    assert_eq!(lines.next(), None);
    assert_ne!(A_PANIC, "new plan panic");
}
