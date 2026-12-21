use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal32Array, Decimal64Array,
    Decimal128Array, Int32Builder, Int64Array, ListArray, ListBuilder, StringArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::{Accumulator, Volatility, create_udaf};
use datafusion::prelude::{DataFrame, SessionContext, col, lit};

use super::super::unsure;
use super::signs::singles;
use super::{
    Against, DIFFER, EQUAL, Fault, Kept, NOT_COMPARED, batch, changing, decimal, differs, doubles,
    frame, ints, judged, measured, same, walk,
};

fn lists(rows: Vec<Vec<i32>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        rows.into_iter()
            .map(|row| Some(row.into_iter().map(Some).collect::<Vec<_>>())),
    ))
}

fn nested_lists(rows: Vec<Vec<Vec<i32>>>) -> ArrayRef {
    let mut builder = ListBuilder::new(ListBuilder::new(Int32Builder::new()));
    for row in rows {
        for inner in row {
            for value in inner {
                builder.values().values().append_value(value);
            }
            builder.values().append(true);
        }
        builder.append(true);
    }
    Arc::new(builder.finish())
}

fn decimals(values: Vec<i128>, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(38, scale)
            .expect("decimals"),
    )
}

#[test]
fn rows_in_another_order_are_equal_in_every_kind() {
    let close = (100_000_000_000_000_001, 100_000_000_000_000_003);
    let swapped: [(ArrayRef, ArrayRef); 11] = [
        (
            Arc::new(BooleanArray::from(vec![true, false])),
            Arc::new(BooleanArray::from(vec![false, true])),
        ),
        (
            Arc::new(StringArray::from(vec!["b", "a"])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ),
        (
            Arc::new(BinaryArray::from_vec(vec![b"b", b"a"])),
            Arc::new(BinaryArray::from_vec(vec![b"a", b"b"])),
        ),
        (
            Arc::new(Date32Array::from(vec![4, 3])),
            Arc::new(Date32Array::from(vec![3, 4])),
        ),
        (
            Arc::new(TimestampNanosecondArray::from(vec![2, 1])),
            Arc::new(TimestampNanosecondArray::from(vec![1, 2])),
        ),
        (
            Arc::new(Time64NanosecondArray::from(vec![2, 1])),
            Arc::new(Time64NanosecondArray::from(vec![1, 2])),
        ),
        (doubles(vec![2.0, 1.0]), doubles(vec![1.0, 2.0])),
        (
            decimals(vec![close.1, close.0], 1),
            decimals(vec![close.0, close.1], 1),
        ),
        (lists(vec![vec![2], vec![1]]), lists(vec![vec![1], vec![2]])),
        (
            lists(vec![vec![1, 2], vec![1]]),
            lists(vec![vec![1], vec![1, 2]]),
        ),
        (
            Arc::new(Int64Array::from(vec![None, Some(1)])),
            Arc::new(Int64Array::from(vec![Some(1), None])),
        ),
    ];
    for (old, new) in swapped {
        let kind = old.data_type().clone();
        assert_eq!(judged(old, new, false), format!("{EQUAL} -"), "{kind}");
    }
    same(doubles(vec![f64::NAN, 1.0]), doubles(vec![1.0, -f64::NAN]));
}

#[test]
fn a_boolean_or_an_other_value_differs_from_another_of_its_kind() {
    differs(
        Arc::new(BooleanArray::from(vec![true])),
        Arc::new(BooleanArray::from(vec![false])),
        "value boolean",
    );
    same(
        Arc::new(Time64NanosecondArray::from(vec![1])),
        Arc::new(Time64NanosecondArray::from(vec![1])),
    );
    differs(
        Arc::new(Time64NanosecondArray::from(vec![1])),
        Arc::new(Time64NanosecondArray::from(vec![2])),
        "value other",
    );
}

#[test]
fn a_list_inside_a_list_is_named_nested_once() {
    let one = || nested_lists(vec![vec![vec![1]]]);
    same(one(), one());
    differs(
        one(),
        nested_lists(vec![vec![vec![2]]]),
        "value nested number",
    );
    differs(
        one(),
        nested_lists(vec![vec![vec![1, 2]]]),
        "value nested length",
    );
}

#[test]
fn an_exact_number_differs_by_its_scale_in_every_decimal_width() {
    differs(decimal(15, 4, 1), decimal(15, 4, 2), "value number");
    same(decimal(15, 5, -1), ints(vec![150]));
    let narrow: [ArrayRef; 2] = [
        Arc::new(
            Decimal32Array::from(vec![15])
                .with_precision_and_scale(9, 1)
                .expect("a decimal"),
        ),
        Arc::new(
            Decimal64Array::from(vec![15])
                .with_precision_and_scale(18, 1)
                .expect("a decimal"),
        ),
    ];
    for value in narrow {
        let kind = value.data_type().clone();
        assert_eq!(
            judged(Arc::clone(&value), decimal(15, 4, 1), false),
            format!("{EQUAL} -"),
            "{kind}"
        );
        assert_eq!(
            judged(value, ints(vec![15]), false),
            format!("{DIFFER} value number"),
            "{kind}"
        );
    }
}

#[test]
fn milli_and_micro_seconds_scale_to_one_instant() {
    same(
        Arc::new(TimestampMillisecondArray::from(vec![1])),
        Arc::new(TimestampNanosecondArray::from(vec![1_000_000])),
    );
    same(
        Arc::new(TimestampMicrosecondArray::from(vec![1])),
        Arc::new(TimestampNanosecondArray::from(vec![1_000])),
    );
    differs(
        Arc::new(TimestampMicrosecondArray::from(vec![1])),
        Arc::new(TimestampNanosecondArray::from(vec![1_001])),
        "value timestamp",
    );
}

#[test]
fn a_single_on_either_side_widens_the_tolerance_and_the_floor_is_one_in_a_quadrillion() {
    same(doubles(vec![1.0]), singles(vec![1.000_000_1]));
    differs(
        doubles(vec![1.0]),
        singles(vec![1.000_02]),
        "value float beyond tolerance",
    );
    differs(
        doubles(vec![0.0]),
        doubles(vec![5e-15]),
        "value float beyond tolerance",
    );
}

#[test]
fn a_changing_aggregate_is_not_compared() {
    for (volatility, said) in [
        (Volatility::Immutable, None),
        (Volatility::Stable, Some("function stable another")),
        (Volatility::Volatile, Some("function volatile another")),
    ] {
        let udaf = create_udaf(
            "g",
            vec![DataType::Int64],
            Arc::new(DataType::Int64),
            volatility,
            Arc::new(|_: AccumulatorArgs<'_>| -> Result<Box<dyn Accumulator>> {
                Err(DataFusionError::NotImplemented("never run".to_string()))
            }),
            Arc::new(vec![DataType::Int64]),
        );
        assert_eq!(changing(&udaf.call(vec![lit(1i64)])).as_deref(), said);
    }
}

#[tokio::test]
async fn a_limit_or_a_changing_function_inside_a_subquery_is_found() {
    let ctx = SessionContext::new();
    for (text, reason) in [
        (
            "SELECT a FROM (VALUES (1), (2)) AS v(a) WHERE a IN (SELECT b FROM (VALUES (1), (2)) AS w(b) LIMIT 1)",
            "limit without order",
        ),
        ("SELECT (SELECT random()) AS r", "function volatile another"),
    ] {
        let found = ctx.sql(text).await.expect("a plan");
        assert_eq!(
            walk(found.logical_plan()).as_deref(),
            Some(reason),
            "{text}"
        );
    }
}

#[test]
fn either_plan_or_the_text_makes_a_statement_unsure() {
    let plain = frame(ints(vec![1]));
    let random = plain
        .clone()
        .select(vec![
            datafusion::functions::math::random()
                .call(vec![])
                .alias("r"),
        ])
        .expect("select");
    let judge = |old: &DataFrame, text: &str, new: &DataFrame| {
        unsure(&Against { old, text }, new.logical_plan())
    };
    let volatile = Some("function volatile another");
    assert_eq!(judge(&plain, "SELECT r", &random).as_deref(), volatile);
    assert_eq!(judge(&random, "SELECT r", &plain).as_deref(), volatile);
    assert_eq!(
        judge(&plain, "SELECT now()", &plain).as_deref(),
        Some("text now")
    );
    assert_eq!(judge(&plain, "SELECT a", &plain), None);
}

#[test]
fn a_new_run_over_the_cap_is_not_compared_and_an_old_error_keeps_the_new_count() {
    let old = frame(ints(vec![1]));
    let against = Against {
        old: &old,
        text: "SELECT a",
    };
    let over = measured(
        Kept::Dropped,
        Ok(Kept::Rows(batch(ints(vec![1])))),
        &against,
        old.logical_plan(),
    );
    assert_eq!(
        (over.outcome, over.reason.as_str()),
        (NOT_COMPARED, "too many rows")
    );
    let refused = measured(
        Kept::Rows(batch(ints(vec![1, 2]))),
        Err(Fault::Error("no".to_string())),
        &against,
        old.logical_plan(),
    );
    assert_eq!(
        (
            refused.outcome,
            refused.reason.as_str(),
            refused.old_rows,
            refused.new_rows
        ),
        (DIFFER, "old route errors", None, Some(2))
    );
}

#[test]
fn an_order_only_difference_under_an_order_sensitive_function_is_tagged() {
    let old = frame(ints(vec![2, 1]))
        .sort(vec![col("a").sort(true, false)])
        .expect("sort");
    for (text, reason) in [
        (
            "SELECT first(a) OVER (ORDER BY a) FROM t ORDER BY a",
            "order-sensitive order only",
        ),
        ("SELECT a FROM t ORDER BY a", "order only"),
    ] {
        let against = Against { old: &old, text };
        let found = measured(
            Kept::Rows(batch(ints(vec![2, 1]))),
            Ok(Kept::Rows(batch(ints(vec![1, 2])))),
            &against,
            old.logical_plan(),
        );
        assert_eq!(
            format!("{} {}", found.outcome, found.reason),
            format!("{DIFFER} {reason}"),
            "{text}"
        );
    }
}
