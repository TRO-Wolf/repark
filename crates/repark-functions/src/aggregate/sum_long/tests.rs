use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Decimal128Type, Field, Int64Type, Schema};
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::{Accumulator, EmitTo, GroupsAccumulator};
use datafusion::prelude::{SessionConfig, SessionContext};

use super::{LongSum, LongSumDistinct, LongSumGroups, exact_total, fitted};
use crate::aggregate::SparkAvgAnsiMode;

const MAX: i64 = i64::MAX;
const MIN: i64 = i64::MIN;
const LONG_OVERFLOW: &str = "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_add' to tolerate \
     overflow and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" \
     to bypass this error. SQLSTATE: 22003";

fn longs(values: &[Option<i64>]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn answer(accumulator: &mut dyn Accumulator) -> Result<Option<i64>, String> {
    match accumulator.evaluate() {
        Ok(ScalarValue::Int64(value)) => Ok(value),
        Ok(other) => Err(format!("not a long: {other:?}")),
        Err(error) => Err(error.to_string()),
    }
}

fn ungrouped(values: &[Option<i64>]) -> Result<Option<i64>, String> {
    let mut sum = LongSum::default();
    sum.update_batch(&[longs(values)]).expect("update");
    answer(&mut sum)
}

fn overflows(result: Result<Option<i64>, String>) -> bool {
    result.is_err_and(|error| error.contains(LONG_OVERFLOW))
}

#[test]
fn the_exact_batch_total_matches_a_128_bit_sum_on_every_edge() {
    let halves = 0x0000_0000_FFFF_FFFF_i64;
    let sets: Vec<Vec<Option<i64>>> = vec![
        vec![],
        vec![Some(MAX); 9],
        vec![Some(MIN); 9],
        vec![Some(MAX), Some(MIN), Some(-1), Some(1), Some(0)],
        vec![Some(halves); 7],
        vec![Some(-halves), Some(halves + 1), Some(-1)],
        vec![Some(MAX), None, Some(MAX), None],
        (0..5000).map(|index| Some(MAX - index * 7_919)).collect(),
        (0..5000).map(|index| Some(MIN + index * 104_729)).collect(),
    ];
    for values in sets {
        let wide: i128 = values
            .iter()
            .flatten()
            .map(|value| i128::from(*value))
            .sum();
        let array = longs(&values);
        assert_eq!(exact_total(array.as_primitive()), wide, "{}", values.len());
    }
}

#[test]
fn the_long_range_is_the_bound_on_both_sides() {
    assert_eq!(fitted(i128::from(MAX)).ok(), Some(MAX));
    assert_eq!(fitted(i128::from(MIN)).ok(), Some(MIN));
    for past in [
        i128::from(MAX) + 1,
        i128::from(MIN) - 1,
        3 * i128::from(MAX),
    ] {
        let error = fitted(past).expect_err("past the long range").to_string();
        assert!(error.contains(LONG_OVERFLOW), "{error}");
    }
}

#[test]
fn an_ungrouped_total_answers_when_it_fits_and_raises_when_it_does_not() {
    let fits = [
        (vec![Some(1), Some(2), None, Some(3), Some(4)], Some(10)),
        (vec![Some(MAX), Some(1), Some(-2)], Some(MAX - 1)),
        (vec![Some(MIN), Some(-1), Some(2)], Some(MIN + 1)),
        (vec![Some(MAX - 10), Some(4), Some(6)], Some(MAX)),
        (vec![Some(MIN + 10), Some(-4), Some(-6)], Some(MIN)),
        (vec![None, None], None),
        (vec![], None),
    ];
    for (values, want) in fits {
        assert_eq!(ungrouped(&values), Ok(want), "{values:?}");
    }
    for values in [
        vec![Some(MAX - 1), Some(1), Some(1)],
        vec![Some(MIN), Some(-1)],
        vec![Some(1 << 62); 3],
        vec![None, Some(MAX), None, Some(1), None],
    ] {
        assert!(overflows(ungrouped(&values)), "{values:?}");
    }
}

#[test]
fn partials_carry_the_exact_total_into_the_final_sum() {
    let partial = |values: &[Option<i64>]| -> ArrayRef {
        let mut sum = LongSum::default();
        sum.update_batch(&[longs(values)]).expect("update");
        let state = sum.state().expect("state");
        state[0].to_array().expect("state array")
    };
    let first = partial(&[Some(MAX), Some(MAX)]);
    assert_eq!(first.data_type(), &DataType::Decimal128(38, 0));
    let doubled = first.as_primitive::<Decimal128Type>().value(0);
    assert_eq!(doubled, 2 * i128::from(MAX));
    let mut total = LongSum::default();
    for state in [
        first,
        partial(&[Some(MIN), Some(MIN)]),
        partial(&[Some(5)]),
        partial(&[]),
    ] {
        total.merge_batch(&[state]).expect("merge");
    }
    assert_eq!(answer(&mut total), Ok(Some(3)));
    total.merge_batch(&[partial(&[Some(MAX)])]).expect("merge");
    assert!(overflows(answer(&mut total)));
}

#[test]
fn a_sliding_frame_checks_each_frame_and_retracts_exactly() {
    let mut frame = LongSum::default();
    assert!(frame.supports_retract_batch());
    frame
        .update_batch(&[longs(&[Some(MAX), Some(-5)])])
        .expect("update");
    assert_eq!(answer(&mut frame), Ok(Some(MAX - 5)));
    frame.update_batch(&[longs(&[Some(6)])]).expect("update");
    assert!(overflows(answer(&mut frame)));
    frame
        .retract_batch(&[longs(&[Some(MAX)])])
        .expect("retract");
    assert_eq!(answer(&mut frame), Ok(Some(1)));
    frame
        .retract_batch(&[longs(&[Some(-5), None, Some(6)])])
        .expect("retract");
    assert_eq!(answer(&mut frame), Ok(None));
}

#[test]
fn a_distinct_total_counts_each_value_once_then_checks() {
    let mut distinct = LongSumDistinct::default();
    distinct
        .update_batch(&[longs(&[Some(MAX), Some(MAX), None, Some(-1)])])
        .expect("update");
    assert_eq!(answer(&mut distinct), Ok(Some(MAX - 1)));
    let state = distinct.state().expect("state")[0]
        .to_array()
        .expect("state array");
    let mut merged = LongSumDistinct::default();
    merged.merge_batch(&[state]).expect("merge");
    assert_eq!(answer(&mut merged), Ok(Some(MAX - 1)));
    merged.update_batch(&[longs(&[Some(2)])]).expect("update");
    assert!(overflows(answer(&mut merged)));
    assert_eq!(answer(&mut LongSumDistinct::default()), Ok(None));
}

#[test]
fn grouped_totals_ship_exact_partials_and_raise_when_any_group_does_not_fit() {
    let mut partial = LongSumGroups::new();
    let values = longs(&[Some(MAX), Some(1), Some(-2), Some(4), None]);
    partial
        .update_batch(&[values], &[0, 0, 0, 1, 2], None, 3)
        .expect("update");
    let state = partial.state(EmitTo::All).expect("state");
    assert_eq!(state[0].data_type(), &DataType::Decimal128(38, 0));
    let mut finals = LongSumGroups::new();
    finals
        .merge_batch(&state, &[0, 1, 2], None, 3)
        .expect("merge");
    let answered = finals.evaluate(EmitTo::All).expect("evaluate");
    let answered: Vec<Option<i64>> = answered.as_primitive::<Int64Type>().iter().collect();
    assert_eq!(answered, vec![Some(MAX - 1), Some(4), None]);
    let mut over = LongSumGroups::new();
    let values = longs(&[Some(MAX), Some(1), Some(1)]);
    over.update_batch(&[values], &[0, 0, 1], None, 2)
        .expect("update");
    let error = over.evaluate(EmitTo::All).expect_err("group 0 overflows");
    assert!(error.to_string().contains(LONG_OVERFLOW), "{error}");
    let filter = BooleanArray::from(vec![true, false, true]);
    let converted = partial
        .convert_to_state(&[longs(&[Some(MAX), Some(MIN), None])], Some(&filter))
        .expect("convert");
    let converted = converted[0].as_primitive::<Decimal128Type>();
    let converted: Vec<Option<i128>> = converted.iter().collect();
    assert_eq!(converted, vec![Some(i128::from(MAX)), None, None]);
}

type Case = (&'static str, Option<Vec<String>>, Vec<String>);

fn session(ansi: bool) -> SessionContext {
    let config = SessionConfig::new().with_target_partitions(4);
    let ctx = SessionContext::new_with_config(crate::ansi::with_spark_ansi_config(config, ansi));
    crate::register_all(&ctx);
    ctx.add_analyzer_rule(Arc::new(SparkAvgAnsiMode));
    ctx
}

fn register(ctx: &SessionContext, name: &str, partitions: &[&[i64]]) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]));
    let mut row = 0;
    let mut batches = Vec::new();
    for values in partitions {
        let keys: Vec<i64> = values
            .iter()
            .map(|_| {
                row += 1;
                row
            })
            .collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(Int64Array::from(vec![1; values.len()])),
            Arc::new(Int64Array::from(values.to_vec())),
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).expect("batch");
        batches.push(vec![batch]);
    }
    let table = MemTable::try_new(schema, batches).expect("table");
    ctx.register_table(name, Arc::new(table)).expect("register");
}

async fn last_column(ctx: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
    let frame = ctx.sql(sql).await.map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    let mut out = Vec::new();
    for batch in &batches {
        let column = batch.column(batch.num_columns() - 1);
        for row in 0..batch.num_rows() {
            out.push(arrow::util::display::array_value_to_string(column, row).expect("display"));
        }
    }
    Ok(out)
}

#[tokio::test]
async fn every_phase_and_frame_raises_only_with_ansi_on_and_try_sum_stays_null() {
    let max = MAX.to_string();
    let min = MIN.to_string();
    let cases: Vec<Case> = vec![
        (
            "SELECT sum(v) FROM fits",
            Some(vec![(MAX - 1).to_string()]),
            vec![(MAX - 1).to_string()],
        ),
        (
            "SELECT g, sum(v) FROM fits GROUP BY g",
            Some(vec![(MAX - 1).to_string()]),
            vec![(MAX - 1).to_string()],
        ),
        ("SELECT sum(v) FROM over", None, vec![min.clone()]),
        (
            "SELECT g, sum(v) FROM over GROUP BY g",
            None,
            vec![min.clone()],
        ),
        (
            "SELECT sum(DISTINCT v) FROM dupover",
            None,
            vec![min.clone()],
        ),
        (
            "SELECT try_sum(v) FROM over",
            Some(vec![String::new()]),
            vec![String::new()],
        ),
        (
            "SELECT k, sum(v) OVER (ORDER BY k) FROM over ORDER BY k",
            None,
            vec![(MAX - 1).to_string(), max.clone(), min.clone()],
        ),
        (
            "SELECT k, sum(v) OVER (ORDER BY k) FROM slide ORDER BY k",
            None,
            vec![max.clone(), (MAX - 5).to_string(), min.clone()],
        ),
        (
            "SELECT k, sum(v) OVER (ORDER BY k ROWS 1 PRECEDING) FROM slide ORDER BY k",
            Some(vec![max.clone(), (MAX - 5).to_string(), "1".to_string()]),
            vec![max.clone(), (MAX - 5).to_string(), "1".to_string()],
        ),
        (
            "SELECT sum(v) FROM exact",
            Some(vec![max.clone()]),
            vec![max.clone()],
        ),
    ];
    for ansi in [true, false] {
        let ctx = session(ansi);
        register(&ctx, "fits", &[&[MAX], &[1], &[-2]]);
        register(&ctx, "over", &[&[MAX - 1], &[1], &[1]]);
        register(&ctx, "slide", &[&[MAX, -5, 6]]);
        register(&ctx, "dupover", &[&[MAX], &[MAX], &[1]]);
        register(&ctx, "exact", &[&[MAX - 10, 4], &[6]]);
        for (sql, on, off) in &cases {
            let got = last_column(&ctx, sql).await;
            match (ansi, on) {
                (false, _) => assert_eq!(got.as_ref(), Ok(off), "off: {sql}"),
                (true, Some(rows)) => assert_eq!(got.as_ref(), Ok(rows), "on: {sql}"),
                (true, None) => assert!(
                    got.as_ref()
                        .is_err_and(|error| error.contains(LONG_OVERFLOW)),
                    "on: {sql}: {got:?}"
                ),
            }
        }
    }
}
