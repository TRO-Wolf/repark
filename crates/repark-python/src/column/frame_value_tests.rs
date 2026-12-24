use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{Field, Float64Type, Int64Type, Schema};
use datafusion::logical_expr::{Expr, col};
use datafusion::prelude::SessionContext;

use super::PyColumn;
use super::function_dispatch::{nary_aggregate_udaf, unary_aggregate_udaf};
use super::window::{OverSpec, build_over_expression};

fn run(columns: Vec<(&str, ArrayRef)>, exprs: Vec<Expr>, aggregate: bool) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        schema,
        columns.into_iter().map(|(_, array)| array).collect(),
    )
    .unwrap();
    let context = SessionContext::new();
    repark_functions::register_all(&context);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let frame = context.read_batch(batch).unwrap();
        let frame = if aggregate {
            frame.aggregate(vec![], exprs).unwrap()
        } else {
            frame.select(exprs).unwrap()
        };
        frame.collect().await.unwrap()
    })
}

fn floats(batches: &[RecordBatch], column: usize) -> Vec<String> {
    batches
        .iter()
        .flat_map(|batch| {
            let values = batch.column(column).as_primitive::<Float64Type>();
            (0..values.len())
                .map(|row| {
                    if values.is_null(row) {
                        "NULL".to_string()
                    } else {
                        format!("{:?}", values.value(row))
                    }
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn spec(order_by: &str) -> OverSpec {
    OverSpec {
        partition_by: Vec::new(),
        order_by: vec![PyColumn::from_expr(col(order_by))],
        order_ascending: vec![true],
        order_nulls_first: vec![true],
        frame_units: None,
        frame_start: None,
        frame_end: None,
    }
}

#[test]
fn an_ordered_window_without_a_frame_covers_the_peers_of_the_current_row() {
    let sum = repark_functions::aggregate::sum_udaf().call(vec![col("v")]);
    let windowed = build_over_expression(&sum, spec("k")).unwrap();
    let batches = run(
        vec![
            ("k", Arc::new(Int64Array::from(vec![1, 1, 2])) as ArrayRef),
            ("v", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        ],
        vec![col("k"), windowed.alias("s")],
        false,
    );
    let mut sums: Vec<(i64, i64)> = batches
        .iter()
        .flat_map(|batch| {
            let keys = batch.column(0).as_primitive::<Int64Type>();
            let totals = batch.column(1).as_primitive::<Int64Type>();
            (0..batch.num_rows())
                .map(|row| (keys.value(row), totals.value(row)))
                .collect::<Vec<_>>()
        })
        .collect();
    sums.sort_unstable();
    assert_eq!(sums, vec![(1, 3), (1, 3), (2, 6)]);
}

#[test]
fn typed_min_max_corr_and_collect_set_answer_as_spark() {
    let set = PyColumn::collect_aggregate(&PyColumn::from_expr(col("x")), true).unwrap();
    let min = unary_aggregate_udaf("min").unwrap().call(vec![col("x")]);
    let max = unary_aggregate_udaf("max").unwrap().call(vec![col("x")]);
    let corr = nary_aggregate_udaf("corr")
        .unwrap()
        .call(vec![col("x"), col("y")]);
    let r2 = nary_aggregate_udaf("regr_r2")
        .unwrap()
        .call(vec![col("c"), col("y")]);
    let batches = run(
        vec![
            (
                "x",
                Arc::new(Float64Array::from(vec![0.0, -0.0, f64::NAN, f64::NAN, 2.0])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0])) as ArrayRef,
            ),
            (
                "c",
                Arc::new(Float64Array::from(vec![7.0, 7.0, 7.0, 7.0, 7.0])) as ArrayRef,
            ),
        ],
        vec![
            min.alias("lo"),
            max.alias("hi"),
            corr.alias("r"),
            r2.alias("r2"),
            set.expr().alias("s"),
        ],
        true,
    );
    assert_eq!(floats(&batches, 0), vec!["0.0"]);
    assert_eq!(floats(&batches, 1), vec!["NaN"]);
    assert_eq!(floats(&batches, 2), vec!["NaN"]);
    assert_eq!(floats(&batches, 3), vec!["1.0"]);
    let lists = batches[0].column(4).as_list::<i32>();
    let values = lists.value(0);
    let mut items: Vec<String> = values
        .as_primitive::<Float64Type>()
        .iter()
        .map(|value| format!("{:?}", value.unwrap()))
        .collect();
    items.sort();
    assert_eq!(items, vec!["0.0", "2.0", "NaN", "NaN"]);
}
