use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, new_empty_array};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::datasource::MemTable;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::prelude::{SessionContext, col};
use tokio::runtime::Runtime;

use super::super::compare;
use super::{Against, DIFFER, Kept, batch, frame, ints, keep_plan, same_types};

#[test]
fn compare_keeps_the_new_width_even_when_neither_plan_returns_rows() {
    let old = frame(ints(vec![]));
    let wide = old
        .clone()
        .select(vec![col("a"), col("a").alias("b")])
        .expect("two columns");
    let found = compare(
        &Runtime::new().expect("a runtime"),
        wide.logical_plan(),
        Kept::Rows(vec![]),
        &Against {
            old: &old,
            text: "SELECT a, a AS b FROM t",
        },
    );
    assert_eq!(found.outcome, DIFFER);
    assert_eq!(found.reason, "column count");
    assert_eq!(found.types, Some(false));
    assert_eq!((found.old_rows, found.new_rows), (Some(0), Some(0)));
}

#[tokio::test]
async fn keep_plan_reads_every_partition_with_multiplicity() {
    let parts = vec![batch(ints(vec![1, 1])), batch(ints(vec![2]))];
    let table = MemTable::try_new(parts[0][0].schema(), parts).expect("a table");
    let frame = SessionContext::new()
        .read_table(Arc::new(table))
        .expect("a frame");
    let plan = frame.clone().create_physical_plan().await.expect("a plan");
    assert!(plan.output_partitioning().partition_count() > 1);
    let Kept::Rows(rows) = keep_plan(plan, Arc::new(frame.task_ctx()))
        .await
        .expect("kept")
    else {
        panic!("three rows fit the cap");
    };
    let mut values: Vec<i64> = rows
        .iter()
        .map(|b: &RecordBatch| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("integer")
        })
        .flat_map(|a| a.values().iter().copied())
        .collect();
    values.sort_unstable();
    assert_eq!(values, [1, 1, 2]);
}

#[test]
fn same_types_compares_precision_scale_unit_and_zone() {
    let utc = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    for (left, right) in [
        (DataType::Decimal128(10, 2), DataType::Decimal128(12, 2)),
        (DataType::Decimal128(10, 2), DataType::Decimal128(10, 3)),
        (
            utc.clone(),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ),
        (
            utc.clone(),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("Asia/Kolkata".into())),
        ),
        (utc, DataType::Timestamp(TimeUnit::Nanosecond, None)),
    ] {
        let old = frame(new_empty_array(&left));
        let new = frame(new_empty_array(&right));
        assert!(same_types(&old, old.logical_plan()));
        assert!(!same_types(&old, new.logical_plan()), "{left} and {right}");
        assert!(!same_types(&new, old.logical_plan()), "{right} and {left}");
    }
}
