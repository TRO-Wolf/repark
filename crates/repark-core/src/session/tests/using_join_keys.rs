use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
use datafusion::common::JoinType;
use datafusion::dataframe::DataFrame;
use datafusion::logical_expr::col;
use datafusion::prelude::SessionContext;

use crate::frame_names::NameRule::IgnoreCase;
use crate::frame_names::{AttrId, FrameNode, attribute_ids, join_on_named_keys};

const KEY: &str = "repark.attr";

fn side(
    context: &SessionContext,
    keys: Vec<Option<i64>>,
    other: &str,
    held: &[AttrId],
) -> DataFrame {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new(other, DataType::Utf8, true),
    ]));
    let labels: Vec<String> = (0..keys.len())
        .map(|index| format!("{other}{index}"))
        .collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(keys)),
        Arc::new(StringArray::from(labels)),
    ];
    let tagged = ["k", other]
        .iter()
        .zip(held)
        .map(|(name, id)| {
            col(*name).alias_with_metadata(
                *name,
                Some(HashMap::from([(KEY.to_string(), id.as_str().to_string())]).into()),
            )
        })
        .collect::<Vec<_>>();
    context
        .read_batch(RecordBatch::try_new(schema, columns).unwrap())
        .unwrap()
        .select(tagged)
        .unwrap()
}

async fn joined_keys(join_type: JoinType) -> (Vec<Option<i64>>, Vec<Option<AttrId>>, Vec<String>) {
    let context = SessionContext::new();
    let left_ids = vec![AttrId::mint(), AttrId::mint()];
    let right_ids = vec![AttrId::mint(), AttrId::mint()];
    let left = side(&context, vec![Some(1), Some(2), None], "a", &left_ids)
        .alias("l")
        .unwrap();
    let right = side(&context, vec![Some(1), Some(3), None], "b", &right_ids)
        .alias("r")
        .unwrap();
    let left_node = FrameNode::root(left.schema()).unwrap();
    let right_node = FrameNode::root(right.schema()).unwrap();
    let (joined, _) = join_on_named_keys(
        left,
        right,
        &["k".to_string()],
        join_type,
        IgnoreCase,
        left_node,
        right_node,
    )
    .unwrap();
    let ids = attribute_ids(joined.schema());
    let names = joined
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let batches = joined.collect().await.unwrap();
    let mut keys: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch.column(0).as_primitive::<Int64Type>();
            (0..column.len())
                .map(|row| column.is_valid(row).then(|| column.value(row)))
                .collect::<Vec<_>>()
        })
        .collect();
    keys.sort_unstable();
    assert_eq!(ids[0], Some(left_ids[0].clone()));
    (keys, ids, names)
}

#[tokio::test]
async fn a_right_using_join_answers_the_right_key() {
    let (keys, ids, names) = joined_keys(JoinType::Right).await;
    assert_eq!(keys, vec![None, Some(1), Some(3)]);
    assert_eq!(names, vec!["k", "a", "b"]);
    assert_eq!(ids.len(), 3);
}

#[tokio::test]
async fn a_full_using_join_answers_the_key_of_either_side() {
    let (keys, _, names) = joined_keys(JoinType::Full).await;
    assert_eq!(keys, vec![None, None, Some(1), Some(2), Some(3)]);
    assert_eq!(names, vec!["k", "a", "b"]);
}

#[tokio::test]
async fn left_and_inner_using_joins_keep_the_left_key() {
    let (left, _, _) = joined_keys(JoinType::Left).await;
    assert_eq!(left, vec![None, Some(1), Some(2)]);
    let (inner, _, _) = joined_keys(JoinType::Inner).await;
    assert_eq!(inner, vec![Some(1)]);
}
