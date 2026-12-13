use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::prelude::DataFrame;

use crate::ReparkSession;
use crate::extension::SessionExtension;

struct DropsEmptySets;

impl SessionExtension for DropsEmptySets {
    fn drops_empty_input_sets(&self) -> bool {
        true
    }
}

const EMPTY_INPUT_SETS: [&str; 7] = [
    "SELECT id, count(*) FROM t WHERE id > 5 GROUP BY ROLLUP(id)",
    "SELECT id, k, count(*) FROM t WHERE id > 5 GROUP BY CUBE(id, k)",
    "SELECT id, sum(x) FROM t WHERE id > 5 GROUP BY GROUPING SETS ((id), ())",
    "SELECT count(*) FROM t WHERE id > 5 GROUP BY GROUPING SETS (())",
    "SELECT max(x) FROM t WHERE id > 5 GROUP BY ROLLUP('k')",
    "SELECT id, grouping(id), count(*) FROM e GROUP BY ROLLUP(id)",
    "SELECT id, count(*) FROM (SELECT * FROM t LIMIT 0) GROUP BY ROLLUP(id) HAVING count(*) >= 0",
];

const OVER_THE_PHANTOM_ROW: &str =
    "SELECT * FROM (SELECT id, count(*) AS n FROM e GROUP BY ROLLUP(id)) WHERE 10 / n = 1";

async fn session(gated: bool, max_passes: Option<u8>) -> ReparkSession {
    let builder = ReparkSession::builder();
    let builder = if gated {
        builder.with_extension(Arc::new(DropsEmptySets))
    } else {
        builder
    };
    let session = builder.build().expect("session");
    if let Some(passes) = max_passes {
        let set = format!("SET datafusion.optimizer.max_passes = {passes}");
        session.context().sql(&set).await.expect("max_passes");
    }
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None]));
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    let xs: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None, Some(3)]));
    let batch = RecordBatch::try_from_iter([("id", ids), ("k", keys), ("x", xs)]).expect("t");
    let empty = batch.slice(0, 0);
    let context = session.context();
    context.register_batch("t", batch).expect("register t");
    context.register_batch("e", empty).expect("register e");
    session
}

async fn frame(session: &ReparkSession, query: &str) -> DataFrame {
    session
        .sql(query)
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"))
}

fn optimized(frame: &DataFrame) -> String {
    frame
        .clone()
        .into_optimized_plan()
        .expect("optimized plan")
        .display_indent()
        .to_string()
}

async fn rows(frame: DataFrame) -> usize {
    frame
        .collect()
        .await
        .expect("collect")
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

fn rule_names(session: &ReparkSession) -> Vec<String> {
    session
        .context()
        .state()
        .optimizers()
        .iter()
        .map(|rule| rule.name().to_string())
        .collect()
}

#[tokio::test]
async fn a_set_holding_the_empty_set_answers_no_row_over_an_empty_input() {
    for max_passes in [None, Some(1), Some(3)] {
        let session = session(true, max_passes).await;
        let phantom = (max_passes != Some(1)).then_some(OVER_THE_PHANTOM_ROW);
        for query in EMPTY_INPUT_SETS.into_iter().chain(phantom) {
            let frame = frame(&session, query).await;
            let plan = optimized(&frame);
            assert_eq!(rows(frame).await, 0, "{max_passes:?} {query}: {plan}");
        }
    }
}

#[tokio::test]
async fn the_gate_seats_the_rule_after_the_constant_key_wrapper() {
    let gated = rule_names(&session(true, None).await);
    let after = gated
        .iter()
        .position(|name| name == "eliminate_group_by_constant")
        .expect("eliminate_group_by_constant");
    assert_eq!(gated[after + 1], "repark_drop_empty_input_sets");
    let native = rule_names(&session(false, None).await);
    assert!(!native.contains(&"repark_drop_empty_input_sets".to_string()));
    assert_eq!(native.len() + 1, gated.len());
}

#[tokio::test]
async fn the_native_door_keeps_the_sql_standard_row() {
    let session = session(false, None).await;
    for query in EMPTY_INPUT_SETS {
        let frame = frame(&session, query).await;
        let plan = optimized(&frame);
        assert!(!plan.contains("> Int64(0)"), "{query}: {plan}");
        assert_eq!(rows(frame).await, 1, "{query}: {plan}");
    }
}

#[tokio::test]
async fn a_non_empty_input_keeps_its_grand_total_and_its_null_key_groups() {
    let session = session(true, None).await;
    for (query, expected) in [
        (
            "SELECT id, grouping(id), count(*) FROM t GROUP BY ROLLUP(id)",
            4,
        ),
        (
            "SELECT id, count(*) FROM t WHERE id IS NULL GROUP BY ROLLUP(id)",
            2,
        ),
        (
            "SELECT id, count(x) FROM t WHERE x IS NULL GROUP BY ROLLUP(id)",
            2,
        ),
        ("SELECT id, k, sum(x) FROM t GROUP BY CUBE(id, k)", 10),
        ("SELECT count(*) FROM t GROUP BY GROUPING SETS (())", 1),
    ] {
        let frame = frame(&session, query).await;
        let plan = optimized(&frame);
        assert_eq!(rows(frame).await, expected, "{query}: {plan}");
    }
}

#[tokio::test]
async fn sets_without_the_empty_set_plan_no_guard() {
    let session = session(true, None).await;
    for query in [
        "SELECT id, k, count(*) FROM t WHERE id > 5 GROUP BY GROUPING SETS ((id), (k))",
        "SELECT k, id, count(*) FROM t WHERE id > 5 GROUP BY k, ROLLUP(id)",
        "SELECT count(*) FROM t WHERE id > 5",
    ] {
        let frame = frame(&session, query).await;
        let plan = optimized(&frame);
        assert!(!plan.contains("> Int64(0)"), "{query}: {plan}");
        assert!(!plan.contains("__repark_group_rows"), "{query}: {plan}");
    }
}

#[tokio::test]
async fn the_guard_reuses_a_plain_count_and_otherwise_adds_one() {
    let session = session(true, None).await;
    for (query, added) in [
        ("SELECT id, count(*) FROM t GROUP BY ROLLUP(id)", 0),
        ("SELECT id, count(x) FROM t GROUP BY ROLLUP(id)", 1),
        ("SELECT id, k, sum(x) FROM t GROUP BY CUBE(id, k)", 1),
        ("SELECT id, count(DISTINCT 1) FROM t GROUP BY ROLLUP(id)", 1),
    ] {
        let frame = frame(&session, query).await;
        let plan = optimized(&frame);
        let made = plan.matches("AS __repark_group_rows_").count();
        assert_eq!(made, added, "{query}: {plan}");
        assert_eq!(plan.matches("> Int64(0)").count(), 1, "{query}: {plan}");
    }
}

#[tokio::test]
async fn every_pass_keeps_one_guard_per_aggregate() {
    for max_passes in [Some(3), Some(5)] {
        let session = session(true, max_passes).await;
        for (query, guards) in [
            ("SELECT id, count(*) FROM t GROUP BY ROLLUP(id)", 1),
            ("SELECT id FROM t GROUP BY ROLLUP(id)", 1),
            (
                "SELECT n, count(*) FROM (SELECT id, sum(x) AS n FROM t GROUP BY ROLLUP(id)) \
                 GROUP BY CUBE(n)",
                2,
            ),
            (
                "SELECT id, (SELECT count(*) FROM e GROUP BY ROLLUP(id)) AS c FROM t",
                1,
            ),
        ] {
            let frame = frame(&session, query).await;
            let plan = optimized(&frame);
            let made = plan.matches("> Int64(0)").count();
            assert_eq!(made, guards, "{max_passes:?} {query}: {plan}");
        }
    }
}
