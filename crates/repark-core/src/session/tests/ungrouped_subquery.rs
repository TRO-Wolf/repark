use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray, Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::optimizer::{Optimizer, OptimizerContext};

use super::super::df_guards::ungrouped_subquery::ReparkUngroupedSubqueryPredicate;
use crate::ReparkSession;

const CARD: &str = "EXISTS-OVER-AGGREGATE-1";

const SPARK_READS: [(&str, &[i32]); 37] = [
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k)",
        &[0, 1, 5],
    ),
    (
        "WHERE NOT EXISTS (SELECT count(*) FROM u WHERE u.k = t.k)",
        &[],
    ),
    (
        "WHERE EXISTS (SELECT count(u.k) FROM u WHERE u.k = t.k)",
        &[0, 1, 5],
    ),
    (
        "WHERE EXISTS (SELECT max(u.k) FROM u WHERE u.k = t.k)",
        &[0, 1, 5],
    ),
    (
        "WHERE NOT EXISTS (SELECT sum(u.k) FROM u WHERE u.k = t.k)",
        &[],
    ),
    (
        "WHERE NOT EXISTS (SELECT avg(u.k) FROM u WHERE u.k = t.k)",
        &[],
    ),
    (
        "WHERE EXISTS (SELECT count(DISTINCT u.k) FROM u WHERE u.k = t.k)",
        &[0, 1, 5],
    ),
    (
        "WHERE EXISTS (SELECT DISTINCT count(*) FROM u WHERE u.k = t.k)",
        &[0, 1, 5],
    ),
    (
        "WHERE EXISTS (SELECT count(*) + 1 FROM u WHERE u.k = t.k)",
        &[0, 1, 5],
    ),
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k LIMIT 1)",
        &[0, 1, 5],
    ),
    (
        "WHERE NOT EXISTS (SELECT count(*) FROM u WHERE u.k = t.k LIMIT 1)",
        &[],
    ),
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k LIMIT 0)",
        &[],
    ),
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k OFFSET 1)",
        &[],
    ),
    (
        "WHERE NOT EXISTS (SELECT count(*) FROM u WHERE u.k = t.k OFFSET 1)",
        &[0, 1, 5],
    ),
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k ORDER BY 1)",
        &[0, 1, 5],
    ),
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k LIMIT 2)",
        &[0, 1, 5],
    ),
    (
        "WHERE EXISTS (SELECT c FROM (SELECT count(*) AS c FROM u WHERE u.k = t.k) x GROUP BY c)",
        &[0, 1, 5],
    ),
    (
        "WHERE EXISTS (SELECT * FROM (SELECT count(*) AS c FROM u WHERE u.k = t.k) x)",
        &[0, 1, 5],
    ),
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k > t.k)",
        &[0, 1, 5],
    ),
    (
        "WHERE k >= 0 AND EXISTS (SELECT count(*) FROM u WHERE u.k = t.k)",
        &[0, 1, 5],
    ),
    (
        "WHERE k < 0 OR EXISTS (SELECT count(*) FROM u WHERE u.k = t.k)",
        &[0, 1, 5],
    ),
    (
        "WHERE k < 0 OR NOT EXISTS (SELECT count(*) FROM u WHERE u.k = t.k)",
        &[],
    ),
    (
        "WHERE CASE WHEN EXISTS (SELECT count(*) FROM u WHERE u.k = t.k) THEN true ELSE false END",
        &[0, 1, 5],
    ),
    (
        "WHERE k IN (SELECT t2.k FROM t2 WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t2.k))",
        &[1, 5],
    ),
    (
        "WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.k = t.k AND NOT EXISTS \
         (SELECT count(*) FROM u WHERE u.k = t2.k))",
        &[],
    ),
    (
        "WHERE k IN (SELECT count(*) FROM u WHERE u.k = t.k)",
        &[0, 1],
    ),
    (
        "WHERE k IN (SELECT count(u.k) FROM u WHERE u.k = t.k)",
        &[0, 1],
    ),
    (
        "WHERE k IN (SELECT count(DISTINCT u.k) FROM u WHERE u.k = t.k)",
        &[0, 1],
    ),
    (
        "WHERE k IN (SELECT coalesce(max(u.k), 0) FROM u WHERE u.k = t.k)",
        &[0, 1],
    ),
    ("WHERE k IN (SELECT max(u.k) FROM u WHERE u.k = t.k)", &[1]),
    ("WHERE k IN (SELECT avg(u.k) FROM u WHERE u.k = t.k)", &[1]),
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = 7)",
        &[0, 1, 5],
    ),
    ("WHERE k IN (SELECT count(*) FROM u WHERE u.k = 7)", &[0]),
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k GROUP BY u.k)",
        &[1],
    ),
    (
        "WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
        &[0, 5],
    ),
    (
        "WHERE k IN (SELECT count(*) FROM u WHERE u.k = t.k GROUP BY u.k)",
        &[1],
    ),
    (
        "WHERE k = (SELECT count(*) FROM u WHERE u.k = t.k)",
        &[0, 1],
    ),
];

const SPARK_FLAGS: [(&str, [bool; 3]); 3] = [
    (
        "SELECT k, EXISTS (SELECT count(*) FROM u WHERE u.k = t.k) AS e FROM t ORDER BY k",
        [true, true, true],
    ),
    (
        "SELECT k, NOT EXISTS (SELECT max(u.k) FROM u WHERE u.k = t.k) AS e FROM t ORDER BY k",
        [false, false, false],
    ),
    (
        "SELECT k, EXISTS (SELECT count(*) FROM u WHERE u.k = t.k LIMIT 0) AS e FROM t ORDER BY k",
        [false, false, false],
    ),
];

const REFUSED: [(&str, &str); 12] = [
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k HAVING count(*) = 0)",
        "EXISTS over a correlated subquery",
    ),
    (
        "WHERE NOT EXISTS (SELECT count(*) FROM u WHERE u.k = t.k HAVING count(*) = 0)",
        "a HAVING or WHERE filter",
    ),
    (
        "WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k HAVING count(*) > 0)",
        "a HAVING or WHERE filter",
    ),
    (
        "WHERE k IN (SELECT count(*) FROM u WHERE u.k = t.k HAVING count(*) >= 0)",
        "IN over a correlated subquery",
    ),
    (
        "WHERE k NOT IN (SELECT count(*) FROM u WHERE u.k = t.k)",
        "NOT IN over",
    ),
    (
        "WHERE k IN (SELECT count(*) FROM u WHERE u.k = t.k LIMIT 0)",
        "a LIMIT or OFFSET",
    ),
    (
        "WHERE k IN (SELECT count(*) FROM u WHERE u.k = t.k LIMIT 1)",
        "a LIMIT or OFFSET",
    ),
    (
        "WHERE k IN (SELECT DISTINCT count(*) FROM u WHERE u.k = t.k)",
        "a grouped aggregate",
    ),
    (
        "WHERE NOT (k IN (SELECT count(*) FROM u WHERE u.k = t.k))",
        "NOT IN over",
    ),
    (
        "WHERE EXISTS (SELECT row_number() OVER (ORDER BY c) FROM \
         (SELECT count(*) AS c FROM u WHERE u.k = t.k) x)",
        "a window",
    ),
    (
        "WHERE EXISTS (SELECT 1 FROM (SELECT count(*) AS c FROM u WHERE u.k = t.k) x \
         WHERE x.c = 0)",
        "a HAVING or WHERE filter",
    ),
    (
        "WHERE EXISTS (SELECT count(*) + t.k FROM u WHERE u.k = t.k)",
        "an outer column",
    ),
];

const UNCHANGED: [&str; 7] = [
    "SELECT k FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = 7)",
    "SELECT k FROM t WHERE k IN (SELECT count(*) FROM u WHERE u.k = 7)",
    "SELECT k FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k GROUP BY u.k)",
    "SELECT k FROM t WHERE k = (SELECT count(*) FROM u WHERE u.k = t.k)",
    "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
    "SELECT k FROM t WHERE k IN (SELECT u.k FROM u WHERE u.k = t.k)",
    "SELECT k, count(*) FROM t WHERE k > 0 GROUP BY k",
];

fn keys(values: &[i32]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values.to_vec()))])
        .expect("key batch")
}

fn session() -> ReparkSession {
    let session = ReparkSession::new().expect("session");
    for (name, values) in [("t", &[0, 1, 5][..]), ("u", &[1]), ("t2", &[1, 5])] {
        session
            .context()
            .register_batch(name, keys(values))
            .expect("register table");
    }
    session
}

async fn rows(session: &ReparkSession, sql: &str) -> datafusion::error::Result<Vec<RecordBatch>> {
    session
        .sql(sql)
        .await
        .map_err(|error| datafusion::error::DataFusionError::Plan(error.to_string()))?
        .collect()
        .await
}

fn int_column(batches: &[RecordBatch], index: usize) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(index)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32 column");
            column
                .iter()
                .map(|value| value.expect("non-null key"))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn flag_column(batches: &[RecordBatch]) -> Vec<bool> {
    batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(1)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("Boolean column");
            column
                .iter()
                .map(|value| value.expect("non-null flag"))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn every_ungrouped_aggregate_shape_the_rule_rewrites_reads_sparks_rows() {
    let session = session();
    for (predicate, spark) in SPARK_READS {
        let sql = format!("SELECT k FROM t {predicate} ORDER BY k");
        let batches = rows(&session, &sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(int_column(&batches, 0), spark, "{sql}");
    }
}

#[tokio::test]
async fn a_select_list_exists_over_an_ungrouped_aggregate_reads_sparks_flags() {
    let session = session();
    for (sql, spark) in SPARK_FLAGS {
        let batches = rows(&session, sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(int_column(&batches, 0), [0, 1, 5], "{sql}");
        assert_eq!(flag_column(&batches), spark, "{sql}");
    }
}

#[tokio::test]
async fn a_shape_with_no_exact_rewrite_is_refused_at_planning_and_names_the_card() {
    let session = session();
    for (predicate, shape) in REFUSED {
        let sql = format!("SELECT k FROM t {predicate} ORDER BY k");
        let message = rows(&session, &sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("{sql} must be refused"))
            .to_string();
        assert!(message.contains(CARD), "{sql}: {message}");
        assert!(message.contains(shape), "{sql}: {message}");
    }
}

#[tokio::test]
async fn a_select_list_in_over_an_ungrouped_aggregate_is_refused() {
    let session = session();
    let sql = "SELECT k, k IN (SELECT max(u.k) FROM u WHERE u.k = t.k) AS e FROM t ORDER BY k";
    let message = rows(&session, sql)
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql} must be refused"))
        .to_string();
    assert!(message.contains("only as a WHERE condition"), "{message}");
    assert!(message.contains(CARD), "{message}");
}

#[tokio::test]
async fn the_rule_returns_every_plan_outside_the_family_unchanged() {
    let session = session();
    let optimizer = Optimizer::with_rules(vec![Arc::new(ReparkUngroupedSubqueryPredicate)]);
    for sql in UNCHANGED {
        let plan = session
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .logical_plan()
            .clone();
        let before = format!("{plan}");
        let after = optimizer
            .optimize(plan, &OptimizerContext::new(), |_, _| {})
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(format!("{after}"), before, "{sql}");
    }
}

#[test]
fn the_session_state_every_door_reuses_runs_the_rule_right_before_decorrelation() {
    let names: Vec<String> = session()
        .context()
        .state()
        .optimizers()
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    let rule = names
        .iter()
        .position(|name| name == "repark_ungrouped_subquery_predicate")
        .expect("the rule is installed");
    assert_eq!(
        names[rule + 1],
        "decorrelate_predicate_subquery",
        "{names:?}"
    );
    assert_eq!(
        names
            .iter()
            .filter(|name| *name == "decorrelate_predicate_subquery")
            .count(),
        1,
        "{names:?}"
    );
}

#[tokio::test]
async fn the_rule_replaces_a_correlated_ungrouped_exists_before_decorrelation() {
    let session = session();
    let optimizer = Optimizer::with_rules(vec![Arc::new(ReparkUngroupedSubqueryPredicate)]);
    let sql = "SELECT k FROM t WHERE NOT EXISTS (SELECT count(*) FROM u WHERE u.k = t.k)";
    let plan = session.sql(sql).await.expect("plan").logical_plan().clone();
    let after = format!(
        "{}",
        optimizer
            .optimize(plan, &OptimizerContext::new(), |_, _| {})
            .expect("optimize")
    );
    assert!(!after.contains("EXISTS"), "{after}");
    assert!(after.contains("Filter: Boolean(false)"), "{after}");
}
