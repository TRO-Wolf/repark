use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Int32Array, Int64Array, RecordBatch,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::optimizer::{Optimizer, OptimizerContext};

use super::super::df_guards::not_in_subquery::ReparkNotInSubquery;
use crate::ReparkSession;

const CORRELATED_CARD: &str = "DML-CORRELATED-NOT-IN-NULL-KEY-1";
const NESTED_CARD: &str = "NOT-IN-SUBQUERY-DISJUNCT-1";
const EOA1_CARD: &str = "EXISTS-OVER-AGGREGATE-1";
const NULL_SET: &str = "SELECT q.k FROM u AS q WHERE q.y > t.v";

const F3_SPARK_READS: [(&str, &[i32]); 15] = [
    (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM s AS q WHERE q.k = t.k AND q.y > 20)",
        &[1, 3, 4, 6],
    ),
    (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM s AS q WHERE q.y > t.v)",
        &[1, 4, 6],
    ),
    (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM u AS q WHERE q.y > t.v)",
        &[5, 6],
    ),
    (
        "SELECT id FROM t WHERE k NOT IN \
         (SELECT q.k FROM u AS q WHERE q.y > t.v AND q.y < t.v + 80)",
        &[5, 6],
    ),
    (
        "SELECT id FROM t WHERE NOT (k IN (SELECT q.k FROM u AS q WHERE q.y > t.v))",
        &[5, 6],
    ),
    (
        "SELECT * FROM (SELECT id FROM t WHERE k NOT IN \
         (SELECT q.k FROM u AS q WHERE q.y > t.v)) AS d",
        &[5, 6],
    ),
    (
        "WITH c AS (SELECT id FROM t WHERE k NOT IN \
         (SELECT q.k FROM u AS q WHERE q.y > t.v)) SELECT * FROM c",
        &[5, 6],
    ),
    (
        "SELECT id FROM t WHERE k + 1 NOT IN (SELECT q.k + 1 FROM u AS q WHERE q.y > t.v)",
        &[5, 6],
    ),
    (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM t3 AS q WHERE q.y > t.v)",
        &[5, 6],
    ),
    (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM src AS q WHERE q.y > t.v)",
        &[4, 5, 6],
    ),
    (
        "SELECT id FROM tgt WHERE k NOT IN (SELECT q.k FROM src AS q WHERE q.y > tgt.v)",
        &[4],
    ),
    (
        "SELECT id FROM t WHERE CAST(k AS STRING) NOT IN \
         (SELECT CAST(q.k AS STRING) FROM u AS q WHERE q.y > t.v)",
        &[5, 6],
    ),
    (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM u AS q WHERE q.y > t.v) \
         AND EXISTS (SELECT count(*) FROM s WHERE s.k = t.k)",
        &[5, 6],
    ),
    (
        "SELECT id FROM t WHERE v > 15 AND k NOT IN (SELECT q.k FROM u AS q WHERE q.y > t.v)",
        &[5, 6],
    ),
    (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM s AS q)",
        &[4, 6],
    ),
];

const F3_REFUSED: [&str; 6] = [
    "SELECT id FROM t WHERE (SELECT max(y) FROM s) NOT IN \
     (SELECT q.y FROM u AS q WHERE q.k = t.k)",
    "SELECT id FROM t WHERE CAST(k AS DOUBLE) NOT IN \
     (SELECT CAST(q.k AS DOUBLE) FROM u AS q WHERE q.y > t.v)",
    "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM u AS q WHERE q.y > t.v GROUP BY q.k)",
    "SELECT id FROM t WHERE k NOT IN (SELECT DISTINCT q.k FROM u AS q WHERE q.y > t.v)",
    "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM u AS q WHERE q.y > t.v \
     AND q.k IN (SELECT s.k FROM s))",
    "SELECT t.id FROM t JOIN t2 ON t.id = t2.id \
     AND t.k NOT IN (SELECT q.k FROM u AS q WHERE q.y > t.v)",
];

const F5_REFUSED: [&str; 11] = [
    "SELECT id FROM t WHERE k NOT IN (SELECT x FROM u) OR v > 100",
    "SELECT id FROM t WHERE CASE WHEN k NOT IN (SELECT x FROM u) THEN true ELSE false END",
    "SELECT id FROM t WHERE NOT (k IN (SELECT x FROM s)) OR v > 100",
    "SELECT id, k NOT IN (SELECT x FROM u) AS m FROM t",
    "SELECT sum(CASE WHEN k NOT IN (SELECT x FROM s) THEN 1 ELSE 0 END) AS c FROM t",
    "SELECT t.id, t2.id AS j FROM t LEFT JOIN t2 ON t.id = t2.id \
     AND t.k NOT IN (SELECT x FROM u)",
    "SELECT id FROM t WHERE k NOT IN (SELECT x FROM src) OR v > 100",
    "SELECT id FROM tgt WHERE k NOT IN (SELECT x FROM u) OR v > 100",
    "SELECT id FROM tgt WHERE CAST(k AS BIGINT) NOT IN (SELECT x FROM src) OR v > 100",
    "SELECT tgt.id FROM tgt LEFT JOIN src ON tgt.k = src.x \
     WHERE src.x NOT IN (SELECT x FROM src) OR tgt.v > 100",
    "SELECT k FROM t GROUP BY k HAVING k NOT IN (SELECT x FROM u) OR count(*) > 5",
];

const F5_SPARK_READS: [(&str, &[i32]); 8] = [
    (
        "SELECT id FROM t WHERE NOT (k NOT IN (SELECT x FROM u))",
        &[1, 2],
    ),
    (
        "SELECT id FROM tgt WHERE k NOT IN (SELECT x FROM src) OR v > 100",
        &[4],
    ),
    (
        "SELECT id FROM tgt WHERE CASE WHEN k NOT IN (SELECT x FROM src) \
         THEN true ELSE false END",
        &[4],
    ),
    (
        "SELECT id FROM t WHERE CASE WHEN k IN (SELECT x FROM u) THEN false ELSE true END",
        &[3, 4],
    ),
    (
        "SELECT id FROM t WHERE k IN (SELECT x FROM u) OR v > 35",
        &[1, 2, 4],
    ),
    (
        "SELECT t.id FROM t JOIN t2 ON t.id = t2.id AND t.k NOT IN (SELECT x FROM u)",
        &[4],
    ),
    (
        "SELECT t.id FROM t JOIN t2 ON t.id = t2.id AND t.k NOT IN (SELECT x FROM s)",
        &[],
    ),
    ("SELECT id FROM t WHERE k NOT IN (SELECT x FROM s)", &[]),
];

fn ints(values: &[Option<i32>]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

fn batch(fields: Vec<Field>, columns: Vec<ArrayRef>) -> RecordBatch {
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("batch")
}

fn int_fields(names: &[&str], nullable: bool) -> Vec<Field> {
    names
        .iter()
        .map(|name| Field::new(*name, DataType::Int32, nullable))
        .collect()
}

fn decimals(values: &[Option<i128>], precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values.to_vec())
            .with_precision_and_scale(precision, scale)
            .expect("decimal"),
    )
}

fn register(session: &ReparkSession, name: &str, rows: RecordBatch) {
    session
        .context()
        .register_batch(name, rows)
        .expect("register table");
}

fn f3_session() -> ReparkSession {
    let session = ReparkSession::new().expect("session");
    let t = batch(
        int_fields(&["id", "k", "v"], true),
        vec![
            ints(&[Some(1), Some(2), Some(3), Some(4), Some(5), Some(6)]),
            ints(&[Some(1), Some(2), None, Some(4), Some(5), Some(-1)]),
            ints(&[Some(10), Some(20), Some(30), Some(40), Some(50), Some(60)]),
        ],
    );
    register(&session, "t", t);
    let s = batch(
        int_fields(&["k", "y"], true),
        vec![
            ints(&[Some(1), Some(2), Some(5)]),
            ints(&[Some(10), Some(25), Some(60)]),
        ],
    );
    register(&session, "s", s);
    let u = batch(
        int_fields(&["k", "y"], true),
        vec![
            ints(&[Some(1), None, Some(4)]),
            ints(&[Some(15), Some(35), Some(100)]),
        ],
    );
    register(&session, "u", u);
    let t2 = batch(
        int_fields(&["id", "k"], true),
        vec![ints(&[Some(99), Some(4)]), ints(&[Some(99), Some(0)])],
    );
    register(&session, "t2", t2);
    let t3 = batch(
        vec![
            Field::new("k", DataType::Int64, true),
            Field::new("y", DataType::Int32, true),
        ],
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, Some(4)])),
            ints(&[Some(15), Some(35), Some(100)]),
        ],
    );
    register(&session, "t3", t3);
    let src = batch(
        vec![
            Field::new("k", DataType::Decimal128(10, 2), true),
            Field::new("y", DataType::Int32, true),
        ],
        vec![
            decimals(&[Some(100), None, Some(450)], 10, 2),
            ints(&[Some(15), Some(35), Some(100)]),
        ],
    );
    register(&session, "src", src);
    let tgt = batch(
        vec![
            Field::new("id", DataType::Int32, true),
            Field::new("k", DataType::Decimal128(5, 1), true),
            Field::new("v", DataType::Int32, true),
        ],
        vec![
            ints(&[Some(1), Some(2), Some(3), Some(4)]),
            decimals(&[Some(10), Some(45), None, Some(20)], 5, 1),
            ints(&[Some(10), Some(20), Some(30), Some(110)]),
        ],
    );
    register(&session, "tgt", tgt);
    session
}

fn f5_session() -> ReparkSession {
    let session = ReparkSession::new().expect("session");
    let t = batch(
        int_fields(&["id", "k", "v"], true),
        vec![
            ints(&[Some(1), Some(2), Some(3), Some(4)]),
            ints(&[Some(1), Some(2), None, Some(4)]),
            ints(&[Some(10), Some(20), Some(30), Some(40)]),
        ],
    );
    register(&session, "t", t);
    register(
        &session,
        "s",
        batch(int_fields(&["x"], true), vec![ints(&[Some(1), None])]),
    );
    register(
        &session,
        "u",
        batch(int_fields(&["x"], true), vec![ints(&[Some(1), Some(2)])]),
    );
    register(
        &session,
        "t2",
        batch(
            int_fields(&["id"], true),
            vec![ints(&[Some(1), Some(2), Some(3), Some(4)])],
        ),
    );
    register(
        &session,
        "src",
        batch(int_fields(&["x"], false), vec![ints(&[Some(1), Some(2)])]),
    );
    let tgt = batch(
        int_fields(&["id", "k", "v"], false),
        vec![
            ints(&[Some(1), Some(2), Some(4)]),
            ints(&[Some(1), Some(2), Some(4)]),
            ints(&[Some(10), Some(20), Some(40)]),
        ],
    );
    register(&session, "tgt", tgt);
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

async fn ids(session: &ReparkSession, sql: &str) -> Vec<i32> {
    let batches = rows(session, sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32 column");
            column
                .iter()
                .map(|value| value.expect("non-null id"))
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort_unstable();
    ids
}

async fn refusal(session: &ReparkSession, sql: &str) -> String {
    match rows(session, sql).await {
        Ok(batches) => panic!("{sql}: answered {batches:?}"),
        Err(error) => error.to_string(),
    }
}

#[tokio::test]
async fn every_correlated_not_in_the_rule_rewrites_reads_sparks_rows() {
    let session = f3_session();
    for (sql, spark) in F3_SPARK_READS {
        assert_eq!(ids(&session, sql).await, spark, "{sql}");
    }
}

#[tokio::test]
async fn a_correlated_not_in_in_a_having_reads_sparks_null_key() {
    let session = f3_session();
    let sql = "SELECT k FROM t GROUP BY k HAVING k NOT IN (SELECT q.k FROM u AS q WHERE q.y > t.k)";
    let batches = rows(&session, sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let keys: Vec<Option<i32>> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32 column");
            column.iter().collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(keys, vec![None], "{sql}");
}

#[tokio::test]
async fn a_correlated_not_in_the_rule_cannot_rewrite_is_refused_and_names_the_card() {
    let session = f3_session();
    for sql in F3_REFUSED {
        let error = refusal(&session, sql).await;
        assert!(error.contains(CORRELATED_CARD), "{sql}: {error}");
    }
}

#[tokio::test]
async fn a_not_in_over_a_correlated_aggregate_keeps_the_eoa1_refusal() {
    let session = f3_session();
    let sql = "SELECT id FROM t WHERE k NOT IN (SELECT max(q.k) FROM u AS q WHERE q.y > t.v)";
    let error = refusal(&session, sql).await;
    assert!(error.contains(EOA1_CARD), "{sql}: {error}");
    assert!(!error.contains(CORRELATED_CARD), "{sql}: {error}");
}

#[tokio::test]
async fn the_rule_rewrites_a_correlated_top_level_not_in_to_a_null_aware_not_exists() {
    let session = f3_session();
    let optimizer = Optimizer::with_rules(vec![Arc::new(ReparkNotInSubquery)]);
    let sql = format!("SELECT id FROM t WHERE k NOT IN ({NULL_SET})");
    let plan = session
        .sql(&sql)
        .await
        .expect("plan")
        .logical_plan()
        .clone();
    let after = format!(
        "{}",
        optimizer
            .optimize(plan, &OptimizerContext::new(), |_, _| {})
            .expect("optimize")
    );
    assert!(after.contains("NOT EXISTS"), "{after}");
    assert!(!after.contains("NOT IN"), "{after}");
    assert!(after.contains("IS NULL"), "{after}");
}

#[tokio::test]
async fn the_rule_returns_an_uncorrelated_or_positive_subquery_unchanged() {
    let session = f5_session();
    let optimizer = Optimizer::with_rules(vec![Arc::new(ReparkNotInSubquery)]);
    for sql in [
        "SELECT id FROM t WHERE k NOT IN (SELECT x FROM s)",
        "SELECT id FROM t WHERE NOT (k IN (SELECT x FROM s))",
        "SELECT id FROM t WHERE k IN (SELECT x FROM u) OR v > 35",
        "SELECT id FROM tgt WHERE k NOT IN (SELECT x FROM src) OR v > 100",
        "SELECT t.id FROM t JOIN t2 ON t.id = t2.id AND t.k NOT IN (SELECT x FROM u)",
    ] {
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

#[tokio::test]
async fn a_nested_not_in_with_a_nullable_side_is_refused_and_names_the_card() {
    let session = f5_session();
    for sql in F5_REFUSED {
        let error = refusal(&session, sql).await;
        assert!(error.contains(NESTED_CARD), "{sql}: {error}");
    }
}

#[tokio::test]
async fn not_null_nested_not_in_positive_in_and_inner_join_conditions_read_sparks_rows() {
    let session = f5_session();
    for (sql, spark) in F5_SPARK_READS {
        assert_eq!(ids(&session, sql).await, spark, "{sql}");
    }
}

#[tokio::test]
async fn a_select_list_not_in_over_not_null_columns_is_left_to_todays_plan() {
    let session = f5_session();
    let sql = "SELECT id, k NOT IN (SELECT x FROM src) AS m FROM tgt";
    if let Ok(batches) = rows(&session, sql).await {
        let flags: Vec<bool> = batches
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
            .collect();
        assert_eq!(flags, vec![false, false, true], "{sql}");
    } else {
        let error = refusal(&session, sql).await;
        assert!(!error.contains(NESTED_CARD), "{sql}: {error}");
    }
}

#[test]
fn the_rule_runs_right_before_the_eoa1_rule_and_decorrelation() {
    let names: Vec<String> = f5_session()
        .context()
        .state()
        .optimizers()
        .iter()
        .map(|rule| rule.name().to_string())
        .collect();
    let rule = names
        .iter()
        .position(|name| name == "repark_not_in_subquery")
        .expect("the rule is installed");
    assert_eq!(
        names[rule + 1],
        "repark_ungrouped_subquery_predicate",
        "{names:?}"
    );
    assert_eq!(
        names[rule + 2],
        "decorrelate_predicate_subquery",
        "{names:?}"
    );
}
