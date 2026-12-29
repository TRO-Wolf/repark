use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::error::DataFusionError;

use crate::ReparkSession;

const V: [Option<i64>; 12] = [
    Some(1),
    None,
    None,
    Some(2),
    None,
    None,
    Some(3),
    None,
    Some(5),
    Some(6),
    None,
    Some(4),
];

const W: [Option<i64>; 12] = [
    Some(3),
    None,
    None,
    Some(1),
    Some(2),
    None,
    Some(4),
    None,
    Some(0),
    Some(3),
    None,
    Some(2),
];

const MOVING: &str = "ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";

const NOT_WHOLE: [&str; 5] = [
    "ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
    "ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
    "ORDER BY i ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING",
    "ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
    "ORDER BY o GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW",
];

enum Outcome {
    Rows(Vec<String>),
    Refused(String),
    Failed(String),
}

fn session() -> ReparkSession {
    let session = ReparkSession::builder().build().expect("core session");
    let schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int64, false),
        Field::new("g", DataType::Int64, false),
        Field::new("o", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
        Field::new("w", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(1..=12)),
            Arc::new(Int64Array::from_iter_values((1..=12).map(|i| i % 2))),
            Arc::new(Int64Array::from(vec![1, 1, 2, 3, 3, 3, 5, 6, 6, 8, 9, 9])),
            Arc::new(Int64Array::from(V.to_vec())),
            Arc::new(Int64Array::from(W.to_vec())),
        ],
    )
    .expect("fixture batch");
    session
        .context()
        .register_batch("t", batch)
        .expect("register t");
    session
}

fn refusal(error: DataFusionError) -> Outcome {
    let root = match error.find_root() {
        DataFusionError::NotImplemented(message) => Some(message.clone()),
        _ => None,
    };
    match (root, crate::engine_err(error)) {
        (Some(message), repark_common::Error::NotImplemented(shown))
            if shown == format!("This feature is not implemented: {message}") =>
        {
            Outcome::Refused(message)
        }
        (_, other) => Outcome::Failed(other.to_string()),
    }
}

async fn outcome(session: &ReparkSession, sql: &str) -> Outcome {
    let frame = match session.sql(sql).await {
        Ok(frame) => frame,
        Err(error) => return Outcome::Failed(error.to_string()),
    };
    let batches = match frame.collect().await {
        Ok(batches) => batches,
        Err(error) => return refusal(error),
    };
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| {
                    datafusion::arrow::util::display::array_value_to_string(column, row)
                        .expect("display")
                })
                .collect();
            rows.push(cells.join("|"));
        }
    }
    Outcome::Rows(rows)
}

async fn refused(session: &ReparkSession, sql: &str) -> String {
    match outcome(session, sql).await {
        Outcome::Refused(message) => message,
        Outcome::Rows(rows) => panic!("{sql}: expected a refusal by name, got rows {rows:?}"),
        Outcome::Failed(error) => panic!("{sql}: expected a refusal by name, got {error}"),
    }
}

async fn answered(session: &ReparkSession, sql: &str) -> Vec<String> {
    match outcome(session, sql).await {
        Outcome::Rows(rows) => rows,
        Outcome::Refused(message) => panic!("{sql}: expected rows, got the refusal {message}"),
        Outcome::Failed(error) => panic!("{sql}: expected rows, got {error}"),
    }
}

#[tokio::test]
async fn sum_and_min_with_distinct_refuse_on_every_frame_but_the_whole_partition() {
    let session = session();
    for function in ["sum", "min"] {
        for frame in NOT_WHOLE {
            for partition in ["", "PARTITION BY g "] {
                let sql = format!(
                    "SELECT i, {function}(DISTINCT v) OVER ({partition}{frame}) AS r FROM t"
                );
                let message = refused(&session, &sql).await;
                let unit = frame.split_whitespace().nth(3).expect("frame unit");
                assert!(
                    message.starts_with(&format!(
                        "{function}(DISTINCT ...) OVER (... {unit} BETWEEN"
                    )) && message.contains("its moving DISTINCT state answers wrong values"),
                    "{sql}: {message}"
                );
            }
        }
        let whole = format!(
            "SELECT i, {function}(DISTINCT v) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING \
             AND UNBOUNDED FOLLOWING) AS r FROM t ORDER BY i"
        );
        let expected = if function == "sum" { "21" } else { "1" };
        let rows = answered(&session, &whole).await;
        assert!(
            rows.len() == 12
                && rows
                    .iter()
                    .all(|row| row.ends_with(&format!("|{expected}"))),
            "{whole}: {rows:?}"
        );
    }
}

#[tokio::test]
async fn the_refusal_names_the_function_and_the_frame() {
    let session = session();
    let message = refused(
        &session,
        &format!("SELECT i, sum(DISTINCT v) OVER ({MOVING}) AS r FROM t"),
    )
    .await;
    assert_eq!(
        message,
        "sum(DISTINCT ...) OVER (... ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) is refused: its \
         moving DISTINCT state answers wrong values as rows leave the frame; over the whole \
         partition it answers"
    );
}

#[tokio::test]
async fn a_growing_frame_the_planner_reverses_into_a_sliding_one_refuses() {
    let session = session();
    let sql = "SELECT i, sum(DISTINCT v) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND \
               CURRENT ROW) AS r FROM (SELECT i, v FROM t ORDER BY i DESC LIMIT 100) AS sd ORDER BY i";
    let message = refused(&session, sql).await;
    assert!(
        message.contains("ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"),
        "{message}"
    );
}

#[tokio::test]
async fn count_with_two_distinct_arguments_refuses_on_a_moving_frame() {
    let session = session();
    for frame in NOT_WHOLE {
        let sql = format!("SELECT i, count(DISTINCT v, w) OVER ({frame}) AS r FROM t");
        let message = refused(&session, &sql).await;
        assert!(
            message.starts_with("count(DISTINCT ...)"),
            "{sql}: {message}"
        );
    }
}

#[tokio::test]
async fn functions_that_ignore_distinct_refuse_on_every_frame() {
    let session = session();
    let calls = [
        "covar_pop(DISTINCT v, w)",
        "covar_samp(DISTINCT v, w)",
        "corr(DISTINCT v, w)",
        "regr_count(DISTINCT v, w)",
        "regr_slope(DISTINCT v, w)",
        "nth_value(DISTINCT v, 2)",
        "approx_percentile_cont(DISTINCT v, 0.5)",
    ];
    for call in calls {
        for frame in ["PARTITION BY g", MOVING] {
            let sql = format!("SELECT i, {call} OVER ({frame}) AS r FROM t");
            let message = refused(&session, &sql).await;
            assert!(message.contains("ignores DISTINCT"), "{sql}: {message}");
        }
    }
}

#[tokio::test]
async fn a_right_pair_keeps_answering_while_its_wrong_twin_refuses() {
    let session = session();
    let wrong = refused(
        &session,
        &format!("SELECT i, sum(DISTINCT v) OVER ({MOVING}) AS r FROM t ORDER BY i"),
    )
    .await;
    assert!(wrong.starts_with("sum(DISTINCT ...)"), "{wrong}");
    let cases = [
        (
            "count(DISTINCT v)",
            [
                "1|1", "2|1", "3|0", "4|1", "5|1", "6|0", "7|1", "8|1", "9|1", "10|2", "11|1",
                "12|1",
            ],
        ),
        (
            "max(DISTINCT v)",
            [
                "1|1", "2|1", "3|", "4|2", "5|2", "6|", "7|3", "8|3", "9|5", "10|6", "11|6", "12|4",
            ],
        ),
        (
            "avg(DISTINCT v)",
            [
                "1|1.0", "2|1.0", "3|", "4|2.0", "5|2.0", "6|", "7|3.0", "8|3.0", "9|5.0",
                "10|5.5", "11|6.0", "12|4.0",
            ],
        ),
    ];
    for (call, expected) in cases {
        let sql = format!("SELECT i, {call} OVER ({MOVING}) AS r FROM t ORDER BY i");
        assert_eq!(answered(&session, &sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn a_distinct_aggregate_outside_a_window_and_a_window_without_distinct_are_untouched() {
    let session = session();
    let wrong = refused(
        &session,
        &format!("SELECT i, min(DISTINCT v) OVER ({MOVING}) AS r FROM t ORDER BY i"),
    )
    .await;
    assert!(wrong.starts_with("min(DISTINCT ...)"), "{wrong}");
    let kept = [
        ("SELECT sum(DISTINCT v) AS r FROM t", vec!["21"]),
        (
            "SELECT g, sum(DISTINCT v) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|12", "1|9"],
        ),
        (
            "SELECT g, regr_count(DISTINCT v, w) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|3", "1|3"],
        ),
        (
            "SELECT g, sum(count(DISTINCT v)) OVER (ORDER BY g) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|3", "1|6"],
        ),
    ];
    for (sql, expected) in kept {
        assert_eq!(answered(&session, sql).await, expected, "{sql}");
    }
    let plain = answered(
        &session,
        &format!("SELECT i, min(v) OVER ({MOVING}) AS r FROM t ORDER BY i"),
    )
    .await;
    assert_eq!(plain.len(), 12, "{plain:?}");
}

#[test]
fn the_guard_sits_right_before_the_sliding_rescan() {
    let session = session();
    let state = session.context().state();
    let names: Vec<&str> = state
        .analyzer()
        .rules
        .iter()
        .map(|rule| rule.name())
        .collect();
    let guard = names
        .iter()
        .position(|name| *name == "distinct_window_guard")
        .unwrap_or_else(|| panic!("distinct_window_guard missing from {names:?}"));
    assert_eq!(
        names.get(guard + 1),
        Some(&"sliding_frame_rescan"),
        "{names:?}"
    );
}
