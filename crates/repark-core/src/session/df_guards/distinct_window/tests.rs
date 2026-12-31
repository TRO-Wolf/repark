use std::sync::Arc;

use datafusion::arrow::array::{Date32Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::error::DataFusionError;

use crate::ReparkSession;

const V: [Option<i64>; 12] = [
    Some(1),
    None,
    None,
    Some(2),
    Some(2),
    None,
    Some(3),
    None,
    Some(5),
    Some(5),
    None,
    Some(2),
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
        Field::new("dt", DataType::Date32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(1..=12)),
            Arc::new(Int64Array::from_iter_values((1..=12).map(|i| i % 2))),
            Arc::new(Int64Array::from(vec![1, 1, 2, 3, 3, 3, 5, 6, 6, 8, 9, 9])),
            Arc::new(Int64Array::from(V.to_vec())),
            Arc::new(Int64Array::from(W.to_vec())),
            Arc::new(Date32Array::from(vec![
                19_724, 19_724, 19_725, 19_726, 19_726, 19_726, 19_728, 19_729, 19_729, 19_731,
                19_732, 19_732,
            ])),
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
        let expected = if function == "sum" { "11" } else { "1" };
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
                "1|1", "2|1", "3|0", "4|1", "5|1", "6|1", "7|1", "8|1", "9|1", "10|1", "11|1",
                "12|1",
            ],
        ),
        (
            "max(DISTINCT v)",
            [
                "1|1", "2|1", "3|", "4|2", "5|2", "6|2", "7|3", "8|3", "9|5", "10|5", "11|5",
                "12|2",
            ],
        ),
        (
            "avg(DISTINCT v)",
            [
                "1|1.0", "2|1.0", "3|", "4|2.0", "5|2.0", "6|2.0", "7|3.0", "8|3.0", "9|5.0",
                "10|5.0", "11|5.0", "12|2.0",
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
        ("SELECT sum(DISTINCT v) AS r FROM t", vec!["11"]),
        (
            "SELECT g, sum(DISTINCT v) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|7", "1|11"],
        ),
        (
            "SELECT g, count(DISTINCT v) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|2", "1|4"],
        ),
        (
            "SELECT g, regr_count(DISTINCT v, w) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|3", "1|4"],
        ),
        (
            "SELECT g, sum(count(DISTINCT v)) OVER (ORDER BY g) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|2", "1|6"],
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

#[tokio::test]
async fn percentile_cont_and_quantile_cont_with_distinct_refuse_on_every_frame_but_the_whole_partition()
 {
    let session = session();
    let calls = [
        ("percentile_cont", "percentile_cont(DISTINCT v, 0.5)"),
        ("quantile_cont", "quantile_cont(DISTINCT v, 0.25)"),
        (
            "percentile_cont",
            "percentile_cont(DISTINCT v, 0.5) FILTER (WHERE w > 1)",
        ),
    ];
    for (written, call) in calls {
        for frame in NOT_WHOLE {
            for partition in ["", "PARTITION BY g "] {
                let sql = format!("SELECT i, {call} OVER ({partition}{frame}) AS r FROM t");
                let message = refused(&session, &sql).await;
                let unit = frame.split_whitespace().nth(3).expect("frame unit");
                assert!(
                    message
                        .starts_with(&format!("{written}(DISTINCT ...) OVER (... {unit} BETWEEN"))
                        && message.contains("its moving DISTINCT state answers wrong values"),
                    "{sql}: {message}"
                );
            }
        }
        let whole = format!(
            "SELECT i, {call} OVER (PARTITION BY g ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING \
             AND UNBOUNDED FOLLOWING) AS r FROM t"
        );
        let frame = session
            .sql(&whole)
            .await
            .expect("the whole partition plans");
        assert!(
            frame.create_physical_plan().await.is_ok(),
            "{whole}: the guard must let the whole partition through"
        );
    }
}

#[tokio::test]
async fn max_with_distinct_and_filter_refuses_on_every_frame_but_the_whole_partition() {
    let session = session();
    for frame in NOT_WHOLE {
        for partition in ["", "PARTITION BY g "] {
            let sql = format!(
                "SELECT i, max(DISTINCT v) FILTER (WHERE w > 1) OVER ({partition}{frame}) AS r FROM t"
            );
            let message = refused(&session, &sql).await;
            assert!(
                message.starts_with("max(DISTINCT ...) OVER (...")
                    && message.contains("keeps a value that FILTER excludes"),
                "{sql}: {message}"
            );
        }
    }
    let whole = "SELECT g, max(DISTINCT v) FILTER (WHERE w > 1) OVER (PARTITION BY g ORDER BY i \
                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS r FROM t ORDER BY i";
    let rows = answered(&session, whole).await;
    assert_eq!(
        rows,
        [
            "1|3", "0|5", "1|3", "0|5", "1|3", "0|5", "1|3", "0|5", "1|3", "0|5", "1|3", "0|5"
        ],
        "{whole}"
    );
    let unfiltered = answered(
        &session,
        &format!("SELECT i, max(DISTINCT v) OVER ({MOVING}) AS r FROM t ORDER BY i"),
    )
    .await;
    assert_eq!(unfiltered.len(), 12, "{unfiltered:?}");
}

#[tokio::test]
async fn the_refusal_names_the_function_as_written_and_its_offset_as_written() {
    let session = session();
    let cases = [
        (
            "SELECT i, covar(DISTINCT v, w) OVER (PARTITION BY g) AS r FROM t",
            "covar(DISTINCT ...) OVER (... ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED \
             FOLLOWING) is refused",
        ),
        (
            "SELECT i, covar_samp(DISTINCT v, w) OVER (PARTITION BY g) AS r FROM t",
            "covar_samp(DISTINCT ...) OVER (... ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED \
             FOLLOWING) is refused",
        ),
        (
            "SELECT i, quantile_cont(DISTINCT v, 0.25) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING \
             AND 1 FOLLOWING) FROM t",
            "quantile_cont(DISTINCT ...) OVER (... ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) is \
             refused",
        ),
        (
            "SELECT i, sum(DISTINCT v) OVER (PARTITION BY g ORDER BY dt RANGE BETWEEN INTERVAL \
             '2' DAY PRECEDING AND CURRENT ROW) AS r FROM t",
            "sum(DISTINCT ...) OVER (... RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND CURRENT \
             ROW) is refused",
        ),
        (
            "SELECT i, sum(DISTINCT v) OVER (ORDER BY o RANGE BETWEEN 2 PRECEDING AND 1 \
             PRECEDING) AS r FROM t",
            "sum(DISTINCT ...) OVER (... RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) is refused",
        ),
    ];
    for (sql, head) in cases {
        let message = refused(&session, sql).await;
        assert!(message.starts_with(head), "{sql}: {message}");
    }
}

#[test]
fn an_interval_offset_prints_as_sql_writes_it() {
    let cases = [
        ((0, 2, 0), "INTERVAL '2' DAY"),
        ((3, 0, 0), "INTERVAL '3' MONTH"),
        ((24, 0, 0), "INTERVAL '2' YEAR"),
        ((0, 0, 7_200_000_000_000), "INTERVAL '2' HOUR"),
        ((0, 0, 90_000_000_000), "INTERVAL '90' SECOND"),
        ((0, 0, 1_500_000_000), "INTERVAL '1.5' SECOND"),
        ((1, 2, 0), "INTERVAL '1 MONTH 2 DAY'"),
        ((0, 0, 0), "INTERVAL '0' DAY"),
    ];
    for ((months, days, nanos), written) in cases {
        assert_eq!(super::interval_text(months, days, nanos), written);
    }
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

#[tokio::test]
async fn a_filter_that_is_not_boolean_refuses_by_name_before_any_distinct_window() {
    let session = session();
    for (predicate, shown, found) in [
        ("NULL", "NULL", "Null"),
        ("1", "Int64(1)", "Int64"),
        ("'x'", "Utf8(\"x\")", "Utf8"),
        ("v", "t.v", "Int64"),
        ("dt", "t.dt", "Date32"),
        ("v + 1", "t.v + Int64(1)", "Int64"),
    ] {
        for (call, sql) in [
            (
                "sum",
                format!("SELECT sum(v) FILTER (WHERE {predicate}) AS r FROM t"),
            ),
            (
                "count",
                format!("SELECT g, count(*) FILTER (WHERE {predicate}) AS r FROM t GROUP BY g"),
            ),
            (
                "count",
                format!(
                    "SELECT g, count(DISTINCT v) FILTER (WHERE {predicate}) AS r FROM t GROUP BY g"
                ),
            ),
            (
                "sum",
                format!(
                    "SELECT i, sum(v) FILTER (WHERE {predicate}) OVER (PARTITION BY g) AS r FROM t"
                ),
            ),
            (
                "sum",
                format!(
                    "SELECT i, sum(DISTINCT v) FILTER (WHERE {predicate}) OVER ({MOVING}) AS r \
                     FROM t"
                ),
            ),
            (
                "sum",
                format!(
                    "SELECT i, min(DISTINCT v) OVER ({MOVING}) AS q, sum(v) FILTER (WHERE \
                     {predicate}) OVER ({MOVING}) AS r FROM t"
                ),
            ),
        ] {
            let message = match outcome(&session, &sql).await {
                Outcome::Failed(message) => message,
                Outcome::Rows(rows) => panic!("{sql}: expected a refusal, got rows {rows:?}"),
                Outcome::Refused(message) => {
                    panic!("{sql}: expected the FILTER refusal, got {message}")
                }
            };
            assert!(
                message.ends_with(&format!(
                    "{call}(...) FILTER (WHERE {shown}) is refused: the FILTER predicate is \
                     {found}, and an aggregate FILTER takes a BOOLEAN predicate"
                )),
                "{sql}: {message}"
            );
        }
    }
    for (sql, expected) in [
        ("SELECT sum(v) FILTER (WHERE v > 1) AS r FROM t", vec!["19"]),
        (
            "SELECT count(*) FILTER (WHERE CAST(NULL AS BOOLEAN)) AS r FROM t",
            vec!["0"],
        ),
        (
            "SELECT g, sum(v) FILTER (WHERE v > 1) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|9", "1|10"],
        ),
    ] {
        assert_eq!(answered(&session, sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn a_growing_frame_is_refused_for_what_is_true_of_it() {
    let session = session();
    let growing = "ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
    for (call, reason) in [
        (
            "sum(DISTINCT v)",
            "a growing frame is evaluated in reverse, as a frame that rows leave, when its input \
             arrives in the opposite order, and there its moving DISTINCT state answers wrong \
             values; over the whole partition it answers",
        ),
        (
            "max(DISTINCT v) FILTER (WHERE v > 1)",
            "a growing frame is evaluated in reverse, as a frame that rows leave, when its input \
             arrives in the opposite order, and there its moving state keeps a value that FILTER \
             excludes once no row of the frame passes the filter; over the whole partition it \
             answers",
        ),
    ] {
        let sql = format!("SELECT i, {call} OVER ({growing}) AS r FROM t");
        let message = refused(&session, &sql).await;
        let name = call.split('(').next().unwrap_or_default();
        assert_eq!(
            message,
            format!(
                "{name}(DISTINCT ...) OVER (... ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
                 is refused: {reason}"
            ),
            "{sql}"
        );
    }
    let shrinking = refused(
        &session,
        "SELECT i, sum(DISTINCT v) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED \
         FOLLOWING) AS r FROM t",
    )
    .await;
    assert!(
        shrinking.ends_with(
            "is refused: its moving DISTINCT state answers wrong values as rows leave the frame; \
             over the whole partition it answers"
        ),
        "{shrinking}"
    );
}
