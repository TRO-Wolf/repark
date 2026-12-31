use std::sync::Arc;

use datafusion::arrow::array::{BooleanArray, Date32Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use repark_core::{ReparkSession, SqlDialect};

use crate::dialect::SparkDialect;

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

const FRAMES: [&str; 6] = [
    "ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
    "ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
    "ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
    "ORDER BY i ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING",
    "ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
    "ORDER BY o GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW",
];

const MOVING: &str = "ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";

fn session() -> ReparkSession {
    let session = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect) as Arc<dyn SqlDialect>)
        .with_extension(Arc::new(crate::SparkExtension))
        .build()
        .expect("session build");
    let schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int64, false),
        Field::new("g", DataType::Int64, false),
        Field::new("o", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
        Field::new("fl", DataType::Boolean, false),
        Field::new("dt", DataType::Date32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(1..=12)),
            Arc::new(Int64Array::from_iter_values((1..=12).map(|i| i % 2))),
            Arc::new(Int64Array::from(vec![1, 1, 2, 3, 3, 3, 5, 6, 6, 8, 9, 9])),
            Arc::new(Int64Array::from(V.to_vec())),
            Arc::new(BooleanArray::from(vec![
                true, false, false, true, true, false, false, true, true, true, false, false,
            ])),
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

async fn outcome(session: &ReparkSession, sql: &str) -> Result<Vec<String>, String> {
    let frame = session.sql(sql).await.map_err(|error| error.to_string())?;
    let batches = frame
        .collect()
        .await
        .map_err(|error| repark_core::engine_err(error).to_string())?;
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
    Ok(rows)
}

async fn refusal(session: &ReparkSession, sql: &str) -> String {
    match outcome(session, sql).await {
        Ok(rows) => panic!("{sql} answered {rows:?}"),
        Err(error) => error,
    }
}

async fn answer(session: &ReparkSession, sql: &str) -> Vec<String> {
    outcome(session, sql)
        .await
        .unwrap_or_else(|error| panic!("{sql} refused: {error}"))
}

#[tokio::test]
async fn every_distinct_window_aggregate_refuses_by_sparks_class_on_every_frame() {
    let session = session();
    for function in [
        "sum",
        "min",
        "max",
        "count",
        "avg",
        "bit_xor",
        "collect_set",
    ] {
        for frame in FRAMES {
            for partition in ["", "PARTITION BY g "] {
                let sql = format!(
                    "SELECT i, {function}(DISTINCT v) OVER ({partition}{frame}) AS r FROM t"
                );
                let error = refusal(&session, &sql).await;
                assert!(
                    error.starts_with("[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED]")
                        && error.ends_with("SQLSTATE: 0A000"),
                    "{sql}: {error}"
                );
            }
        }
    }
}

#[tokio::test]
async fn the_refusal_names_the_window_as_spark_prints_it_with_offsets_as_written() {
    let session = session();
    let cases = [
        (
            format!("SELECT i, sum(DISTINCT v) OVER ({MOVING}) AS r FROM t"),
            "Distinct window functions are not supported: \"sum(DISTINCT v) OVER (ORDER BY i ASC NULLS FIRST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)\".",
        ),
        (
            "SELECT i, count(DISTINCT v) OVER (PARTITION BY g ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS r FROM t".to_string(),
            "\"count(DISTINCT v) OVER (PARTITION BY g ORDER BY o ASC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)\"",
        ),
        (
            "SELECT i, sum(DISTINCT v) OVER (ORDER BY o RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) AS r FROM t".to_string(),
            "\"sum(DISTINCT v) OVER (ORDER BY o ASC NULLS FIRST RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)\"",
        ),
        (
            "SELECT i, count(DISTINCT v) OVER (PARTITION BY g ORDER BY dt RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND CURRENT ROW) AS r FROM t".to_string(),
            "\"count(DISTINCT v) OVER (PARTITION BY g ORDER BY dt ASC NULLS FIRST RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND CURRENT ROW)\"",
        ),
        (
            "SELECT i, max(DISTINCT v) OVER (PARTITION BY g) AS r FROM t".to_string(),
            "\"max(DISTINCT v) OVER (PARTITION BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)\"",
        ),
        (
            format!("SELECT i, percentile_approx(DISTINCT v, 0.5) OVER ({MOVING}) AS r FROM t"),
            "\"percentile_approx(DISTINCT v, 0.5) OVER (ORDER BY i ASC NULLS FIRST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)\"",
        ),
        (
            format!("SELECT i, approx_count_distinct(DISTINCT v) OVER ({MOVING}) AS r FROM t"),
            "\"approx_count_distinct(DISTINCT v) OVER (ORDER BY i ASC NULLS FIRST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)\"",
        ),
    ];
    for (sql, expected) in cases {
        let error = refusal(&session, &sql).await;
        assert!(error.contains(expected), "{sql}: {error}");
    }
}

#[tokio::test]
async fn filter_ignore_nulls_and_window_functions_with_distinct_refuse_by_sparks_class() {
    let session = session();
    let cases = [
        (
            format!("SELECT i, sum(DISTINCT v) FILTER (WHERE fl) OVER ({MOVING}) AS r FROM t"),
            "Window aggregate function with filter predicate is not supported yet.",
        ),
        (
            format!("SELECT i, sum(DISTINCT v) IGNORE NULLS OVER ({MOVING}) AS r FROM t"),
            "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The function `sum` does not support IGNORE NULLS.",
        ),
        (
            format!("SELECT i, nth_value(DISTINCT v, 2) OVER ({MOVING}) AS r FROM t"),
            "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The function `nth_value` does not support DISTINCT.",
        ),
        (
            "SELECT i, lag(DISTINCT v) OVER (ORDER BY i) AS r FROM t".to_string(),
            "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The function `lag` does not support DISTINCT.",
        ),
        (
            format!("SELECT i, first_value(DISTINCT v) IGNORE NULLS OVER ({MOVING}) AS r FROM t"),
            "[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED]",
        ),
        (
            format!("SELECT i, last_value(DISTINCT v) OVER ({MOVING}) AS r FROM t"),
            "[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED] Distinct window functions are not supported: \"last_value(DISTINCT v)",
        ),
    ];
    for (sql, expected) in cases {
        let error = refusal(&session, &sql).await;
        assert!(error.starts_with(expected), "{sql}: {error}");
    }
    assert_eq!(
        answer(
            &session,
            &format!("SELECT i, nth_value(v, 2) OVER ({MOVING}) AS r FROM t ORDER BY i")
        )
        .await
        .len(),
        12
    );
}

#[tokio::test]
async fn a_distinct_window_nested_in_a_subquery_a_cte_or_a_named_window_refuses() {
    let session = session();
    for sql in [
        format!("SELECT * FROM (SELECT i, sum(DISTINCT v) OVER ({MOVING}) AS r FROM t) s"),
        format!(
            "WITH c AS (SELECT i, count(DISTINCT v) OVER ({MOVING}) AS r FROM t) SELECT * FROM c"
        ),
        format!("SELECT i FROM t WHERE v IN (SELECT max(DISTINCT v) OVER ({MOVING}) FROM t)"),
        format!(
            "SELECT (SELECT max(r) FROM (SELECT min(DISTINCT v) OVER ({MOVING}) AS r FROM t) s) AS m"
        ),
        format!("SELECT i, sum(DISTINCT v) OVER w AS r FROM t WINDOW w AS ({MOVING})"),
        format!("SELECT i, 1 + count(DISTINCT v) OVER ({MOVING}) AS r FROM t"),
        format!("SELECT i FROM t ORDER BY sum(DISTINCT v) OVER ({MOVING}), i"),
    ] {
        let error = refusal(&session, &sql).await;
        assert!(
            error.contains("[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED]"),
            "{sql}: {error}"
        );
    }
}

#[tokio::test]
async fn only_the_distinct_window_refuses_and_its_twins_keep_their_answers() {
    let session = session();
    let refused = refusal(
        &session,
        &format!("SELECT i, count(DISTINCT v) OVER ({MOVING}) AS r FROM t ORDER BY i"),
    )
    .await;
    assert!(
        refused.contains("[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED]"),
        "{refused}"
    );
    let plain = answer(
        &session,
        &format!("SELECT i, sum(v) OVER ({MOVING}) AS r FROM t ORDER BY i"),
    )
    .await;
    assert_eq!(
        plain,
        [
            "1|1", "2|1", "3|", "4|2", "5|4", "6|2", "7|3", "8|3", "9|5", "10|10", "11|5", "12|2"
        ]
    );
    let kept = [
        ("SELECT count(DISTINCT v) AS r FROM t", vec!["4"]),
        (
            "SELECT g, count(DISTINCT v) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|2", "1|4"],
        ),
        (
            "SELECT g, sum(count(DISTINCT v)) OVER (ORDER BY g) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|2", "1|6"],
        ),
        (
            "SELECT DISTINCT g, sum(v) OVER (PARTITION BY g) AS r FROM t ORDER BY g",
            vec!["0|9", "1|11"],
        ),
    ];
    for (sql, expected) in kept {
        assert_eq!(answer(&session, sql).await, expected, "{sql}");
    }
    for sql in [
        format!("SELECT i, approx_count_distinct(v) OVER ({MOVING}) AS r FROM t ORDER BY i"),
        format!("SELECT i, size(collect_set(v) OVER ({MOVING})) AS r FROM t ORDER BY i"),
    ] {
        assert_eq!(
            answer(&session, &sql).await,
            [
                "1|1", "2|1", "3|0", "4|1", "5|1", "6|1", "7|1", "8|1", "9|1", "10|1", "11|1",
                "12|1"
            ],
            "{sql}"
        );
    }
}

#[test]
fn the_rule_sits_after_type_coercion_and_before_the_sliding_rescan() {
    let session = session();
    let state = session.context().state();
    let names: Vec<&str> = state
        .analyzer()
        .rules
        .iter()
        .map(|rule| rule.name())
        .collect();
    let at = |name: &str| {
        names
            .iter()
            .position(|found| *found == name)
            .unwrap_or_else(|| panic!("{name} missing from {names:?}"))
    };
    assert_eq!(
        at("spark_distinct_window"),
        at("type_coercion") + 1,
        "{names:?}"
    );
    assert!(
        at("spark_distinct_window") < at("sliding_frame_rescan"),
        "{names:?}"
    );
}

#[tokio::test]
async fn a_filter_that_is_not_boolean_refuses_by_sparks_class_before_any_distinct_window() {
    let session = session();
    for (predicate, written) in [
        ("NULL", "NULL"),
        ("1", "1"),
        ("0", "0"),
        ("'x'", "x"),
        ("'true'", "true"),
        ("v", "v"),
        ("dt", "dt"),
        ("v + 1", "(v + 1)"),
    ] {
        let expected = format!(
            "[INVALID_AGGREGATE_FILTER.NOT_BOOLEAN] The FILTER expression \"{written}\" in an \
             aggregate function is invalid. Expected a FILTER expression of the BOOLEAN type. \
             SQLSTATE: 42903"
        );
        for sql in [
            format!("SELECT sum(v) FILTER (WHERE {predicate}) AS r FROM t"),
            format!("SELECT g, count(*) FILTER (WHERE {predicate}) AS r FROM t GROUP BY g"),
            format!(
                "SELECT g, max(v) FILTER (WHERE fl) AS m, sum(v) FILTER (WHERE {predicate}) AS r \
                 FROM t GROUP BY g HAVING sum(v) > 0"
            ),
            format!(
                "SELECT g, count(DISTINCT v) FILTER (WHERE {predicate}) AS r FROM t GROUP BY g"
            ),
            format!("SELECT (SELECT sum(v) FILTER (WHERE {predicate}) FROM t) AS r"),
            format!(
                "SELECT i, sum(v) FILTER (WHERE {predicate}) OVER (PARTITION BY g) AS r FROM t"
            ),
            format!("SELECT i, sum(v) FILTER (WHERE {predicate}) OVER ({MOVING}) AS r FROM t"),
            format!(
                "SELECT i, sum(DISTINCT v) FILTER (WHERE {predicate}) OVER ({MOVING}) AS r FROM t"
            ),
            format!(
                "SELECT i, sum(DISTINCT v) OVER ({MOVING}) AS q, sum(v) FILTER (WHERE \
                 {predicate}) OVER ({MOVING}) AS r FROM t"
            ),
        ] {
            assert_eq!(refusal(&session, &sql).await, expected, "{sql}");
        }
    }
    for (sql, expected) in [
        ("SELECT sum(v) FILTER (WHERE fl) AS r FROM t", vec!["15"]),
        (
            "SELECT count(*) FILTER (WHERE CAST(NULL AS BOOLEAN)) AS r FROM t",
            vec!["0"],
        ),
        (
            "SELECT g, sum(v) FILTER (WHERE v > 1) AS r FROM t GROUP BY g ORDER BY g",
            vec!["0|9", "1|10"],
        ),
    ] {
        assert_eq!(answer(&session, sql).await, expected, "{sql}");
    }
}

fn filter_refusal(condition: &str, written: &str) -> String {
    let expected = if condition == "NON_DETERMINISTIC" {
        "a deterministic FILTER expression"
    } else {
        "a FILTER expression of the BOOLEAN type"
    };
    format!(
        "[INVALID_AGGREGATE_FILTER.{condition}] The FILTER expression \"{written}\" in an \
         aggregate function is invalid. Expected {expected}. SQLSTATE: 42903"
    )
}

#[tokio::test]
async fn a_filter_refusal_names_the_predicate_spark_names_as_spark_writes_it() {
    let session = session();
    for (predicate, written) in [
        ("CAST(v AS STRING)", "CAST(v AS STRING)"),
        ("CAST(1.5 AS DOUBLE)", "CAST(1.5 AS DOUBLE)"),
        ("DATE'2024-01-01'", "DATE '2024-01-01'"),
        (
            "CASE WHEN t.v > 4 THEN 1 ELSE 0 END",
            "CASE WHEN (v > 4) THEN 1 ELSE 0 END",
        ),
        ("max(v)", "max(v)"),
    ] {
        for sql in [
            format!("SELECT sum(v) FILTER (WHERE {predicate}) AS r FROM t"),
            format!("SELECT g, count(v) FILTER (WHERE {predicate}) AS r FROM t GROUP BY g"),
        ] {
            assert_eq!(
                refusal(&session, &sql).await,
                filter_refusal("NOT_BOOLEAN", written),
                "{sql}"
            );
        }
    }
    for (sql, condition, written) in [
        (
            "SELECT sum(v) FILTER (WHERE st.x) AS r FROM (SELECT v, named_struct('x', i) AS st \
             FROM t) q",
            "NOT_BOOLEAN",
            "st.x",
        ),
        (
            "SELECT sum(r) FILTER (WHERE 1) AS a FROM (SELECT g, sum(v) FILTER (WHERE 'x') AS r \
             FROM t GROUP BY g) q",
            "NOT_BOOLEAN",
            "x",
        ),
        (
            "SELECT g, sum(v) FILTER (WHERE 'x') AS r, count(g) FILTER (WHERE 1) OVER () AS c \
             FROM t GROUP BY g",
            "NOT_BOOLEAN",
            "x",
        ),
        (
            "SELECT (SELECT sum(v) FILTER (WHERE 'x') FROM t) AS a, sum(v) FILTER (WHERE 1) AS b \
             FROM t",
            "NOT_BOOLEAN",
            "1",
        ),
        (
            "SELECT sum(v) FILTER (WHERE 1) AS r FROM t WHERE v IN (SELECT max(v) FILTER (WHERE \
             'x') FROM t)",
            "NOT_BOOLEAN",
            "x",
        ),
        (
            "SELECT sum(v) FILTER (WHERE rand(1)) AS r FROM t",
            "NON_DETERMINISTIC",
            "rand(1)",
        ),
        (
            "SELECT g, count(v) FILTER (WHERE rand(1) > 0.5) AS r FROM t GROUP BY g",
            "NON_DETERMINISTIC",
            "(rand(1) > 0.5)",
        ),
        (
            "SELECT i, sum(DISTINCT v) OVER (PARTITION BY g) AS a, sum(v) FILTER (WHERE rand(3) \
             > 0.5) OVER (PARTITION BY g) AS b FROM t",
            "NON_DETERMINISTIC",
            "(rand(3) > 0.5)",
        ),
    ] {
        assert_eq!(
            refusal(&session, sql).await,
            filter_refusal(condition, written),
            "{sql}"
        );
    }
    for (sql, expected) in [
        (
            "SELECT count(*) FILTER (WHERE dt < current_date()) AS r FROM t",
            vec!["12"],
        ),
        (
            "SELECT count(*) FILTER (WHERE CAST(dt AS TIMESTAMP) > TIMESTAMP '2024-01-03 \
             00:00:00') AS r FROM t",
            vec!["9"],
        ),
    ] {
        assert_eq!(answer(&session, sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn a_window_filter_over_an_aggregate_names_the_aggregate_as_spark_writes_it() {
    let session = session();
    session
        .sql("CREATE TEMP VIEW tv AS SELECT g, v FROM t")
        .await
        .expect("view");
    for (sql, written) in [
        (
            "SELECT g, sum(sum(v)) FILTER (WHERE count(v)) OVER () AS r FROM t GROUP BY g",
            "count(v)",
        ),
        (
            "SELECT g, sum(sum(v)) FILTER (WHERE count(v)) OVER () AS r FROM tv GROUP BY g",
            "count(v)",
        ),
        (
            "SELECT g, sum(count(DISTINCT v)) FILTER (WHERE count(DISTINCT v)) OVER () AS r FROM \
             t GROUP BY g",
            "count(DISTINCT v)",
        ),
        (
            "SELECT g + 1 AS k, sum(g + 1) FILTER (WHERE g + 1) OVER () AS r FROM t GROUP BY g + 1",
            "(g + 1)",
        ),
        (
            "SELECT g, sum(count(v)) FILTER (WHERE CASE WHEN count(v) > 1 THEN 1 END) OVER () AS \
             r FROM t GROUP BY g",
            "CASE WHEN (count(v) > 1) THEN 1 END",
        ),
        (
            "SELECT g, sum(sum(v)) FILTER (WHERE max(v)) OVER () AS r FROM t GROUP BY g HAVING \
             count(v) > 0",
            "max(v)",
        ),
        (
            "SELECT g, sum(sum(v)) OVER (ORDER BY g) AS a, sum(sum(v)) FILTER (WHERE count(v)) \
             OVER () AS r FROM t GROUP BY g",
            "count(v)",
        ),
        (
            "SELECT a.g, sum(count(a.v)) FILTER (WHERE count(b.v)) OVER () AS r FROM t a JOIN t b \
             ON a.i = b.i GROUP BY a.g",
            "count(v)",
        ),
    ] {
        assert_eq!(
            refusal(&session, sql).await,
            filter_refusal("NOT_BOOLEAN", written),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_filter_refusal_names_the_filter_spark_resolves_first() {
    let session = session();
    for (sql, condition, written) in [
        (
            "SELECT i, sum(v) FILTER (WHERE 'w1') OVER (PARTITION BY g) AS a, sum(v) FILTER \
             (WHERE 2) OVER (ORDER BY i) AS b FROM t",
            "NOT_BOOLEAN",
            "w1",
        ),
        (
            "SELECT i, sum(v) FILTER (WHERE 2) OVER (ORDER BY i) AS b, sum(v) FILTER (WHERE \
             'w1') OVER (PARTITION BY g) AS a FROM t",
            "NOT_BOOLEAN",
            "2",
        ),
        (
            "SELECT i, sum(v) FILTER (WHERE 'x') OVER (PARTITION BY g) AS a, sum(v) FILTER \
             (WHERE 2) OVER (PARTITION BY i) AS b FROM t",
            "NOT_BOOLEAN",
            "x",
        ),
        (
            "SELECT sum(v) FILTER (WHERE (SELECT sum(v) FILTER (WHERE 'sub') FROM t)) AS r FROM t",
            "NOT_BOOLEAN",
            "sub",
        ),
        (
            "SELECT sum(v) FILTER (WHERE CASE WHEN v IN (SELECT max(v) FILTER (WHERE 'sub') \
             FROM t) THEN 1 END) AS r FROM t",
            "NOT_BOOLEAN",
            "sub",
        ),
        (
            "SELECT sum(v) FILTER (WHERE rand(1) > 0.5) AS b, sum(v) FILTER (WHERE 'x') AS a \
             FROM t",
            "NOT_BOOLEAN",
            "x",
        ),
        (
            "SELECT i, sum(v) FILTER (WHERE rand(1) > 0.5) OVER (PARTITION BY g) AS a, sum(v) \
             FILTER (WHERE 'x') OVER (PARTITION BY g) AS b FROM t",
            "NOT_BOOLEAN",
            "x",
        ),
        (
            "SELECT sum(v) FILTER (WHERE rand(1)) AS a, sum(v) FILTER (WHERE 'x') AS b FROM t",
            "NON_DETERMINISTIC",
            "rand(1)",
        ),
        (
            "SELECT sum(v) FILTER (WHERE rand(1) > 0.5) AS a, count(v) FILTER (WHERE uuid() IS \
             NULL) AS b FROM t",
            "NON_DETERMINISTIC",
            "(rand(1) > 0.5)",
        ),
        (
            "SELECT g, sum(v) FILTER (WHERE rand(1) > 0.5) AS a FROM t GROUP BY g HAVING sum(v) \
             FILTER (WHERE 'h') > 0",
            "NON_DETERMINISTIC",
            "(rand(1) > 0.5)",
        ),
        (
            "SELECT sum(v) FILTER (WHERE randn(1) > 0) AS r FROM t",
            "NON_DETERMINISTIC",
            "(randn(1) > 0)",
        ),
        (
            "SELECT sum(v) FILTER (WHERE uuid() IS NOT NULL) AS r FROM t",
            "NON_DETERMINISTIC",
            "(uuid() IS NOT NULL)",
        ),
        (
            "SELECT sum(v) FILTER (WHERE uniform(1, 10, 0)) AS r FROM t",
            "NON_DETERMINISTIC",
            "uniform(1, 10, 0)",
        ),
        (
            "SELECT sum(v) FILTER (WHERE randstr(3, 0)) AS r FROM t",
            "NON_DETERMINISTIC",
            "randstr(3, 0)",
        ),
        (
            "SELECT sum(v) FILTER (WHERE shuffle(a)) AS r FROM (SELECT v, array(v) AS a FROM t) q",
            "NON_DETERMINISTIC",
            "shuffle(a)",
        ),
    ] {
        assert_eq!(
            refusal(&session, sql).await,
            filter_refusal(condition, written),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_filter_refusal_writes_casts_and_typed_literals_as_spark_does() {
    let session = session();
    for (predicate, written) in [
        ("CAST(v AS INT)", "CAST(v AS INT)"),
        ("CAST(v AS SMALLINT)", "CAST(v AS SMALLINT)"),
        ("CAST(v AS TINYINT)", "CAST(v AS TINYINT)"),
        ("CAST(dt AS TIMESTAMP_NTZ)", "CAST(dt AS TIMESTAMP_NTZ)"),
        ("CAST('5' AS INT)", "CAST(5 AS INT)"),
        (
            "CAST(CAST(v AS STRING) AS DOUBLE)",
            "CAST(CAST(v AS STRING) AS DOUBLE)",
        ),
        (
            "CAST(CAST(v AS DOUBLE) AS STRING)",
            "CAST(CAST(v AS DOUBLE) AS STRING)",
        ),
        (
            "CAST(CAST(v AS INT) AS BIGINT)",
            "CAST(CAST(v AS INT) AS BIGINT)",
        ),
        ("TRY_CAST(v AS INT)", "TRY_CAST(v AS INT)"),
        ("X'01'", "X'01'"),
        ("DATE '2024-1-1'", "DATE '2024-01-01'"),
        (
            "TIMESTAMP_NTZ '2024-01-01 10:00:00'",
            "TIMESTAMP_NTZ '2024-01-01 10:00:00'",
        ),
        (
            "CASE WHEN fl THEN DATE '2024-01-01' END",
            "CASE WHEN fl THEN DATE '2024-01-01' END",
        ),
    ] {
        let sql = format!("SELECT sum(v) FILTER (WHERE {predicate}) AS r FROM t");
        assert_eq!(
            refusal(&session, &sql).await,
            filter_refusal("NOT_BOOLEAN", written),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_filter_refusal_names_no_qualifier_and_no_internal_function() {
    let session = session();
    for predicate in [
        "CASE WHEN t.v IN (1, 5) THEN 1 END",
        "CASE WHEN t.v BETWEEN 1 AND 5 THEN 1 END",
        "CASE WHEN CAST(t.v AS STRING) LIKE '1%' THEN 1 END",
        "CASE WHEN t.v IS DISTINCT FROM 1 THEN 1 END",
    ] {
        let sql = format!("SELECT sum(v) FILTER (WHERE {predicate}) AS r FROM t");
        let text = refusal(&session, &sql).await;
        let written = text.split('"').nth(1).expect("a quoted predicate");
        assert!(
            text.starts_with("[INVALID_AGGREGATE_FILTER.NOT_BOOLEAN]")
                && written.contains('v')
                && !written.contains("t.v")
                && !written.contains("datafusion")
                && !written.contains("__repark_"),
            "{sql}: {text}"
        );
    }
}

#[tokio::test]
async fn a_window_filter_over_grouping_names_grouping_as_spark_writes_it() {
    let session = session();
    let sql = "SELECT g, sum(sum(v)) FILTER (WHERE grouping(g)) OVER () AS r FROM t GROUP BY \
               ROLLUP(g)";
    assert_eq!(
        refusal(&session, sql).await,
        filter_refusal("NOT_BOOLEAN", "grouping(g)"),
        "{sql}"
    );
}

#[tokio::test]
async fn a_fractional_timestamp_literal_is_written_with_sparks_fraction() {
    let session = session();
    for (predicate, written) in [
        (
            "TIMESTAMP '2024-01-01 10:00:00.5'",
            "TIMESTAMP '2024-01-01 10:00:00.5'",
        ),
        (
            "TIMESTAMP '2024-01-01 10:00:00.070'",
            "TIMESTAMP '2024-01-01 10:00:00.07'",
        ),
        (
            "TIMESTAMP '2024-01-01 10:00:00.123456'",
            "TIMESTAMP '2024-01-01 10:00:00.123456'",
        ),
        (
            "TIMESTAMP_NTZ '2024-01-01 10:00:00.5'",
            "TIMESTAMP_NTZ '2024-01-01 10:00:00.5'",
        ),
        ("X'ABCDEF'", "X'ABCDEF'"),
    ] {
        let sql = format!("SELECT sum(v) FILTER (WHERE {predicate}) AS r FROM t");
        assert_eq!(
            refusal(&session, &sql).await,
            filter_refusal("NOT_BOOLEAN", written),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_having_or_a_coerced_random_filter_keeps_not_boolean_first_and_one_item_reads_left_to_right()
 {
    let session = session();
    for (sql, written) in [
        (
            "SELECT g, sum(v) FILTER (WHERE rand(1) > 0.5) AS a, sum(v) FILTER (WHERE 'x') AS b \
             FROM t GROUP BY g HAVING count(*) > 0",
            "x",
        ),
        (
            "SELECT sum(v) FILTER (WHERE rand(1) > 0.5) AS a, sum(v) FILTER (WHERE 'x') AS b FROM \
             t HAVING count(*) > 0",
            "x",
        ),
        (
            "SELECT sum(v) FILTER (WHERE CASE WHEN rand(1) > 0.5 THEN 1 END) AS a, sum(v) FILTER \
             (WHERE 'x') AS b FROM t",
            "x",
        ),
        (
            "SELECT i, sum(v) FILTER (WHERE 'l') OVER (PARTITION BY g) + sum(v) FILTER (WHERE 5) \
             OVER (ORDER BY i) AS a FROM t",
            "l",
        ),
    ] {
        assert_eq!(
            refusal(&session, sql).await,
            filter_refusal("NOT_BOOLEAN", written),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_random_value_under_an_operator_waits_and_the_having_and_one_item_follow_spark() {
    let session = session();
    for (sql, condition, written) in [
        (
            "SELECT sum(v) FILTER (WHERE rand(1) + 1) AS a, sum(v) FILTER (WHERE 'x') AS b FROM t",
            "NOT_BOOLEAN",
            "x",
        ),
        (
            "SELECT sum(v) FILTER (WHERE CASE WHEN rand(1) IS NULL THEN 1 END) AS a, sum(v) \
             FILTER (WHERE 'x') AS b FROM t",
            "NON_DETERMINISTIC",
            "CASE WHEN (rand(1) IS NULL) THEN 1 END",
        ),
        (
            "SELECT sum(v) FILTER (WHERE CASE WHEN rand(1) > 0.5 THEN 1 END) AS a, sum(v) FILTER \
             (WHERE rand(2)) AS b FROM t",
            "NON_DETERMINISTIC",
            "rand(2)",
        ),
        (
            "SELECT sum(v) FILTER (WHERE rand(1) > 0.5) AS a, sum(v) FILTER (WHERE 'x') AS b FROM \
             t HAVING sum(v) FILTER (WHERE 'x') > 0",
            "NOT_BOOLEAN",
            "x",
        ),
        (
            "SELECT g FROM t GROUP BY g HAVING sum(v) FILTER (WHERE rand(1) > 0.5) > 0 AND sum(v) \
             FILTER (WHERE 'y') > 0",
            "NOT_BOOLEAN",
            "y",
        ),
        (
            "SELECT i, CASE WHEN sum(v) FILTER (WHERE 'w') OVER (PARTITION BY g) > 0 THEN sum(v) \
             FILTER (WHERE 8) OVER (ORDER BY i) END AS a FROM t",
            "NOT_BOOLEAN",
            "w",
        ),
    ] {
        assert_eq!(
            refusal(&session, sql).await,
            filter_refusal(condition, written),
            "{sql}"
        );
    }
}
