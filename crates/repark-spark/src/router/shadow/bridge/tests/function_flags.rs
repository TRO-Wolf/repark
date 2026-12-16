use repark_bridge_datafusion::{NAMINGS, Statement};

use super::fixture::{Fixture, attempt, bound, fixture, rows};
use super::nanos::{nanos_fixture, not_yet};

struct Pin {
    sql: &'static str,
    outcome: &'static str,
    spark: &'static str,
}

const PINS: [Pin; 22] = [
    Pin {
        sql: "SELECT typeof(1) AS v",
        outcome: "bridged",
        spark: "string NOT NULL",
    },
    Pin {
        sql: "SELECT typeof(k) AS v FROM VALUES (1), (2), (NULL) AS l(k)",
        outcome: "bridged",
        spark: "string NOT NULL",
    },
    Pin {
        sql: "SELECT timestamp_seconds(0) AS v",
        outcome: "bridged",
        spark: "timestamp NOT NULL",
    },
    Pin {
        sql: "SELECT timestamp_seconds(n) AS v FROM VALUES (1), (NULL) AS t(n)",
        outcome: "bridged",
        spark: "timestamp",
    },
    Pin {
        sql: "SELECT timestamp_millis(0) AS v",
        outcome: "bridged",
        spark: "timestamp NOT NULL",
    },
    Pin {
        sql: "SELECT timestamp_millis(n) AS v FROM VALUES (1), (NULL) AS t(n)",
        outcome: "bridged",
        spark: "timestamp",
    },
    Pin {
        sql: "SELECT timestamp_micros(0) AS v",
        outcome: "bridged",
        spark: "timestamp NOT NULL",
    },
    Pin {
        sql: "SELECT timestamp_micros(n) AS v FROM VALUES (1), (NULL) AS t(n)",
        outcome: "bridged",
        spark: "timestamp",
    },
    Pin {
        sql: "SELECT to_timestamp('2020-01-01', 'yyyy-MM-dd') AS v",
        outcome: "bridged",
        spark: "timestamp NOT NULL",
    },
    Pin {
        sql: "SELECT to_timestamp(s, 'yyyy-MM-dd HH:mm:ss') AS v FROM VALUES ('2020-01-01 10:00:00'), (NULL) AS t(s)",
        outcome: "bridged",
        spark: "timestamp",
    },
    Pin {
        sql: "SELECT to_timestamp_ltz('2020-01-01', 'yyyy-MM-dd') AS v",
        outcome: "bridged",
        spark: "timestamp NOT NULL",
    },
    Pin {
        sql: "SELECT to_timestamp_ltz(s, 'yyyy-MM-dd') AS v FROM VALUES ('2020-01-01'), (NULL) AS t(s)",
        outcome: "bridged",
        spark: "timestamp",
    },
    Pin {
        sql: "SELECT to_timestamp_ntz('2020-01-01', 'yyyy-MM-dd') AS v",
        outcome: "bridged",
        spark: "timestamp_ntz NOT NULL",
    },
    Pin {
        sql: "SELECT to_timestamp_ntz(s, 'yyyy-MM-dd') AS v FROM VALUES ('2020-01-01'), (NULL) AS t(s)",
        outcome: "bridged",
        spark: "timestamp_ntz",
    },
    Pin {
        sql: "SELECT to_date('2020-01-01', 'yyyy-MM-dd') AS v",
        outcome: "bridged",
        spark: "date NOT NULL",
    },
    Pin {
        sql: "SELECT to_date(ds, 'yyyy-MM-dd') AS v FROM VALUES ('2020-01-01'), (NULL) AS t(ds)",
        outcome: "bridged",
        spark: "date",
    },
    Pin {
        sql: "SELECT unix_timestamp('2020-01-01 10:00:00') AS v",
        outcome: "bridged",
        spark: "bigint NOT NULL",
    },
    Pin {
        sql: "SELECT unix_timestamp(s, 'yyyy-MM-dd HH:mm:ss') AS v FROM VALUES ('2020-01-01 10:00:00'), (NULL) AS t(s)",
        outcome: "bridged",
        spark: "bigint",
    },
    Pin {
        sql: "SELECT to_unix_timestamp('2020-01-01', 'yyyy-MM-dd') AS v",
        outcome: "bridged",
        spark: "bigint NOT NULL",
    },
    Pin {
        sql: "SELECT to_unix_timestamp(s) AS v FROM VALUES ('2020-01-01 10:00:00'), (NULL) AS t(s)",
        outcome: "bridged",
        spark: "bigint",
    },
    Pin {
        sql: "SELECT typeof(NULL) AS v",
        outcome: "bridged",
        spark: "string NOT NULL",
    },
    Pin {
        sql: "SELECT timestamp_seconds(1.5D) AS v",
        outcome: "drift narrowed/optimize/optimize_projections",
        spark: "timestamp",
    },
];

async fn todays_rows(fx: &Fixture, sql: &str) -> Result<Vec<String>, String> {
    let frame = fx
        .session
        .sql(sql)
        .await
        .map_err(|error| error.to_string())?;
    let batches = frame.collect().await.map_err(|error| error.to_string())?;
    let mut found = rows(&batches);
    found.sort();
    Ok(found)
}

async fn flagged_types(fx: &Fixture, sql: &str) -> Vec<String> {
    let (_, statement) = bound(fx, sql).await;
    let Statement::Query(query) = &statement else {
        panic!("{sql} is not a query");
    };
    query
        .input
        .shows()
        .iter()
        .map(|shown| {
            let marked = if shown.nullable { "" } else { " NOT NULL" };
            format!("{}{marked}", shown.data_type.simple_string())
        })
        .collect()
}

async fn differences(fx: &Fixture, pins: &[Pin]) -> Vec<String> {
    let mut found = Vec::new();
    for pin in pins {
        let types = flagged_types(fx, pin.sql).await;
        if types != [pin.spark] {
            found.push(format!("{}: bound {types:?}", pin.sql));
        }
        let today = todays_rows(fx, pin.sql).await;
        for naming in NAMINGS {
            let seen = attempt(fx, pin.sql, naming).await;
            if seen.outcome != pin.outcome {
                found.push(format!("{naming:?} {}: outcome {}", pin.sql, seen.outcome));
            }
            match (seen.answer, &today) {
                (Some(Ok((rows, _))), Ok(expected)) if rows == *expected => {}
                (None, _) => {}
                (answer, expected) => found.push(format!(
                    "{naming:?} {}: bridged {answer:?} today {expected:?}",
                    pin.sql
                )),
            }
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn function_results_bridge_with_sparks_flag_and_todays_rows() {
    let fx = fixture().await;
    let found = differences(&fx, &PINS).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_folded_null_test_over_a_declared_call_keeps_todays_answer() {
    let fx = fixture().await;
    for sql in [
        "SELECT typeof(k) IS NULL AS v FROM VALUES (1), (NULL) AS l(k)",
        "SELECT timestamp_seconds(n) IS NULL AS v FROM VALUES (1), (NULL) AS t(n)",
        "SELECT to_date(ds, 'yyyy-MM-dd') IS NULL AS v FROM VALUES ('2020-01-01'), (NULL) AS t(ds)",
        "SELECT unix_timestamp(s, 'yyyy-MM-dd HH:mm:ss') IS NOT NULL AS v FROM VALUES ('2020-01-01 10:00:00'), (NULL) AS t(s)",
    ] {
        let today = todays_rows(&fx, sql).await;
        for naming in NAMINGS {
            let seen = attempt(&fx, sql, naming).await;
            match (seen.answer, &today) {
                (Some(Ok((rows, _))), Ok(expected)) => assert_eq!(&rows, expected, "{sql}"),
                (answer, expected) => panic!("{sql}: {} {answer:?} {expected:?}", seen.outcome),
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_whose_kernel_can_return_null_keeps_todays_answer() {
    let fx = fixture().await;
    let sql = "SELECT date_format(timestamp_micros(9223372036854775807), 'yyyy') AS v";
    let today = todays_rows(&fx, sql).await;
    assert_eq!(today, Ok(vec!["NULL".to_string()]), "{sql}");
    for naming in NAMINGS {
        let seen = attempt(&fx, sql, naming).await;
        match seen.answer {
            Some(Ok((rows, _))) => assert_eq!(rows, ["NULL"], "{sql}"),
            other => panic!("{sql}: {} {other:?}", seen.outcome),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_call_over_a_nanosecond_timestamp_stays_where_main_holds_it() {
    let fx = nanos_fixture().await;
    let mut found = Vec::new();
    for (sql, reason) in [
        ("SELECT typeof(ns) AS v FROM n", "a function"),
        ("SELECT unix_timestamp(ns) AS v FROM n", "a refusal"),
        ("SELECT to_date(tzns) AS v FROM n", "a coercion"),
    ] {
        not_yet(&fx, sql, reason, &mut found).await;
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}
