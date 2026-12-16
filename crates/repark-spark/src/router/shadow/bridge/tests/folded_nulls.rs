use repark_bridge_datafusion::NAMINGS;

use super::fixture::{Fixture, attempt, fixture_with, rows};

const VALUES: &str =
    "VALUES ('bad', '2026-02-30', CAST(9223372036854775807 AS BIGINT), 1) AS t(s, d, n, i)";

const TABLE: &str = "ice.ns.fz";

const TS: &str = "TIMESTAMP'2020-01-01 00:00:00'";

const TYPEOF: [(&str, &str); 1] = [("typeof(to_timestamp(s, 'yyyy-MM-dd'))", "'x'")];

const EPOCH: [(&str, &str); 2] = [("timestamp_seconds(n)", TS), ("timestamp_millis(n)", TS)];

const PARSE: [(&str, &str); 4] = [
    ("to_timestamp(s, 'yyyy-MM-dd')", TS),
    ("to_timestamp_ltz(s, 'yyyy-MM-dd')", TS),
    (
        "to_timestamp_ntz(s, 'yyyy-MM-dd')",
        "TIMESTAMP_NTZ'2020-01-01 00:00:00'",
    ),
    ("to_date(d, 'yyyy-MM-dd')", "DATE'2020-01-01'"),
];

const UNIX: [(&str, &str); 2] = [
    ("unix_timestamp(s, 'yyyy-MM-dd')", "CAST(0 AS BIGINT)"),
    ("to_unix_timestamp(s, 'yyyy-MM-dd')", "CAST(0 AS BIGINT)"),
];

const ONE_EACH: [(&str, &str); 4] = [TYPEOF[0], EPOCH[0], PARSE[3], UNIX[0]];

const IS_NULL: &str = "SELECT {f} IS NULL AS v FROM {src}";
const IS_NOT_NULL: &str = "SELECT {f} IS NOT NULL AS v FROM {src}";
const CASE_WHEN: &str = "SELECT CASE WHEN {f} IS NULL THEN 1 ELSE 0 END AS v FROM {src}";
const WHERE: &str = "SELECT 1 AS v FROM {src} WHERE {f} IS NOT NULL";
const COALESCE: &str = "SELECT coalesce({f}, {x}) AS v FROM {src}";

const SHAPES: [&str; 5] = [IS_NULL, IS_NOT_NULL, CASE_WHEN, WHERE, COALESCE];

async fn folded_fixture(ansi: &str) -> Fixture {
    let fx = fixture_with(&[
        ("spark.sql.ansi.enabled", ansi),
        ("spark.sql.session.timeZone", "UTC"),
    ])
    .await;
    for sql in [
        "CREATE TABLE ice.ns.fz (s STRING NOT NULL, d STRING NOT NULL, n BIGINT NOT NULL, i INT NOT NULL) USING iceberg",
        "INSERT INTO ice.ns.fz VALUES ('bad', '2026-02-30', 9223372036854775807, 1)",
    ] {
        let frame = fx.session.sql(sql).await.expect("setup plans");
        frame.collect().await.expect("setup runs");
    }
    fx
}

async fn todays(fx: &Fixture, sql: &str) -> Result<Vec<String>, String> {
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

async fn kept(fx: &Fixture, sql: &str, found: &mut Vec<String>) {
    let today = todays(fx, sql).await;
    for naming in NAMINGS {
        let seen = attempt(fx, sql, naming).await;
        match (&seen.answer, &today) {
            (Some(Err(_)), _) => {}
            (Some(Ok((rows, _))), Ok(expected)) if rows == expected => {}
            (answer, expected) => found.push(format!(
                "{naming:?} {sql}: {} bridged {answer:?} today {expected:?}",
                seen.outcome
            )),
        }
    }
}

fn written(shape: &str, call: (&str, &str), source: &str) -> String {
    shape
        .replace("{f}", call.0)
        .replace("{x}", call.1)
        .replace("{src}", source)
}

async fn over(ansi: &str, calls: &[(&str, &str)], shapes: &[&str]) -> Vec<String> {
    let fx = folded_fixture(ansi).await;
    let mut found = Vec::new();
    for call in calls {
        for shape in shapes {
            for source in [VALUES, TABLE] {
                kept(&fx, &written(shape, *call, source), &mut found).await;
            }
        }
    }
    found
}

async fn statements(ansi: &str, sqls: &[&str]) -> Vec<String> {
    let fx = folded_fixture(ansi).await;
    let mut found = Vec::new();
    for sql in sqls {
        for source in [VALUES, TABLE] {
            kept(&fx, &sql.replace("{src}", source), &mut found).await;
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typeof_over_a_raising_argument_keeps_todays_error() {
    let found = over("true", &TYPEOF, &SHAPES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn epoch_constructors_under_a_null_test_keep_todays_error() {
    let mut found = over("true", &EPOCH, &SHAPES).await;
    found.extend(over("false", &EPOCH, &[IS_NULL, IS_NOT_NULL, WHERE]).await);
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parse_functions_under_a_null_test_keep_todays_error() {
    let found = over("true", &PARSE, &SHAPES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unix_functions_under_a_null_test_keep_todays_error() {
    let found = over("true", &UNIX, &SHAPES).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn is_null_over_a_declared_call_keeps_todays_error() {
    let found = over("true", &ONE_EACH, &[IS_NULL]).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn is_not_null_over_a_declared_call_keeps_todays_error() {
    let found = over("true", &ONE_EACH, &[IS_NOT_NULL]).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn case_when_is_null_over_a_declared_call_keeps_todays_error() {
    let found = over("true", &ONE_EACH, &[CASE_WHEN]).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn where_is_not_null_over_a_declared_call_keeps_todays_error() {
    let found = over("true", &ONE_EACH, &[WHERE]).await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subquery_column_of_a_declared_call_keeps_todays_error() {
    let found = statements(
        "true",
        &[
            "SELECT x IS NULL AS v FROM (SELECT to_timestamp(s, 'yyyy-MM-dd') AS x FROM {src}) q",
            "SELECT typeof(a) IS NULL AS v FROM (SELECT to_timestamp(s, 'yyyy-MM-dd') AS a FROM {src}) q",
            "SELECT x IS NULL AS v FROM (SELECT to_timestamp(s, 'yyyy-MM-dd') AS x FROM {src} UNION ALL SELECT to_timestamp(s, 'yyyy-MM-dd') AS x FROM {src}) q",
        ],
    )
    .await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_call_compared_with_itself_keeps_todays_error() {
    let found = statements(
        "true",
        &[
            "SELECT to_timestamp(s, 'yyyy-MM-dd') = to_timestamp(s, 'yyyy-MM-dd') AS v FROM {src}",
            "SELECT NOT (to_date(d, 'yyyy-MM-dd') IS NULL) AS v FROM {src}",
        ],
    )
    .await;
    assert!(found.is_empty(), "{}", found.join("\n"));
}
