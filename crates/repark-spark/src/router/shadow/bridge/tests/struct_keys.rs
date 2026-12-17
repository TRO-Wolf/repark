use repark_bridge_datafusion::{NAMINGS, Outcome};

use super::fixture::{Fixture, bridged, fixture_with, rows};

const ZONES: [&str; 3] = ["UTC", "America/New_York", "Asia/Kolkata"];

const ANSI_ON: [&str; 1] = ["true"];

const ANSI_BOTH: [&str; 2] = ["true", "false"];

const TWO_KEYS: &str = "map(named_struct('k', 1, 'j', 2), 7, named_struct('k', 2, 'j', 1), 8)";

struct Pin {
    sql: String,
    today: &'static [&'static str],
    spark: &'static [&'static str],
}

fn pin(sql: &str, today: &'static [&'static str], spark: &'static [&'static str]) -> Pin {
    Pin {
        sql: sql.to_string(),
        today,
        spark,
    }
}

fn keyed() -> Vec<Pin> {
    vec![
        pin(
            &format!("SELECT {TWO_KEYS}[named_struct('j', 1, 'k', 2)] AS v"),
            &["7"],
            &["7"],
        ),
        pin(
            &format!(
                "SELECT m[p] AS v FROM VALUES ({TWO_KEYS}, named_struct('j', 1, 'k', 2)) AS t(m, p)"
            ),
            &["7"],
            &["7"],
        ),
        pin(
            "SELECT m[named_struct('j', 1, 'k', 2)] AS v FROM VALUES (map(named_struct('k', 1, 'j', 2), 7)) AS t(m)",
            &["7"],
            &["7"],
        ),
        pin(
            &format!("SELECT {TWO_KEYS}[named_struct('a', 1, 'b', 2)] AS v"),
            &["7"],
            &["7"],
        ),
        pin(
            &format!("SELECT {TWO_KEYS}[named_struct('k', 1, 'b', 2)] AS v"),
            &["7"],
            &["7"],
        ),
        pin(
            &format!("SELECT {TWO_KEYS}[named_struct('J', 1, 'K', 2)] AS v"),
            &["7"],
            &["7"],
        ),
        pin(
            "SELECT map(named_struct('k', named_struct('x', 1, 'y', 2), 'j', 3), 7, named_struct('k', named_struct('x', 2, 'y', 1), 'j', 3), 8)[named_struct('k', named_struct('y', 1, 'x', 2), 'j', 3)] AS v",
            &["7"],
            &["7"],
        ),
        pin(
            "SELECT map(array(named_struct('k', 1, 'j', 2)), 7, array(named_struct('k', 2, 'j', 1)), 8)[array(named_struct('j', 1, 'k', 2))] AS v",
            &["7"],
            &["7"],
        ),
        pin(
            "SELECT map(named_struct('k', 1, 'j', CAST(NULL AS INT)), 7)[named_struct('j', 1, 'k', CAST(NULL AS INT))] AS v",
            &["7"],
            &["7"],
        ),
        pin(
            "SELECT map(named_struct('k', TIMESTAMP'2024-01-01 00:00:00', 'j', 2), 7)[named_struct('j', TIMESTAMP_NTZ'2024-01-01 00:00:00', 'k', 2)] AS v",
            &["7"],
            &["7"],
        ),
    ]
}

fn deep() -> Vec<Pin> {
    let point = |one: &str, other: &str| format!("named_struct('{one}', 1, '{other}', 2)");
    let swapped = |one: &str, other: &str| format!("named_struct('{one}', 2, '{other}', 1)");
    vec![
        pin(
            &format!(
                "SELECT map(named_struct('a', named_struct('b', {})), 7, named_struct('a', named_struct('b', {})), 8)[named_struct('a', named_struct('b', named_struct('y', 1, 'x', 2)))] AS v",
                point("x", "y"),
                swapped("x", "y")
            ),
            &["7"],
            &["7"],
        ),
        pin(
            &format!(
                "SELECT map(array(array({})), 7, array(array({})), 8)[array(array(named_struct('j', 1, 'k', 2)))] AS v",
                point("k", "j"),
                swapped("k", "j")
            ),
            &["7"],
            &["7"],
        ),
        pin(
            &format!(
                "SELECT map(named_struct('a', 1, 'arr', array({})), 7, named_struct('a', 1, 'arr', array({})), 8)[named_struct('a', 1, 'arr', array(named_struct('y', 1, 'x', 2)))] AS v",
                point("x", "y"),
                swapped("x", "y")
            ),
            &["7"],
            &["7"],
        ),
        pin(
            &format!("SELECT {TWO_KEYS}[named_struct('K', 1, 'J', 2)] AS v"),
            &["7"],
            &["7"],
        ),
    ]
}

fn read() -> Vec<Pin> {
    vec![
        pin(
            "SELECT m[s.a] AS v FROM VALUES (map(named_struct('k', 1), 7), named_struct('a', named_struct('k', 1))) AS t(m, s)",
            &["7"],
            &["7"],
        ),
        pin(
            "SELECT m[a[0]] AS v FROM VALUES (map(array(1), 7), array(array(1))) AS t(m, a)",
            &["7"],
            &["7"],
        ),
    ]
}

fn kept() -> Vec<Pin> {
    let struct_ = "named_struct('k', 1, 'j', 2)";
    let other = "named_struct('j', 2, 'k', 1)";
    vec![
        pin(
            &format!(
                "SELECT {TWO_KEYS}[CAST(named_struct('j', 1, 'k', 2) AS STRUCT<k: INT, j: INT>)] AS v"
            ),
            &["8"],
            &["7"],
        ),
        pin(
            "SELECT CAST(named_struct('j', 1, 'k', 2) AS STRUCT<k: INT, j: INT>) AS v",
            &["{k: 2, j: 1}"],
            &["{k: 1, j: 2}"],
        ),
        pin(
            &format!("SELECT {struct_} = {other} AS v"),
            &["false"],
            &["false"],
        ),
        pin(
            &format!("SELECT {struct_} IN ({other}) AS v"),
            &["false"],
            &["false"],
        ),
        pin(
            &format!(
                "SELECT x.a AS v FROM (SELECT {struct_} AS a) x JOIN (SELECT {other} AS b) y ON x.a = y.b"
            ),
            &[],
            &[],
        ),
        pin(
            &format!("SELECT CASE {struct_} WHEN {other} THEN 1 ELSE 0 END AS v"),
            &["0"],
            &["0"],
        ),
    ]
}

async fn today(fx: &Fixture, sql: &str) -> Vec<String> {
    let frame = fx
        .session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let batches = frame
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    rows(&batches)
}

async fn answers_as_today(pins: &[Pin], zones: &[&str], ansi: &[&str]) {
    for zone in zones {
        for setting in ansi {
            let fx = fixture_with(&[
                ("spark.sql.ansi.enabled", setting),
                ("spark.sql.session.timeZone", zone),
            ])
            .await;
            for pin in pins {
                let sql = pin.sql.as_str();
                let at = format!("{zone} ansi={setting}");
                assert_eq!(today(&fx, sql).await, pin.today, "{at} today {sql}");
                for naming in NAMINGS {
                    let seen = bridged(&fx, sql, naming).await;
                    assert!(
                        !matches!(seen.outcome, Outcome::Error(_) | Outcome::NotBridged(_)),
                        "{at} {naming:?} {sql}: {:?}",
                        seen.outcome
                    );
                    assert_eq!(seen.rows, pin.today, "{at} {naming:?} {sql}");
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_struct_key_with_its_fields_named_otherwise_is_looked_up_by_position() {
    let pins = keyed();
    assert!(pins.iter().all(|pin| pin.today == pin.spark));
    answers_as_today(&pins, &ZONES, &ANSI_ON).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_struct_key_renamed_deeper_in_arrays_or_by_case_is_looked_up_by_position() {
    let pins = deep();
    assert!(pins.iter().all(|pin| pin.today == pin.spark));
    answers_as_today(&pins, &ZONES, &ANSI_ON).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_struct_or_array_key_read_from_a_field_or_an_element_is_looked_up_as_read() {
    let pins = read();
    assert!(pins.iter().all(|pin| pin.today == pin.spark));
    answers_as_today(&pins, &ZONES, &ANSI_BOTH).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_explicit_struct_cast_and_a_struct_comparison_answer_as_today() {
    let pins = kept();
    answers_as_today(&pins, &ZONES[..1], &ANSI_ON).await;
    let differs: Vec<&str> = pins
        .iter()
        .filter(|pin| pin.today != pin.spark)
        .map(|pin| pin.sql.as_str())
        .collect();
    assert_eq!(differs.len(), 2, "{differs:?}");
}
