use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit, UnionFields, UnionMode};
use repark_core::{StatementOrigin, TempViewSession};

use super::fixture::Fixture;
use super::nanos_steps::steps_fixture;
use crate::router::shadow::Said;
use crate::router::shadow::bind::{Seen, shadow};
use crate::router::shadow::settings::tests::set_zone;
use crate::router::shadow::types::holds_nanos;
use crate::write_options::StatementWriteOptions;

const UNLIKE: &str = "not yet an output unlike today's route over a nanosecond timestamp";

const ZONES: [&str; 2] = ["UTC", "Asia/Kolkata"];

const MIXED: [&str; 4] = [
    "SELECT * FROM VALUES (1, CAST('2026-01-01 00:00:00.123456789' AS timestamp_ns)), (2, NULL) AS t(i, v)",
    "SELECT i, v FROM VALUES (1, CAST('2026-03-08 02:30:00.5' AS timestamptz_ns)), (2, CAST('2026-03-08 02:30:00.000000001' AS timestamptz_ns)) AS t(i, v)",
    "SELECT * FROM VALUES (1, CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns)), (2, NULL) AS t(id, v)",
    "SELECT * FROM VALUES (1, CAST('2026-01-02 03:04:05.123456789+05:30' AS timestamptz_ns)) AS t(id, v)",
];

const TWINS: [&str; 3] = [
    "SELECT * FROM VALUES (1, 'a'), (2, NULL) AS t(i, v)",
    "SELECT * FROM VALUES (1, 10), (2, NULL) AS t(id, v)",
    "SELECT * FROM VALUES (1, CAST(NULL AS INT)) AS t(id, v)",
];

const NESTED: [&str; 2] = [
    "SELECT t.i, arr.a FROM VALUES (1), (2) AS t(i) CROSS JOIN arr",
    "SELECT i, a FROM VALUES (1), (2) AS t(i) JOIN arr ON t.i = arr.id",
];

const EQUAL: [&str; 4] = [
    "SELECT id, ns, tzns FROM n",
    "SELECT ID, NS FROM n",
    "SELECT a, id + 1 AS k FROM arr",
    "SELECT * FROM VALUES (1, CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns)), (NULL, NULL) AS t(id, v)",
];

const UNNAMED: [(&str, &str); 2] = [
    (
        "SELECT CAST(NULL AS timestamp_ns) FROM n",
        "not yet the output name of a cast over a nanosecond timestamp",
    ),
    (
        "SELECT coalesce(ns, NULL) FROM n",
        "not yet the output name of a function over a nanosecond timestamp",
    ),
];

const RENAMED: [(&str, &str, &str); 4] = [
    (
        "SELECT id, ns AS v FROM n",
        "SELECT id, ns AS w FROM n",
        UNLIKE,
    ),
    ("SELECT a AS v FROM arr", "SELECT a AS w FROM arr", UNLIKE),
    (
        "SELECT id, ns AS v FROM n",
        "SELECT id, ns AS v FROM n",
        "bound",
    ),
    ("SELECT k AS v FROM l", "SELECT k AS w FROM l", "bound"),
];

const TODAY_ONLY: (&str, &str) = ("SELECT k AS id, k AS ns FROM l", "SELECT id, ns FROM n");

const INSIDE: [(&str, &str); 3] = [
    (
        "SELECT count(*) FROM l WHERE EXISTS (SELECT 1 FROM n WHERE n.id = l.k)",
        "SELECT count(*) FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
    ),
    (
        "SELECT count(*) FROM l WHERE k IN (SELECT id FROM n)",
        "SELECT count(*) FROM l WHERE k IN (SELECT k FROM r)",
    ),
    (
        "SELECT count(*) FROM l WHERE k < (SELECT max(id) FROM n)",
        "SELECT count(*) FROM l WHERE k < (SELECT max(k) FROM r)",
    ),
];

struct Record {
    outcome: String,
    stop: String,
    outputs: Vec<Vec<String>>,
    bridge: Option<String>,
}

async fn record_beside(fx: &Fixture, sql: &str, answered: &str) -> Record {
    let ctx = fx.session.context();
    let catalogs = fx.session.catalogs_snapshot();
    let temp_views: &dyn TempViewSession = &fx.session;
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    let result = Box::pin(crate::router::execute_on_old_route(
        ctx,
        &catalogs,
        answered,
        &read_only,
        &options,
        Some(temp_views),
    ))
    .await;
    let seen = Seen {
        ctx,
        catalogs: &catalogs,
        temp_views: Some(temp_views),
        said: Said {
            origin: StatementOrigin::User,
            original: Some(sql),
        },
        sql,
        result: &result,
        old: Duration::ZERO,
        rows: false,
    };
    let block = shadow(&seen).await;
    let lines: Vec<Vec<String>> = block
        .lines()
        .map(|line| line.split('\t').map(str::to_string).collect())
        .collect();
    let field = |tag: &str, at: usize| {
        lines
            .iter()
            .find(|fields| fields.first().map(String::as_str) == Some(tag))
            .and_then(|fields| fields.get(at).cloned())
    };
    Record {
        outcome: field("S", 4).expect("a statement line"),
        stop: field("S", 5).expect("a statement line"),
        outputs: lines
            .iter()
            .filter(|fields| fields.first().map(String::as_str) == Some("O"))
            .map(|fields| fields[1..6].to_vec())
            .collect(),
        bridge: field("B", 1),
    }
}

async fn record(fx: &Fixture, sql: &str) -> Record {
    record_beside(fx, sql, sql).await
}

fn held(seen: &Record) -> bool {
    seen.outcome == UNLIKE && seen.stop == "analyze" && seen.bridge.is_none()
}

fn bridged(seen: &Record) -> bool {
    seen.outcome == "bound" && seen.stop == "-" && seen.bridge.as_deref() == Some("bridged")
}

fn non_null_only_in_the_engine(seen: &Record) -> bool {
    seen.outputs
        .iter()
        .any(|fields| fields[1..] == ["int", "1", "int", "0"])
}

fn equal_sides(seen: &Record) -> bool {
    !seen.outputs.is_empty()
        && seen
            .outputs
            .iter()
            .all(|fields| fields.len() == 5 && fields[1..3] == fields[3..5])
}

fn listed(seen: &Record, sql: &str) -> String {
    format!(
        "{sql}: {} {} {:?} {:?}",
        seen.outcome, seen.stop, seen.outputs, seen.bridge
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mixed_inline_table_of_the_check_records_an_output_unlike_today_in_each_zone() {
    let fx = steps_fixture().await;
    let mut found = Vec::new();
    for zone in ZONES {
        set_zone(&fx.session, zone);
        for sql in MIXED {
            let seen = record(&fx, sql).await;
            if !held(&seen) || !non_null_only_in_the_engine(&seen) {
                found.push(format!("{zone} {}", listed(&seen, sql)));
            }
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_twin_without_nanoseconds_still_binds_and_bridges_with_its_difference() {
    let fx = steps_fixture().await;
    let mut found = Vec::new();
    for zone in ZONES {
        set_zone(&fx.session, zone);
        for sql in TWINS {
            let seen = record(&fx, sql).await;
            if !bridged(&seen) || !non_null_only_in_the_engine(&seen) {
                found.push(format!("{zone} {}", listed(&seen, sql)));
            }
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nested_nanosecond_column_beside_an_output_unlike_today_is_held() {
    let fx = steps_fixture().await;
    let mut found = Vec::new();
    for zone in ZONES {
        set_zone(&fx.session, zone);
        for sql in NESTED {
            let seen = record(&fx, sql).await;
            if !held(&seen) || !non_null_only_in_the_engine(&seen) {
                found.push(format!("{zone} {}", listed(&seen, sql)));
            }
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nanosecond_output_equal_to_todays_still_binds_and_bridges() {
    let fx = steps_fixture().await;
    let mut found = Vec::new();
    for sql in EQUAL {
        let seen = record(&fx, sql).await;
        if !bridged(&seen) || !equal_sides(&seen) {
            found.push(listed(&seen, sql));
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unaliased_nanosecond_output_keeps_its_output_name_reason() {
    let fx = steps_fixture().await;
    let mut found = Vec::new();
    for (sql, outcome) in UNNAMED {
        let seen = record(&fx, sql).await;
        if seen.outcome != outcome || seen.stop != "analyze" || seen.bridge.is_some() {
            found.push(listed(&seen, sql));
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nanosecond_output_named_unlike_today_is_held_by_its_name_alone() {
    let fx = steps_fixture().await;
    let mut found = Vec::new();
    for (sql, answered, outcome) in RENAMED {
        let seen = record_beside(&fx, sql, answered).await;
        if seen.outcome != outcome || !equal_sides(&seen) {
            found.push(format!("{} beside {answered}", listed(&seen, sql)));
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nanosecond_column_only_on_todays_side_holds_an_output_unlike_today() {
    let fx = steps_fixture().await;
    let (sql, answered) = TODAY_ONLY;
    let seen = record_beside(&fx, sql, answered).await;
    let expected = [
        ["id", "int", "1", "int", "1"],
        ["ns", "timestamp_ns", "1", "int", "1"],
    ];
    assert!(
        held(&seen) && seen.outputs == expected,
        "{} beside {answered}",
        listed(&seen, sql)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nanosecond_column_only_inside_a_subquery_holds_an_output_unlike_today() {
    let fx = steps_fixture().await;
    let counted = [["count(1)", "bigint", "0", "bigint", "0"]];
    let mut found = Vec::new();
    for (sql, twin) in INSIDE {
        let named = sql.replacen("count(*)", "count(*) AS v", 1);
        let answered = sql.replacen("count(*)", "count(*) AS w", 1);
        let seen = record_beside(&fx, &named, &answered).await;
        if !held(&seen) {
            found.push(format!("{} beside {answered}", listed(&seen, &named)));
        }
        for statement in [sql, twin] {
            let seen = record(&fx, statement).await;
            if seen.outcome != "bound" || seen.outputs != counted {
                found.push(listed(&seen, statement));
            }
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[test]
fn todays_nanosecond_type_is_found_at_any_depth() {
    let zoned = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC")));
    let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
    let micros = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
    let listed =
        |element: &DataType| DataType::List(Arc::new(Field::new("item", element.clone(), true)));
    let mapped = |value: &DataType| {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", value.clone(), true),
                ])),
                false,
            )),
            false,
        )
    };
    let fielded = |inner: &DataType| {
        DataType::Struct(Fields::from(vec![
            Field::new("i", DataType::Int32, true),
            Field::new("s", listed(&mapped(inner)), true),
        ]))
    };
    let joined = |inner: &DataType| {
        DataType::Union(
            UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("i", DataType::Int32, true),
                    Field::new("t", inner.clone(), true),
                ],
            )
            .expect("union fields"),
            UnionMode::Sparse,
        )
    };
    let encoded =
        |inner: &DataType| DataType::Dictionary(Box::new(DataType::Int32), Box::new(inner.clone()));
    let bare = |inner: &DataType| inner.clone();
    let shapes: [&dyn Fn(&DataType) -> DataType; 6] =
        [&bare, &listed, &mapped, &fielded, &joined, &encoded];
    for shape in shapes {
        assert!(holds_nanos(&shape(&nanos)), "{}", shape(&nanos));
        assert!(holds_nanos(&shape(&zoned)), "{}", shape(&zoned));
        assert!(!holds_nanos(&shape(&micros)), "{}", shape(&micros));
    }
}
