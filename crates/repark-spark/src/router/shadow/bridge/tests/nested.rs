use datafusion::arrow::datatypes::DataType as ArrowType;
use repark_bridge_datafusion::{NAMINGS, Naming, Statement};
use repark_functions::ansi::SparkAnsiConfig;
use repark_types::DataType;

use std::sync::Arc;

use repark_core::{ReparkSession, SqlDialect};

use super::fixture::{Answer, Fixture, bound, bridged, expect, fixture, rows, summary};
use super::nested_answers::NESTED;
use crate::dialect::engine_shadow::{SHADOW_DIR_KEY, SHADOW_KEY};
use crate::{SparkDialect, SparkExtension};

const TODAY: [(&str, &str); 5] = [
    (
        "SELECT named_struct('a', 1, 'b', 'x') AS s",
        "struct<a:int,b:string> NOT NULL",
    ),
    ("SELECT array(1, 2, 3) AS a", "array<int> NOT NULL"),
    (
        "SELECT named_struct('a', coalesce(k, 0), 'b', k) AS s FROM VALUES (1), (NULL) AS t(k)",
        "struct<a:int,b:int> NOT NULL",
    ),
    ("SELECT map('a', 1) AS m", "map<string,int> NOT NULL"),
    (
        "SELECT array(named_struct('b', 2, 'a', 1)) AS a",
        "array<struct<b:int,a:int>> NOT NULL",
    ),
];

const TODAY_DEPARTS: [(&str, &[&str]); 1] = [("SELECT struct(1, 'a') AS s", &["{c0: 1, c1: a}"])];

fn marked(data_type: &DataType, nullable: bool) -> String {
    let shown = if let DataType::Struct(fields) = data_type {
        let inner: Vec<String> = fields
            .iter()
            .map(|field| {
                format!(
                    "{}:{}",
                    field.name(),
                    marked(field.data_type(), field.nullable())
                )
            })
            .collect();
        format!("struct<{}>", inner.join(","))
    } else if let DataType::Array {
        element,
        contains_null,
    } = data_type
    {
        format!("array<{}>", marked(element, *contains_null))
    } else if let DataType::Map {
        key,
        value,
        value_contains_null,
    } = data_type
    {
        format!(
            "map<{},{}>",
            marked(key, true),
            marked(value, *value_contains_null)
        )
    } else {
        data_type.simple_string()
    };
    if nullable {
        shown
    } else {
        format!("{shown} NOT NULL")
    }
}

pub(super) fn arrow_marked(data_type: &ArrowType, nullable: bool) -> String {
    let shown = if let ArrowType::Struct(fields) = data_type {
        let inner: Vec<String> = fields
            .iter()
            .map(|field| {
                format!(
                    "{}:{}",
                    field.name(),
                    arrow_marked(field.data_type(), field.is_nullable())
                )
            })
            .collect();
        format!("struct<{}>", inner.join(","))
    } else if let ArrowType::List(item) = data_type {
        format!(
            "array<{}>",
            arrow_marked(item.data_type(), item.is_nullable())
        )
    } else if let ArrowType::Map(entries, _) = data_type
        && let ArrowType::Struct(pair) = entries.data_type()
        && let [key, value] = &pair.iter().collect::<Vec<_>>()[..]
    {
        format!(
            "map<{},{}>",
            arrow_marked(key.data_type(), true),
            arrow_marked(value.data_type(), value.is_nullable())
        )
    } else {
        [
            (ArrowType::Int32, "int"),
            (ArrowType::Int64, "bigint"),
            (ArrowType::Utf8, "string"),
            (ArrowType::Null, "void"),
        ]
        .iter()
        .find(|(leaf, _)| leaf == data_type)
        .map_or_else(|| data_type.to_string(), |(_, name)| (*name).to_string())
    };
    if nullable {
        shown
    } else {
        format!("{shown} NOT NULL")
    }
}

fn set_ansi(fx: &Fixture, ansi: bool) {
    let state = fx.session.context().state_ref();
    let mut state = state.write();
    state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<SparkAnsiConfig>()
        .expect("the session's ansi carrier")
        .enabled = ansi;
}

async fn bound_schema(fx: &Fixture, sql: &str) -> Vec<String> {
    let (_, statement) = bound(fx, sql).await;
    let Statement::Query(query) = &statement else {
        panic!("{sql} is not a query");
    };
    query
        .input
        .shows()
        .iter()
        .map(|shown| marked(shown.data_type, shown.nullable))
        .collect()
}

async fn today(fx: &Fixture, sql: &str) -> (Vec<String>, Vec<String>) {
    let frame = fx
        .session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let schema: Vec<String> = frame
        .schema()
        .fields()
        .iter()
        .map(|field| arrow_marked(field.data_type(), field.is_nullable()))
        .collect();
    let batches = frame
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    (schema, rows(&batches))
}

async fn differences(fx: &Fixture, answer: &Answer, ansi: bool) -> Vec<String> {
    let mut found = Vec::new();
    let mut note = |what: String| found.push(format!("ansi {ansi} {}: {what}", answer.sql));
    let schema = bound_schema(fx, answer.sql).await;
    if schema != answer.types {
        note(format!("bound {schema:?}"));
    }
    let (_, todays) = today(fx, answer.sql).await;
    let departs = TODAY_DEPARTS
        .iter()
        .find(|(sql, _)| *sql == answer.sql)
        .map_or(answer.spark, |(_, rows)| *rows);
    if todays != expect(departs) {
        note(format!("today's rows {todays:?}"));
    }
    for naming in NAMINGS {
        let seen = bridged(fx, answer.sql, naming).await;
        let outcome = summary(&seen.outcome);
        if outcome != answer.outcome {
            note(format!("{naming:?} outcome {outcome}"));
        }
        let Some(plan) = &seen.plan else {
            note(format!("{naming:?} not planned"));
            continue;
        };
        let planned: Vec<String> = plan
            .schema()
            .fields()
            .iter()
            .map(|field| arrow_marked(field.data_type(), field.is_nullable()))
            .collect();
        if planned != answer.types {
            note(format!("{naming:?} bridged schema {planned:?}"));
        }
        if seen.rows != expect(answer.spark) {
            note(format!("{naming:?} rows {:?}", seen.rows));
        }
        if seen.names != answer.names {
            note(format!("{naming:?} names {:?}", seen.names));
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_constructors_bridge_with_sparks_nullability_at_every_depth() {
    let fx = fixture().await;
    let mut found = Vec::new();
    for ansi in [true, false] {
        set_ansi(&fx, ansi);
        for answer in &NESTED {
            found.extend(differences(&fx, answer, ansi).await);
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn todays_route_keeps_todays_nested_flags_after_the_bridge_runs() {
    let fx = fixture().await;
    for round in 0..2 {
        for (sql, expected) in TODAY {
            let (schema, _) = today(&fx, sql).await;
            assert_eq!(schema, [expected], "round {round}: {sql}");
            let seen = bridged(&fx, sql, Naming::Hash).await;
            assert_eq!(summary(&seen.outcome), "bridged", "{sql}");
        }
    }
}

fn shadowed(dir: &std::path::Path) -> ReparkSession {
    ReparkSession::builder()
        .with_extension(Arc::new(SparkExtension))
        .with_sql_dialect(Arc::new(SparkDialect) as Arc<dyn SqlDialect>)
        .config(SHADOW_KEY, "bind")
        .config(SHADOW_DIR_KEY, dir.to_str().expect("utf-8 dir"))
        .build()
        .expect("session")
}

pub(super) fn recorded(dir: &std::path::Path) -> String {
    let mut text = String::new();
    for entry in std::fs::read_dir(dir).expect("records").flatten() {
        text.push_str(&std::fs::read_to_string(entry.path()).unwrap_or_default());
    }
    text
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn todays_route_keeps_todays_nested_flags_with_the_shadow_binding_each_statement() {
    let dir = tempfile::TempDir::new().expect("dir");
    let session = shadowed(dir.path());
    for round in 0..3 {
        for (sql, expected) in TODAY {
            let frame = session
                .sql_from_user(sql, sql)
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            let schema: Vec<String> = frame
                .schema()
                .fields()
                .iter()
                .map(|field| arrow_marked(field.data_type(), field.is_nullable()))
                .collect();
            assert_eq!(schema, [expected], "round {round}: {sql}");
            frame
                .collect()
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }
    assert!(
        recorded(dir.path()).contains("bridged"),
        "{}",
        recorded(dir.path())
    );
}
