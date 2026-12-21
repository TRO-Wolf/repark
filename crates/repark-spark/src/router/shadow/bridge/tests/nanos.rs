use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{
    ArrayRef, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::dataframe::DataFrame;
use repark_bridge_datafusion::NAMINGS;
use repark_core::{StatementOrigin, TempViewSession};

use super::fixture::{Fixture, bridged, fixture_with, rows, summary};
use crate::router::shadow::Said;
use crate::router::shadow::bind::{Seen, gather, parsed};
use crate::write_options::StatementWriteOptions;

const TICKS: [Option<i64>; 3] = [Some(1_767_323_045_123_456_789), Some(-1), None];

const PROVEN: [&str; 14] = [
    "SELECT id, ns, tzns FROM n",
    "SELECT CAST(NULL AS timestamp_ns) AS v, CAST(NULL AS timestamptz_ns) AS w FROM n",
    "SELECT CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns) AS v, CAST('2026-01-02 03:04:05.123456789' AS timestamptz_ns) AS w",
    "SELECT CAST(ns AS timestamp_ns) AS a, CAST(tzns AS timestamptz_ns) AS b FROM n",
    "SELECT CAST(ns AS timestamptz_ns) AS a, CAST(tzns AS timestamp_ns) AS b FROM n",
    "SELECT CAST(ns AS TIMESTAMP) AS a, CAST(tzns AS TIMESTAMP) AS b FROM n",
    "SELECT CAST(CAST('1969-12-31 23:59:59.999999999' AS timestamp_ns) AS TIMESTAMP) AS v",
    "SELECT CAST(CAST(ns AS TIMESTAMP) AS timestamp_ns) AS v, CAST(CAST(ns AS TIMESTAMP) AS timestamptz_ns) AS w FROM n",
    "SELECT coalesce(ns, NULL) AS a, coalesce(tzns, NULL) AS b FROM n",
    "SELECT coalesce(ns, CAST(NULL AS timestamp_ns)) AS v FROM n",
    "SELECT id, CASE WHEN id > 1 THEN ns ELSE NULL END AS v FROM n",
    "SELECT ns FROM n UNION ALL SELECT NULL",
    "SELECT ns AS v FROM n WHERE id = 2",
    "SELECT CAST(ns AS TIMESTAMP) AS v FROM n ORDER BY id",
];

const REFUSED: [(&str, &str); 14] = [
    (
        "SELECT CAST(NULL AS timestamp_ns) FROM n",
        "the output name of a cast",
    ),
    (
        "SELECT coalesce(ns, CAST(NULL AS timestamp_ns)) FROM n",
        "the output name of a function",
    ),
    (
        "SELECT CAST(ns AS TIMESTAMP), CAST(tzns AS TIMESTAMP) FROM n",
        "the output name of a cast",
    ),
    (
        "SELECT coalesce(ns, NULL), coalesce(tzns, NULL) FROM n",
        "the output name of a function",
    ),
    (
        "SELECT CASE WHEN id > 1 THEN ns END FROM n",
        "the output name of an expression",
    ),
    ("SELECT CAST(ns AS STRING) AS v FROM n", "a cast"),
    ("SELECT CAST(ns AS TIMESTAMP_NTZ) AS v FROM n", "a cast"),
    (
        "SELECT CAST(CAST(id AS BIGINT) AS timestamp_ns) AS v FROM n",
        "a cast",
    ),
    ("SELECT nvl(ns, NULL) AS v FROM n", "a function"),
    ("SELECT ns = ns AS v FROM n", "a function"),
    ("SELECT max(ns) AS v FROM n", "an aggregate or a group key"),
    ("SELECT id FROM n ORDER BY ns", "a sort key"),
    (
        "SELECT coalesce(ns, CAST(NULL AS TIMESTAMP)) AS v FROM n",
        "a refusal",
    ),
    (
        "SELECT ns FROM n UNION SELECT NULL",
        "a distinct set operation",
    ),
];

const WIDE_ROWS: &str = "(1, CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns), CAST('2026-01-02 03:04:05.123456789' AS timestamptz_ns), TIMESTAMP '2026-03-08 03:30:00.5', TIMESTAMP_NTZ '2026-01-01 00:00:00.000001', '2026-01-02 03:04:05.123456789'), (2, NULL, NULL, NULL, NULL, NULL), (3, CAST('1969-12-31 23:59:59.999999999' AS timestamp_ns), CAST('1969-12-31 23:59:59.999999999' AS timestamptz_ns), TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMP_NTZ '2026-11-01 01:30:00.25', '1969-12-31 23:59:59.999999999')";

const UNNAMED: [(&str, &str); 12] = [
    ("CAST({q}ns AS timestamp_ns)", "a cast"),
    ("CAST({q}tzns AS timestamptz_ns)", "a cast"),
    ("CAST({q}ns AS timestamptz_ns)", "a cast"),
    ("CAST({q}tzns AS timestamp_ns)", "a cast"),
    ("CAST({q}ns AS TIMESTAMP)", "a cast"),
    ("CAST({q}tzns AS TIMESTAMP)", "a cast"),
    ("CAST({q}ts AS timestamp_ns)", "a cast"),
    ("CAST({q}ntz AS timestamptz_ns)", "a cast"),
    ("CAST({q}s AS timestamptz_ns)", "a cast"),
    ("coalesce({q}ns, NULL)", "a function"),
    ("coalesce({q}tzns, NULL, NULL)", "a function"),
    (
        "{q}id, CAST({q}ns AS TIMESTAMP), coalesce({q}ns, NULL)",
        "a cast",
    ),
];

const RELATIONS: [(&str, &str); 6] = [
    ("ice.ns.tn", ""),
    ("ice.ns.tn t", ""),
    ("ice.ns.tn t", "t."),
    ("w", ""),
    ("w f", ""),
    ("w f", "f."),
];

const ENDINGS: [&str; 4] = ["", " WHERE id > 0", " LIMIT 5", " ORDER BY id"];

const ALIASED: &str = "{q}id, {q}ns, CAST({q}ns AS TIMESTAMP) AS a, CAST({q}tzns AS timestamp_ns) AS b, coalesce({q}ns, NULL) AS c, CAST({q}ts AS timestamptz_ns) AS d, CAST({q}s AS timestamp_ns) AS e";

fn nanos() -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("ns", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            Field::new(
                "tzns",
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                true,
            ),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3)])),
            Arc::new(TimestampNanosecondArray::from(TICKS.to_vec())),
            Arc::new(TimestampNanosecondArray::from(TICKS.to_vec()).with_timezone("UTC")),
        ],
    )
    .expect("batch")
}

fn wide() -> RecordBatch {
    let micros = vec![Some(1_772_940_600_500_000), Some(-1), None];
    let base = nanos();
    let mut fields: Vec<Field> = base
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    fields.extend([
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        ),
        Field::new(
            "ntz",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("s", DataType::Utf8, true),
    ]);
    let mut columns = base.columns().to_vec();
    columns.extend([
        Arc::new(TimestampMicrosecondArray::from(micros.clone()).with_timezone("UTC")) as ArrayRef,
        Arc::new(TimestampMicrosecondArray::from(micros)) as ArrayRef,
        Arc::new(StringArray::from(vec![
            Some("2026-01-02 03:04:05.123456789"),
            Some("1969-12-31 23:59:59.999999999"),
            None,
        ])) as ArrayRef,
    ]);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("wide batch")
}

pub(super) async fn nanos_fixture() -> Fixture {
    let fx = fixture_with(&[("repark.sql.allowCreateFormatVersion3", "true")]).await;
    fx.session
        .create_or_replace_temp_view("n", vec![nanos()])
        .expect("n");
    fx.session
        .create_or_replace_temp_view("w", vec![wide()])
        .expect("w");
    for sql in [
        "CREATE TABLE ice.ns.tn (id INT, ns TIMESTAMP_NS, tzns TIMESTAMPTZ_NS, ts TIMESTAMP, ntz TIMESTAMP_NTZ, s STRING) USING iceberg TBLPROPERTIES ('format-version' = '3')".to_string(),
        format!("INSERT INTO ice.ns.tn VALUES {WIDE_ROWS}"),
    ] {
        fx.session
            .sql(&sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    fx
}

fn statements(items: &str, endings: &[&str]) -> Vec<String> {
    let mut out = Vec::new();
    for (relation, qualifier) in RELATIONS {
        for ending in endings {
            let items = items.replace("{q}", qualifier);
            out.push(format!("SELECT {items} FROM {relation}{ending}"));
        }
    }
    out
}

type BoundColumn = (String, Option<(String, bool)>, Option<(String, bool)>);

struct Answer {
    rows: Vec<String>,
    names: Vec<String>,
    types: Vec<String>,
}

struct Today {
    answer: Result<Answer, String>,
    bound: Result<Vec<BoundColumn>, String>,
}

async fn answered(result: &datafusion::error::Result<DataFrame>) -> Result<Answer, String> {
    let frame = result.as_ref().map_err(ToString::to_string)?;
    let batches = frame
        .clone()
        .collect()
        .await
        .map_err(|error| error.to_string())?;
    let schema = batches.first().map_or_else(
        || Arc::new(frame.schema().as_arrow().clone()),
        RecordBatch::schema,
    );
    Ok(Answer {
        rows: rows(&batches),
        names: schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect(),
        types: schema
            .fields()
            .iter()
            .map(|field| field.data_type().to_string())
            .collect(),
    })
}

async fn today(fx: &Fixture, sql: &str) -> Today {
    let ctx = fx.session.context();
    let catalogs = fx.session.catalogs_snapshot();
    let temp_views: &dyn TempViewSession = &fx.session;
    let read_only: HashSet<String> = HashSet::new();
    let options = StatementWriteOptions::empty();
    let result = Box::pin(crate::router::execute_on_old_route(
        ctx,
        &catalogs,
        sql,
        &read_only,
        &options,
        Some(temp_views),
    ))
    .await;
    let answer = answered(&result).await;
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
    let (settings, reading) =
        parsed(&seen, sql).unwrap_or_else(|unread| panic!("{sql}: {}", unread.outcome()));
    let Ok(Some(Ok(measured))) = reading else {
        panic!("{sql} parses");
    };
    let world = gather(&seen, &measured, settings).await;
    let bound = world
        .bind(&measured, sql, &result, "Query")
        .and_then(|(columns, held)| held.map(|_| columns))
        .map(|columns| {
            columns
                .into_iter()
                .map(|column| (column.name, column.old, column.new))
                .collect()
        })
        .map_err(|error| error.to_string());
    Today { answer, bound }
}

pub(super) async fn proven(fx: &Fixture, sql: &str, found: &mut Vec<String>) {
    let seen = today(fx, sql).await;
    let answer = match seen.answer {
        Ok(answer) => answer,
        Err(error) => {
            found.push(format!("{sql}: today refuses {error}"));
            return;
        }
    };
    let columns = match seen.bound {
        Ok(columns) => columns,
        Err(error) => {
            found.push(format!("{sql}: refused {error}"));
            return;
        }
    };
    let names: Vec<String> = columns.iter().map(|column| column.0.clone()).collect();
    if names != answer.names {
        found.push(format!(
            "{sql}: bound names {names:?} today {:?}",
            answer.names
        ));
    }
    for (name, old, new) in &columns {
        if old != new {
            found.push(format!("{sql}: {name} today {old:?} bound {new:?}"));
        }
    }
    for naming in NAMINGS {
        let run = bridged(fx, sql, naming).await;
        if summary(&run.outcome) != "bridged" {
            found.push(format!("{naming:?} {sql}: {}", summary(&run.outcome)));
        }
        if run.rows != answer.rows {
            found.push(format!(
                "{naming:?} {sql}: rows {:?} today {:?}",
                run.rows, answer.rows
            ));
        }
        if run.names != answer.names {
            found.push(format!(
                "{naming:?} {sql}: names {:?} today {:?}",
                run.names, answer.names
            ));
        }
        let types: Option<Vec<String>> = run.plan.as_ref().map(|plan| {
            plan.schema()
                .fields()
                .iter()
                .map(|field| field.data_type().to_string())
                .collect()
        });
        if types.as_ref() != Some(&answer.types) {
            found.push(format!(
                "{naming:?} {sql}: types {types:?} today {:?}",
                answer.types
            ));
        }
    }
}

pub(super) async fn not_yet(fx: &Fixture, sql: &str, reason: &str, found: &mut Vec<String>) {
    let seen = today(fx, sql).await;
    let want = format!("{reason} over a nanosecond timestamp");
    match seen.bound {
        Err(error) if error.contains(&want) => {}
        other => found.push(format!(
            "{sql}: {other:?} today {:?}",
            seen.answer.map(|answer| answer.names)
        )),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nanosecond_shape_binds_and_bridges_to_the_answer_of_todays_route() {
    let fx = nanos_fixture().await;
    let mut found = Vec::new();
    for sql in PROVEN {
        proven(&fx, sql, &mut found).await;
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nanosecond_shape_not_yet_proven_stays_unbound_with_its_reason() {
    let fx = nanos_fixture().await;
    let mut found = Vec::new();
    for (sql, reason) in REFUSED {
        not_yet(&fx, sql, reason, &mut found).await;
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unaliased_cast_or_coalesce_over_a_nanosecond_column_is_not_yet_named_in_any_relation() {
    let fx = nanos_fixture().await;
    let mut found = Vec::new();
    for (items, shape) in UNNAMED {
        let reason = format!("the output name of {shape}");
        for sql in statements(items, &ENDINGS) {
            not_yet(&fx, &sql, &reason, &mut found).await;
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aliased_cast_over_a_nanosecond_column_binds_with_the_name_rows_and_type_of_todays_route()
 {
    let fx = nanos_fixture().await;
    let mut found = Vec::new();
    for sql in statements(ALIASED, &ENDINGS) {
        proven(&fx, &sql, &mut found).await;
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_unaliased_casts_of_one_view_column_stay_unbound_where_todays_route_refuses_the_names()
{
    let fx = nanos_fixture().await;
    let mut found = Vec::new();
    for ending in ENDINGS {
        let sql = format!("SELECT CAST(ns AS timestamp_ns), CAST(ns AS TIMESTAMP) FROM w{ending}");
        not_yet(&fx, &sql, "the output name of a cast", &mut found).await;
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cast_of_a_nanosecond_value_to_timestamp_floors_before_the_epoch() {
    let fx = nanos_fixture().await;
    for naming in NAMINGS {
        let run = bridged(
            &fx,
            "SELECT CAST(ns AS TIMESTAMP) AS v FROM n WHERE id = 2",
            naming,
        )
        .await;
        assert_eq!(
            run.rows,
            vec!["1969-12-31T23:59:59.999999Z".to_string()],
            "{naming:?}"
        );
    }
}
