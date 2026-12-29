use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int32Array, RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::{Field, Schema, TimestampMicrosecondType};
use datafusion::execution::SessionStateBuilder;
use datafusion::optimizer::Analyzer;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::instant_ts::{ltz_timestamp_type, ntz_timestamp_type};
use crate::timestamp_type::{SparkTimestampType, with_spark_timestamp_type};

const NEW_YORK: &str = "America/New_York";
const GAP_WALL: i64 = 1_710_037_800_000_000;
const OVERLAP_WALL: i64 = 1_730_597_400_000_000;
const GAP_INSTANT: i64 = 1_710_055_800_000_000;
const OVERLAP_EARLIER: i64 = 1_730_611_800_000_000;
const JUNE_INSTANT: i64 = 1_717_257_600_000_000;
const TEXTS: &str = "(VALUES ('2024-03-10 02:30:00'), ('2024-11-03 01:30:00'), \
                     ('2024-03-10 02:30:00 America/New_York'), (' 2024-03-10 02:30:00'), \
                     ('2024-03-10T02:30'), ('garbage'), (NULL)) AS t(s)";

fn table() -> RecordBatch {
    let tagged = HashMap::from([("PARQUET:field_id".to_string(), "3".to_string())]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("rid", arrow::datatypes::DataType::Int32, false),
        Field::new("n", ntz_timestamp_type(), true),
        Field::new("l", ltz_timestamp_type(), true).with_metadata(tagged),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![1, 2])),
        Arc::new(TimestampMicrosecondArray::from(vec![
            GAP_WALL,
            OVERLAP_WALL,
        ])),
        Arc::new(
            TimestampMicrosecondArray::from(vec![GAP_INSTANT, JUNE_INSTANT]).with_timezone("UTC"),
        ),
    ];
    RecordBatch::try_new(schema, columns).unwrap_or_else(|error| panic!("table: {error}"))
}

fn context(session_type: SparkTimestampType, ansi: bool) -> SessionContext {
    let config = crate::ansi::with_spark_ansi_config(
        crate::session_time_zone::with_session_time_zone(SessionConfig::new(), NEW_YORK),
        ansi,
    );
    let rules = crate::analyzer_rules_with_higher_order_preparation(Analyzer::new().rules)
        .unwrap_or_else(|error| panic!("rules: {error}"));
    let state = SessionStateBuilder::new()
        .with_type_planner(crate::spark_type_planner())
        .with_config(with_spark_timestamp_type(config, session_type))
        .with_default_features()
        .with_analyzer_rules(rules)
        .build();
    let ctx = SessionContext::new_with_state(state);
    crate::register_all(&ctx);
    for rule in crate::analyzer_rules() {
        ctx.add_analyzer_rule(rule);
    }
    ctx.register_batch("t", table())
        .unwrap_or_else(|error| panic!("register: {error}"));
    ctx
}

async fn answer(ctx: &SessionContext, sql: &str) -> datafusion::error::Result<Vec<ArrayRef>> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let Some(first) = batches.first() else {
        panic!("{sql}: no batch");
    };
    (0..first.num_columns())
        .map(|index| {
            let parts: Vec<&dyn Array> = batches
                .iter()
                .map(|batch| batch.column(index).as_ref())
                .collect();
            Ok(arrow::compute::concat(&parts)?)
        })
        .collect()
}

async fn first_column(ctx: &SessionContext, sql: &str) -> ArrayRef {
    let columns = answer(ctx, sql)
        .await
        .unwrap_or_else(|error| panic!("run `{sql}`: {error}"));
    Arc::clone(&columns[0])
}

fn ticks(array: &ArrayRef) -> Vec<Option<i64>> {
    let micros = array.as_primitive::<TimestampMicrosecondType>();
    (0..micros.len())
        .map(|row| micros.is_valid(row).then(|| micros.value(row)))
        .collect()
}

#[tokio::test]
async fn a_string_cast_to_ntz_keeps_sparks_wall_in_every_session_kind() {
    let walls = vec![
        Some(GAP_WALL),
        Some(OVERLAP_WALL),
        Some(GAP_WALL),
        Some(GAP_WALL),
        Some(GAP_WALL),
        None,
        None,
    ];
    for session_type in [SparkTimestampType::Ltz, SparkTimestampType::Ntz] {
        let ctx = context(session_type, false);
        for function in [
            "__repark_cast_timestamp_ntz__",
            "__repark_try_cast_timestamp_ntz__",
        ] {
            let sql = format!("SELECT {function}(s) AS v FROM {TEXTS}");
            let column = first_column(&ctx, &sql).await;
            assert_eq!(column.data_type(), &ntz_timestamp_type(), "{sql}");
            assert_eq!(ticks(&column), walls, "{session_type:?} {sql}");
        }
    }
}

#[tokio::test]
async fn an_ansi_string_cast_to_ntz_refuses_an_unreadable_text_by_name() {
    for session_type in [SparkTimestampType::Ltz, SparkTimestampType::Ntz] {
        let ctx = context(session_type, true);
        let sql = format!("SELECT __repark_cast_timestamp_ntz__(s) AS v FROM {TEXTS}");
        let error = answer(&ctx, &sql)
            .await
            .expect_err("garbage refuses with ANSI");
        let message = error.to_string();
        assert!(message.contains("CAST_INVALID_INPUT"), "{message}");
        assert!(message.contains("TIMESTAMP_NTZ"), "{message}");
        let tried = format!("SELECT __repark_try_cast_timestamp_ntz__(s) AS v FROM {TEXTS}");
        let column = first_column(&ctx, &tried).await;
        assert_eq!(ticks(&column)[5], None, "{session_type:?}");
    }
}

#[tokio::test]
async fn a_bare_timestamp_cast_of_a_string_keeps_the_wall_in_a_session_built_with_ntz() {
    let ctx = context(SparkTimestampType::Ntz, false);
    let sql = "SELECT CAST(s AS TIMESTAMP) AS v FROM (VALUES \
               ('2024-03-10 02:30:00 America/New_York'), (' 2024-03-10 02:30:00'), \
               ('2024-11-03 01:30:00')) AS t(s)";
    let column = first_column(&ctx, sql).await;
    assert_eq!(column.data_type(), &ntz_timestamp_type());
    assert_eq!(
        ticks(&column),
        vec![Some(GAP_WALL), Some(GAP_WALL), Some(OVERLAP_WALL)]
    );
    let literal = "SELECT CAST('2024-03-10 02:30:00' AS TIMESTAMP) AS v";
    let frame = ctx
        .sql(literal)
        .await
        .unwrap_or_else(|error| panic!("plan: {error}"));
    assert!(!frame.schema().field(0).is_nullable(), "a literal wall");
    let column = first_column(&ctx, literal).await;
    assert_eq!(ticks(&column), vec![Some(GAP_WALL)]);
}

#[tokio::test]
async fn an_explicit_ltz_cast_keeps_its_type_in_a_session_built_with_ntz() {
    for session_type in [SparkTimestampType::Ltz, SparkTimestampType::Ntz] {
        let ctx = context(session_type, false);
        let sql = "SELECT CAST(s AS TIMESTAMP_LTZ) AS v FROM (VALUES \
                   ('2024-03-10 02:30:00'), ('2024-11-03 01:30:00')) AS t(s)";
        let column = first_column(&ctx, sql).await;
        assert_eq!(
            column.data_type(),
            &ltz_timestamp_type(),
            "{session_type:?}"
        );
        assert_eq!(
            ticks(&column),
            vec![Some(GAP_INSTANT), Some(OVERLAP_EARLIER)],
            "{session_type:?}"
        );
    }
}

#[tokio::test]
async fn a_wall_beside_an_instant_is_read_in_the_session_zone_when_built_with_ntz() {
    let ctx = context(SparkTimestampType::Ntz, false);
    for sql in [
        "SELECT CASE WHEN rid > 0 THEN n ELSE l END AS v FROM t ORDER BY rid",
        "SELECT coalesce(n, l) AS v FROM t ORDER BY rid",
        "SELECT v FROM (SELECT rid, n AS v FROM t UNION ALL SELECT rid + 10 AS rid, l AS v FROM t) \
         ORDER BY rid LIMIT 2",
        "SELECT CASE WHEN rid > 0 THEN n ELSE CAST('2024-06-01 12:00:00' AS TIMESTAMP_LTZ) END \
         AS v FROM t ORDER BY rid",
    ] {
        let column = first_column(&ctx, sql).await;
        assert_eq!(column.data_type(), &ltz_timestamp_type(), "{sql}");
        assert_eq!(
            ticks(&column),
            vec![Some(GAP_INSTANT), Some(OVERLAP_EARLIER)],
            "{sql}"
        );
    }
    let joined = first_column(
        &ctx,
        "SELECT a.rid FROM t a JOIN t b ON a.n = b.l ORDER BY a.rid",
    )
    .await;
    assert_eq!(
        joined
            .as_primitive::<arrow::datatypes::Int32Type>()
            .values(),
        &[1]
    );
    let listed = first_column(&ctx, "SELECT n IN (l) AS v FROM t ORDER BY rid").await;
    let flags = listed.as_boolean();
    assert_eq!((flags.value(0), flags.value(1)), (true, false));
}

#[tokio::test]
async fn the_written_type_of_a_cast_leaves_the_planned_field_alone() {
    for session_type in [SparkTimestampType::Ltz, SparkTimestampType::Ntz] {
        let ctx = context(session_type, false);
        for written in ["TIMESTAMP", "TIMESTAMP_LTZ"] {
            if session_type == SparkTimestampType::Ntz && written == "TIMESTAMP" {
                continue;
            }
            let sql = format!(
                "SELECT k, count(*) AS c FROM (SELECT CAST(l AS {written}) AS k FROM t) \
                 GROUP BY k ORDER BY k"
            );
            let column = first_column(&ctx, &sql).await;
            assert_eq!(
                ticks(&column),
                vec![Some(GAP_INSTANT), Some(JUNE_INSTANT)],
                "{session_type:?} {sql}"
            );
        }
    }
}

#[tokio::test]
async fn an_ntz_literal_beside_the_epoch_is_a_wall() {
    let ctx = context(SparkTimestampType::Ltz, false);
    let column = first_column(&ctx, "SELECT __repark_timestamp_ntz__(0) AS v").await;
    assert_eq!(column.data_type(), &ntz_timestamp_type());
    assert_eq!(ticks(&column), vec![Some(0)]);
    let column = first_column(&ctx, "SELECT __repark_timestamp_ntz__(-1) AS v").await;
    assert_eq!(ticks(&column), vec![Some(-1)]);
}

#[test]
fn a_typed_timestamp_literal_is_an_instant_exactly_where_spark_reads_a_valid_zone() {
    use crate::timestamp_ntz_cast::{TimestampLiteralText, timestamp_literal_text};
    let kept = [
        "2024-11-03 06:00:00",
        "2024-11-03",
        "2024-11-03T06:00:00",
        "2024-11-03 06:00",
        "now",
        "today",
        "epoch",
        "T06:00:00Z",
    ];
    let instants = [
        "2024-11-03 06:00:00 UTC",
        "2024-11-03 06:00:00UTC",
        "2024-11-03 06:00:00 GMT",
        "2024-11-03 06:00:00 UT",
        "2024-11-03 06:00:00Z",
        "2024-11-03 06:00:00 Z",
        "2024-11-03 06:00:00.123456Z",
        "2024-11-03 06:00:00.5Z",
        "2024-11-03T06:00:00Z",
        "2024-11-03T06:00:00.123Z",
        "2024-11-03 06:00:00+00:00",
        "2024-11-03 06:00:00 +00:00",
        "2024-11-03 06:00:00+05:30",
        "2024-11-03 06:00:00 +05:30",
        "2024-11-03 06:00:00-08:00",
        "2024-11-03 06:00:00 -08:00",
        "2024-11-03 06:00:00+0530",
        "2024-11-03 06:00:00+05",
        "2024-11-03 06:00:00+5",
        "2024-11-03 06:00:00+05:30:15",
        "2024-11-03T06:00:00+05:30",
        "2024-11-03 06:00:00 GMT+05:30",
        "2024-11-03 06:00:00 GMT-8",
        "2024-11-03 06:00:00 UTC+01:00",
        "2024-11-03 06:00:00 UT+01:00",
        "2024-11-03 06:00:00GMT+05:30",
        "2024-11-03 06:00:00 America/New_York",
        "2024-11-03 06:00:00America/New_York",
        "2024-11-03 06:00:00 Asia/Kolkata",
        "2024-11-03 06:00:00 Etc/GMT+5",
        "2024-11-03 06:00:00 EST",
        "2024-11-03 06:00:00 PST",
        "2024-11-03 06:00:00 IST",
        "2024-11-03 06:00:00 CET",
        "2024-11-03 06:00:00 JST",
        "  2024-11-03 06:00:00 UTC  ",
        "2024-11-03 06:00:00.123456 UTC",
        "2024-11-03 06:00:00.123456+05:30",
        "2024-11-03T06:00:00.5-03:30",
    ];
    let invalid_zones = [
        ("2024-11-03 06:00:00 utc", "utc"),
        ("2024-11-03 06:00:00z", "z"),
        ("2024-11-03 06:00:00 america/new_york", "america/new_york"),
        ("2024-11-03 06:00:00 Foo/Bar", "Foo/Bar"),
        ("2024-11-03 06:00:00 XYZ", "XYZ"),
        ("2024-11-03 06:00:00[UTC]", "[UTC]"),
    ];
    let unreadable = [
        "2024-11-03 06:00 UTC",
        "2024-11-03 UTC",
        "2024-11-03Z",
        "abc",
        "",
        "06:00:00",
    ];
    for text in kept {
        assert_eq!(
            timestamp_literal_text(text),
            TimestampLiteralText::Kept,
            "{text}"
        );
    }
    for text in instants {
        assert_eq!(
            timestamp_literal_text(text),
            TimestampLiteralText::Instant,
            "{text}"
        );
    }
    for (text, zone) in invalid_zones {
        assert_eq!(
            timestamp_literal_text(text),
            TimestampLiteralText::InvalidZone(zone),
            "{text}"
        );
    }
    for text in unreadable {
        assert_eq!(
            timestamp_literal_text(text),
            TimestampLiteralText::Unreadable,
            "{text}"
        );
    }
}
