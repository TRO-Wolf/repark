use std::sync::Arc;

use datafusion::arrow::array::{
    Array, AsArray, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{
    DataType, Field, Int32Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use repark_core::ReparkSession;
use repark_functions::timestamp_type::SPARK_SQL_TIMESTAMP_TYPE_KEY;
use repark_spark::{SparkDialect, SparkExtension};

const GAP_WALL: i64 = 1_710_037_800_000_000;
const GAP_FORWARD_WALL: i64 = 1_710_041_400_000_000;
const AFTER_GAP: i64 = 1_710_057_600_000_000;
const OVERLAP_WALL: i64 = 1_730_597_400_000_000;
const OVERLAP_LATE: i64 = 1_730_615_400_000_000;
const SUMMER_WALL: i64 = 1_717_243_200_000_000;
const SUMMER_INSTANT: i64 = 1_717_257_600_000_000;
const ZONED_TEXT_INSTANT: i64 = 1_710_055_800_000_000;
const AUTUMN_WALL: i64 = 1_730_595_599_000_000;
const ZONED_TEXT_WALL: i64 = 1_710_043_200_000_000;
const GREGORIAN_START: i64 = -12_219_292_800_000_000;
const LAST_YEAR_WALL: i64 = 253_402_191_000_000_000;

pub(super) fn rows() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new(
            "l",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                GAP_WALL,
                GAP_FORWARD_WALL,
                OVERLAP_WALL,
                SUMMER_WALL,
            ])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![
                    AFTER_GAP,
                    AFTER_GAP,
                    OVERLAP_LATE,
                    SUMMER_INSTANT,
                ])
                .with_timezone("UTC"),
            ),
        ],
    )
    .expect("rows")
}

pub(super) fn built(ansi: &str) -> ReparkSession {
    let session = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("spark.sql.session.timeZone", "America/New_York")
        .config(SPARK_SQL_TIMESTAMP_TYPE_KEY, "TIMESTAMP_NTZ")
        .config("spark.sql.ansi.enabled", ansi)
        .build()
        .expect("session");
    session
        .context()
        .register_batch("t", rows())
        .expect("register");
    session
}

pub(super) async fn collected(session: &ReparkSession, sql: &str) -> Vec<RecordBatch> {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run `{sql}`: {error}"))
}

pub(super) async fn ids(session: &ReparkSession, sql: &str) -> Vec<i32> {
    let mut ids = Vec::new();
    for batch in collected(session, sql).await {
        ids.extend(batch.column(0).as_primitive::<Int32Type>().iter().flatten());
    }
    ids.sort_unstable();
    ids
}

async fn optimized(session: &ReparkSession, sql: &str) -> String {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .into_optimized_plan()
        .unwrap_or_else(|error| panic!("optimize `{sql}`: {error}"))
        .display_indent()
        .to_string()
}

async fn physical_text(session: &ReparkSession, sql: &str) -> String {
    let plan = session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|error| panic!("physical `{sql}`: {error}"));
    datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string()
}

#[tokio::test]
async fn a_join_of_an_instant_made_from_a_wall_with_a_constant_wall_column_matches_that_wall_only()
{
    for ansi in ["false", "true"] {
        let session = built(ansi);
        let left = "(SELECT id, CAST(n AS TIMESTAMP_LTZ) AS v FROM t) p";
        let right = "(SELECT id AS y, TIMESTAMP_NTZ '2024-03-10 03:30:00' AS v FROM t) q";
        for sql in [
            format!("SELECT p.id FROM {left} JOIN {right} ON p.v = q.v"),
            format!("SELECT p.id FROM {left} JOIN {right} USING (v)"),
            format!("SELECT p.id FROM {left} RIGHT JOIN {right} USING (v)"),
        ] {
            assert_eq!(ids(&session, &sql).await, vec![2, 2, 2, 2], "{sql}");
        }
        let sql = format!("SELECT v FROM {left} RIGHT JOIN {right} USING (v)");
        for batch in collected(&session, &sql).await {
            assert_eq!(
                batch.schema().field(0).data_type(),
                &DataType::Timestamp(TimeUnit::Microsecond, None),
                "{sql}"
            );
        }
    }
}

#[tokio::test]
async fn a_nullif_keeps_its_first_arguments_type_beside_an_instant() {
    let session = built("false");
    let sql = "SELECT id, nullif(n, l) AS c FROM t ORDER BY id";
    let mut values = Vec::new();
    for batch in collected(&session, sql).await {
        assert_eq!(
            batch.schema().field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None),
            "{sql}"
        );
        let column = batch.column(1).as_primitive::<TimestampMicrosecondType>();
        values.extend(column.iter());
    }
    assert_eq!(
        values,
        vec![
            Some(GAP_WALL),
            Some(GAP_FORWARD_WALL),
            Some(OVERLAP_WALL),
            None
        ]
    );
    let sql = "SELECT unix_timestamp(nullif(n, TIMESTAMP_LTZ '2000-01-01 00:00:00 UTC')) AS c FROM t ORDER BY id";
    let mut seconds = Vec::new();
    for batch in collected(&session, sql).await {
        seconds.extend(batch.column(0).as_primitive::<Int64Type>().iter().flatten());
    }
    assert_eq!(
        seconds,
        vec![
            GAP_WALL / 1_000_000,
            GAP_FORWARD_WALL / 1_000_000,
            OVERLAP_WALL / 1_000_000,
            SUMMER_WALL / 1_000_000
        ]
    );
}

#[tokio::test]
async fn an_nvl_holding_text_beside_a_coalesce_of_timestamps_keeps_the_text() {
    let session = built("false");
    let sql = "SELECT nvl(nvl(CAST(CASE WHEN id > 9 THEN n END AS TIMESTAMP_NTZ), \
               CAST(CASE WHEN id > 9 THEN l END AS TIMESTAMP_LTZ)), \
               '2024-10-05 15:30:00.000000+00:00') AS c FROM t";
    let mut texts = Vec::new();
    for batch in collected(&session, sql).await {
        let column = batch.column(0).as_string::<i32>();
        texts.extend(column.iter().map(|value| value.map(str::to_owned)));
    }
    assert_eq!(
        texts,
        vec![Some("2024-10-05 15:30:00.000000+00:00".to_owned()); 4]
    );
}

#[tokio::test]
async fn a_window_partitioned_or_ordered_by_a_wall_beside_an_instant_plans() {
    for ansi in ["false", "true"] {
        let session = built(ansi);
        for sql in [
            "SELECT id, count(*) OVER (PARTITION BY n > l) AS c FROM t",
            "SELECT id, count(*) OVER (PARTITION BY n BETWEEN TIMESTAMP_LTZ '2024-01-01 00:00:00 UTC' AND l) AS c FROM t",
            "SELECT id, row_number() OVER (ORDER BY n > l, id) AS c FROM t",
        ] {
            let batches = collected(&session, sql).await;
            let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(total, 4, "{sql}");
        }
        let sql = "SELECT id, count(*) OVER (PARTITION BY n > l) AS c FROM t ORDER BY id";
        let mut counts = Vec::new();
        for batch in collected(&session, sql).await {
            counts.extend(batch.column(1).as_primitive::<Int64Type>().iter().flatten());
        }
        assert_eq!(counts, vec![4, 4, 4, 4], "{sql}");
    }
}

#[tokio::test]
async fn an_in_list_of_one_or_many_instant_constants_beside_a_wall_column_reaches_the_scan() {
    let session = built("false");
    let one = "SELECT id FROM t WHERE n IN (TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC')";
    let shown = optimized(&session, one).await;
    assert!(
        shown.contains("t.n = TimestampMicrosecond(1730597400000000, None)"),
        "{one}\n{shown}"
    );
    let members: Vec<String> = (0..33)
        .map(|day| format!("TIMESTAMP_LTZ '2024-06-01 16:00:00 UTC' + INTERVAL {day} DAYS"))
        .collect();
    let many = format!("SELECT id FROM t WHERE n IN ({})", members.join(", "));
    let shown = optimized(&session, &many).await;
    assert!(!shown.contains("zone_seam"), "{many}\n{shown}");
    assert_eq!(ids(&session, &many).await, vec![4], "{many}");
}

#[tokio::test]
async fn a_correlated_exists_of_a_wall_beside_an_instant_keeps_hash_keys() {
    let session = built("false");
    let sql = "SELECT b.id FROM t b WHERE EXISTS (SELECT 1 FROM t a WHERE a.n = b.l)";
    let shown = physical_text(&session, sql).await;
    assert!(
        shown.contains("HashJoinExec") && !shown.contains("NestedLoopJoinExec"),
        "{sql}\n{shown}"
    );
    assert_eq!(ids(&session, sql).await, vec![4], "{sql}");
    let explained = optimized(&session, sql).await;
    assert!(
        !explained.contains("__repark_wall_bound__"),
        "{sql}\n{explained}"
    );
}

#[tokio::test]
async fn a_try_cast_of_zoned_text_to_an_instant_stays_nullable() {
    for ansi in ["false", "true"] {
        let session = built(ansi);
        for text in [
            "2024-03-10T02:30:00Z",
            "2024-11-03 01:30:00 EST",
            "2024-11-03 01:30:00-05:00",
            "0001-01-01 00:00:00 +14:00",
        ] {
            let sql = format!("SELECT TRY_CAST('{text}' AS TIMESTAMP_LTZ) AS c");
            let frame = session
                .sql(&sql)
                .await
                .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"));
            assert!(frame.schema().field(0).is_nullable(), "{sql}");
            for batch in collected(&session, &sql).await {
                assert_eq!(batch.column(0).null_count(), 0, "{sql}");
            }
        }
    }
}

#[tokio::test]
async fn a_select_expr_name_shows_the_comparison_and_not_an_internal_call() {
    let session = built("false");
    session
        .context()
        .register_batch("__repark_selx_1", rows())
        .expect("register");
    for (sql, tail) in [
        (
            "SELECT id, n > current_timestamp() - INTERVAL 800 DAYS FROM __repark_selx_1",
            None,
        ),
        ("SELECT id, n > l FROM __repark_selx_1", Some(".n > l)")),
        (
            "SELECT id, n > TIMESTAMP_LTZ '2024-01-01 00:00:00 UTC' FROM __repark_selx_1",
            Some(".n > TIMESTAMP '2023-12-31 19:00:00')"),
        ),
    ] {
        let frame = session
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"));
        let name = frame.schema().field(1).name().clone();
        assert!(
            !name.contains("__repark_wall_bound__") && !name.contains("__repark_zone_seam__"),
            "{sql}: {name}"
        );
        assert!(name.starts_with('('), "{sql}: {name}");
        if let Some(tail) = tail {
            assert!(name.ends_with(tail), "{sql}: {name}");
        }
    }
}

#[tokio::test]
async fn a_cast_of_rendered_timestamp_text_keeps_its_input_nullability_in_a_default_session() {
    let sql = "SELECT id, CAST(nvl(nvl(make_timestamp_ntz(2024, 3, 10, 2, 30, 0), \
               TRY_CAST(l AS TIMESTAMP)), TIMESTAMP '2024-09-08 03:30:00.000000 GMT') \
               AS TIMESTAMP_NTZ) AS c FROM t";
    for ansi in ["false", "true"] {
        let session = ReparkSession::builder()
            .with_sql_dialect(Arc::new(SparkDialect))
            .with_extension(Arc::new(SparkExtension))
            .config("spark.sql.session.timeZone", "America/New_York")
            .config("spark.sql.ansi.enabled", ansi)
            .build()
            .expect("session");
        session
            .context()
            .register_batch("t", rows())
            .expect("register");
        let frame = session
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"));
        assert!(!frame.schema().field(1).is_nullable(), "{sql}");
        let mut walls = Vec::new();
        for batch in frame
            .collect()
            .await
            .unwrap_or_else(|error| panic!("run `{sql}`: {error}"))
        {
            let column = batch.column(1).as_primitive::<TimestampMicrosecondType>();
            walls.extend(column.iter());
        }
        assert_eq!(walls, vec![Some(GAP_FORWARD_WALL); 4], "{sql}");
    }
}

#[tokio::test]
async fn a_coalesce_over_a_try_cast_of_zoned_text_keeps_its_nullability_in_a_default_session() {
    let sql = "SELECT id, coalesce(TRY_CAST('2024-03-10 07:30:00 UTC' AS TIMESTAMP_LTZ), \
               TIMESTAMP_NTZ '2024-11-03 01:30:00') AS c FROM t";
    for ansi in ["false", "true"] {
        let session = ReparkSession::builder()
            .with_sql_dialect(Arc::new(SparkDialect))
            .with_extension(Arc::new(SparkExtension))
            .config("spark.sql.session.timeZone", "America/New_York")
            .config("spark.sql.ansi.enabled", ansi)
            .build()
            .expect("session");
        session
            .context()
            .register_batch("t", rows())
            .expect("register");
        let frame = session
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"));
        assert!(!frame.schema().field(1).is_nullable(), "{sql}");
    }
}

#[tokio::test]
async fn a_folded_try_cast_of_zoned_text_keeps_its_instant_when_analysed_again() {
    let session = built("false");
    let state = session.context().state();
    let analyzed = |plan| {
        state
            .analyzer()
            .execute_and_check(plan, state.config_options(), |_, _| {})
            .expect("analysis")
    };
    let sql = "SELECT id, coalesce(TRY_CAST('2024-03-10 07:30:00 UTC' AS TIMESTAMP_LTZ), \
               TIMESTAMP_NTZ '2024-11-03 01:30:00') AS c FROM t";
    let frame = session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"));
    let once = analyzed(frame.logical_plan().clone());
    let twice = analyzed(once.clone());
    assert_eq!(
        twice.display_indent().to_string(),
        once.display_indent().to_string(),
        "{sql}"
    );
}

#[tokio::test]
async fn a_folded_try_cast_of_zoned_text_stores_its_instant_through_every_write() {
    let session = built("false");
    let warehouse = tempfile::TempDir::new().expect("warehouse");
    session
        .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
        .await
        .expect("catalog");
    let select = "SELECT id, coalesce(TRY_CAST('2024-03-10 07:30:00 UTC' AS TIMESTAMP_LTZ), \
                  TIMESTAMP_NTZ '2024-11-03 01:30:00') AS v FROM t";
    let frame = session
        .sql(select)
        .await
        .unwrap_or_else(|error| panic!("plan `{select}`: {error}"));
    session
        .create_or_replace_temp_view_from("w", &frame)
        .expect("view");
    for sql in [
        "CREATE NAMESPACE ice.ns".to_string(),
        format!("CREATE TABLE ice.ns.created USING iceberg AS {select}"),
        format!("CREATE TABLE ice.ns.inserted USING iceberg AS {select} LIMIT 0"),
        format!("INSERT INTO ice.ns.inserted {select}"),
        format!(
            "CREATE TABLE ice.ns.merged USING iceberg AS SELECT * FROM ({select}) x \
             WHERE id % 2 = 0"
        ),
        format!(
            "MERGE INTO ice.ns.merged AS tgt USING ({select}) AS src ON tgt.id = src.id \
             WHEN MATCHED THEN UPDATE SET v = src.v WHEN NOT MATCHED THEN INSERT *"
        ),
        "CREATE TABLE ice.ns.written USING iceberg AS SELECT * FROM w".to_string(),
    ] {
        collected(&session, &sql).await;
    }
    for table in ["created", "inserted", "merged", "written"] {
        let sql = format!("SELECT id, v FROM ice.ns.{table} ORDER BY id");
        let mut stored = Vec::new();
        for batch in collected(&session, &sql).await {
            let schema = batch.schema();
            let field = schema.field(1);
            assert!(
                matches!(
                    field.data_type(),
                    DataType::Timestamp(TimeUnit::Microsecond, Some(_))
                ),
                "{sql}: {field:?}"
            );
            assert!(field.is_nullable(), "{sql}");
            let ids = batch.column(0).as_primitive::<Int32Type>();
            let values = batch.column(1).as_primitive::<TimestampMicrosecondType>();
            stored.extend(ids.iter().zip(values.iter()));
        }
        assert_eq!(
            stored,
            (1..=4)
                .map(|id| (Some(id), Some(ZONED_TEXT_INSTANT)))
                .collect::<Vec<_>>(),
            "{sql}"
        );
    }
}

fn zoned_text() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("z", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1001, 1002, 1029, 1033, 1999])),
            Arc::new(StringArray::from(vec![
                Some("2024-03-10 04:00:00-03:30"),
                Some("2024-02-30 10:00:00"),
                Some("1582-10-15 00:00:00+00:00"),
                Some("9999-12-30 17:30:00+05:30"),
                None,
            ])),
        ],
    )
    .expect("zoned text")
}

fn written_text() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("s", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1001, 1011, 1028, 1999])),
            Arc::new(StringArray::from(vec![
                Some("2024-03-10 02:30:00.000000"),
                Some(""),
                Some("2024-13-01 00:00:00"),
                None,
            ])),
        ],
    )
    .expect("written text")
}

fn session_of_kind(kind: &str, ansi: &str) -> ReparkSession {
    let mut builder = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.ansi.enabled", ansi);
    if kind == "built" {
        builder = builder.config(SPARK_SQL_TIMESTAMP_TYPE_KEY, "TIMESTAMP_NTZ");
    }
    let session = builder.build().expect("session");
    session
        .context()
        .register_batch("u", zoned_text())
        .expect("register");
    session
        .context()
        .register_batch("v", written_text())
        .expect("register");
    session
}

pub(super) async fn texts(session: &ReparkSession, sql: &str) -> Vec<Option<String>> {
    let mut values = Vec::new();
    for batch in collected(session, sql).await {
        let column =
            datafusion::arrow::compute::cast(batch.column(1), &DataType::Utf8).expect("text");
        values.extend(
            column
                .as_string::<i32>()
                .iter()
                .map(|value| value.map(str::to_string)),
        );
    }
    values
}

#[tokio::test]
async fn text_beside_a_wall_keeps_microseconds_in_nvl2_and_case_in_default_and_built_sessions() {
    let try_cast = "TRY_CAST(z AS TIMESTAMP_NTZ)";
    let wall = "TIMESTAMP_NTZ '2024-11-03 00:59:59'";
    let text = "'2024-03-10 02:30:00'";
    let tested = format!("nvl2({try_cast}, {wall}, {text})");
    let case =
        format!("CASE WHEN id % 3 = 0 THEN {try_cast} WHEN id % 3 = 1 THEN {text} ELSE {wall} END");
    let walls = [
        (
            tested.clone(),
            [
                Some(AUTUMN_WALL),
                Some(GAP_WALL),
                Some(AUTUMN_WALL),
                Some(AUTUMN_WALL),
                Some(GAP_WALL),
            ],
        ),
        (
            format!("nvl2({wall}, {try_cast}, {text})"),
            [
                Some(ZONED_TEXT_WALL),
                None,
                Some(GREGORIAN_START),
                Some(LAST_YEAR_WALL),
                None,
            ],
        ),
        (
            case.clone(),
            [
                Some(AUTUMN_WALL),
                None,
                Some(GREGORIAN_START),
                Some(GAP_WALL),
                Some(GAP_WALL),
            ],
        ),
    ];
    let rendered = [
        (
            tested,
            [
                Some("2024-11-03 00:59:59"),
                Some("2024-03-10 02:30:00"),
                Some("2024-11-03 00:59:59"),
                Some("2024-11-03 00:59:59"),
                Some("2024-03-10 02:30:00"),
            ],
        ),
        (
            case,
            [
                Some("2024-11-03 00:59:59"),
                None,
                Some("1582-10-15 00:00:00"),
                Some("2024-03-10 02:30:00"),
                Some("2024-03-10 02:30:00"),
            ],
        ),
    ];
    for kind in ["default", "built"] {
        let session = session_of_kind(kind, "true");
        for (expr, expected) in &walls {
            let sql = format!("SELECT id, {expr} AS c FROM u ORDER BY id");
            let mut values = Vec::new();
            for batch in collected(&session, &sql).await {
                assert_eq!(
                    batch.schema().field(1).data_type(),
                    &DataType::Timestamp(TimeUnit::Microsecond, None),
                    "{kind}: {sql}"
                );
                let column = batch.column(1).as_primitive::<TimestampMicrosecondType>();
                values.extend(column.iter());
            }
            assert_eq!(values, expected.to_vec(), "{kind}: {sql}");
        }
        for (expr, expected) in &rendered {
            let sql = format!("SELECT id, CAST({expr} AS STRING) AS c FROM u ORDER BY id");
            let values = texts(&session, &sql).await;
            let expected: Vec<Option<String>> = expected
                .iter()
                .map(|value| value.map(str::to_string))
                .collect();
            assert_eq!(values, expected, "{kind}: {sql}");
        }
    }
}

fn new_york_session(kind: &str) -> ReparkSession {
    if kind == "built" {
        return built("false");
    }
    let session = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("spark.sql.session.timeZone", "America/New_York")
        .build()
        .expect("session");
    session
        .context()
        .register_batch("t", rows())
        .expect("register");
    session
}

async fn stored_instants(
    session: &ReparkSession,
    table: &str,
    statement: &str,
) -> Vec<Option<i64>> {
    let start = "TIMESTAMP_LTZ '2000-01-01 00:00:00 UTC'";
    for sql in [
        format!("CREATE TABLE {table} (id INT, v TIMESTAMP_LTZ) USING iceberg"),
        format!(
            "INSERT INTO {table} VALUES (1, {start}), (2, {start}), (3, {start}), (4, {start})"
        ),
        statement.replace("{table}", table),
    ] {
        collected(session, &sql).await;
    }
    let read = format!("SELECT id, v FROM {table} ORDER BY id");
    let mut values = Vec::new();
    for batch in collected(session, &read).await {
        let column = batch.column(1).as_primitive::<TimestampMicrosecondType>();
        values.extend(column.iter());
    }
    values
}

#[tokio::test]
async fn nvl_of_text_and_a_wall_keeps_the_text_as_written_with_ansi_off() {
    let sql = "SELECT id, nvl(s, TIMESTAMP_NTZ '2024-11-03 00:59:59') AS c FROM v ORDER BY id";
    let expected: Vec<Option<String>> = [
        "2024-03-10 02:30:00.000000",
        "",
        "2024-13-01 00:00:00",
        "2024-11-03 00:59:59",
    ]
    .iter()
    .map(|value| Some((*value).to_string()))
    .collect();
    for kind in ["default", "built"] {
        let session = session_of_kind(kind, "false");
        assert_eq!(texts(&session, sql).await, expected, "{kind}: {sql}");
    }
}

#[tokio::test]
async fn merge_and_update_store_a_wall_a_date_or_an_instant_into_an_instant_column_as_spark() {
    let cases: [(&str, &str, [i64; 4]); 6] = [
        (
            "merge_wall",
            "MERGE INTO {table} AS tgt USING t AS src ON tgt.id = src.id WHEN MATCHED THEN UPDATE SET v = src.n",
            [
                1_710_055_800_000_000,
                1_710_055_800_000_000,
                1_730_611_800_000_000,
                1_717_257_600_000_000,
            ],
        ),
        (
            "merge_instant",
            "MERGE INTO {table} AS tgt USING t AS src ON tgt.id = src.id WHEN MATCHED THEN UPDATE SET v = src.l",
            [
                1_710_057_600_000_000,
                1_710_057_600_000_000,
                1_730_615_400_000_000,
                1_717_257_600_000_000,
            ],
        ),
        (
            "merge_date",
            "MERGE INTO {table} AS tgt USING t AS src ON tgt.id = src.id WHEN MATCHED THEN UPDATE SET v = CAST(src.n AS DATE)",
            [
                1_710_046_800_000_000,
                1_710_046_800_000_000,
                1_730_606_400_000_000,
                1_717_214_400_000_000,
            ],
        ),
        (
            "update_wall",
            "UPDATE {table} SET v = TIMESTAMP_NTZ '2024-03-10 03:30:00' WHERE id >= 2",
            [
                946_684_800_000_000,
                1_710_055_800_000_000,
                1_710_055_800_000_000,
                1_710_055_800_000_000,
            ],
        ),
        (
            "update_date",
            "UPDATE {table} SET v = DATE '2024-03-10' WHERE id >= 2",
            [
                946_684_800_000_000,
                1_710_046_800_000_000,
                1_710_046_800_000_000,
                1_710_046_800_000_000,
            ],
        ),
        (
            "update_instant",
            "UPDATE {table} SET v = TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' WHERE id >= 2",
            [
                946_684_800_000_000,
                1_710_055_800_000_000,
                1_710_055_800_000_000,
                1_710_055_800_000_000,
            ],
        ),
    ];
    for kind in ["default", "built"] {
        let session = new_york_session(kind);
        let warehouse = tempfile::TempDir::new().expect("warehouse");
        session
            .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
            .await
            .expect("catalog");
        collected(&session, "CREATE NAMESPACE ice.ns").await;
        for (name, statement, expected) in &cases {
            let table = format!("ice.ns.{name}");
            let stored = stored_instants(&session, &table, statement).await;
            assert_eq!(stored, expected.map(Some).to_vec(), "{kind}: {statement}");
        }
    }
}

pub(super) fn default_kind(ansi: &str) -> ReparkSession {
    let session = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.ansi.enabled", ansi)
        .build()
        .expect("session");
    session
        .context()
        .register_batch("t", rows())
        .expect("register");
    session
}

pub(super) fn far_text() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("s", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![
                Some("0001-01-01 00:00:00"),
                Some("2024-04-07 01:45:00"),
                Some("9999-12-31 23:59:59"),
            ])),
        ],
    )
    .expect("far text")
}

#[tokio::test]
async fn a_merge_insert_of_a_wall_into_an_instant_column_reads_the_wall_in_the_session_zone() {
    let session = built("false");
    let warehouse = tempfile::TempDir::new().expect("warehouse");
    session
        .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
        .await
        .expect("catalog");
    for sql in [
        "CREATE NAMESPACE ice.ns",
        "CREATE TABLE ice.ns.m (id INT, v TIMESTAMP_LTZ) USING iceberg",
        "INSERT INTO ice.ns.m SELECT id, CAST(NULL AS TIMESTAMP_LTZ) FROM t WHERE id % 2 = 0",
        "MERGE INTO ice.ns.m AS tgt USING (SELECT id, TIMESTAMP_NTZ '2024-06-01 12:00:00' AS e FROM t) AS src \
         ON tgt.id = src.id WHEN MATCHED THEN UPDATE SET v = src.e \
         WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.e)",
    ] {
        collected(&session, sql).await;
    }
    let mut stored = Vec::new();
    for batch in collected(&session, "SELECT id, v FROM ice.ns.m ORDER BY id").await {
        let ids = batch.column(0).as_primitive::<Int32Type>();
        let values = batch.column(1).as_primitive::<TimestampMicrosecondType>();
        stored.extend(ids.iter().zip(values.iter()));
    }
    assert_eq!(
        stored,
        (1..=4)
            .map(|id| (Some(id), Some(SUMMER_INSTANT)))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn a_qualified_using_reference_returns_its_own_sides_column() {
    for ansi in ["false", "true"] {
        let session = built(ansi);
        let sql = "SELECT q.v FROM (SELECT id AS x, CAST(n AS TIMESTAMP_LTZ) AS v FROM t) p \
                   LEFT JOIN (SELECT id AS y, n AS v FROM t) q USING (v)";
        for batch in collected(&session, sql).await {
            assert_eq!(
                batch.schema().field(0).data_type(),
                &DataType::Timestamp(TimeUnit::Microsecond, None),
                "{sql}"
            );
        }
    }
}

#[tokio::test]
async fn a_not_in_of_one_gap_instant_agrees_with_its_in() {
    for ansi in ["false", "true"] {
        let session = built(ansi);
        let constant = "TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC'";
        assert_eq!(
            ids(
                &session,
                &format!("SELECT id FROM t WHERE n IN ({constant})")
            )
            .await,
            vec![2]
        );
        assert_eq!(
            ids(
                &session,
                &format!("SELECT id FROM t WHERE n NOT IN ({constant})")
            )
            .await,
            vec![1, 3, 4]
        );
    }
}

#[tokio::test]
async fn a_constant_behind_limit_or_group_by_meets_a_made_key_as_a_wall() {
    for ansi in ["false", "true"] {
        let session = built(ansi);
        let left = "(SELECT id, CAST(n AS TIMESTAMP_LTZ) AS v FROM t) p";
        for right in [
            "(SELECT TIMESTAMP_NTZ '2024-03-10 03:30:00' AS v FROM t LIMIT 3) q",
            "(SELECT TIMESTAMP_NTZ '2024-03-10 03:30:00' AS v FROM t LIMIT 3 OFFSET 1) q",
            "(SELECT v FROM (SELECT TIMESTAMP_NTZ '2024-03-10 03:30:00' AS v, id FROM t) GROUP BY v) q",
        ] {
            let sql = format!("SELECT p.id FROM {left} JOIN {right} ON p.v = q.v");
            let found = ids(&session, &sql).await;
            assert!(
                !found.is_empty() && found.iter().all(|id| *id == 2),
                "{sql}: {found:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_cast_of_an_nvl_of_a_gap_wall_and_an_instant_moves_the_wall_forward() {
    for ansi in ["false", "true"] {
        let session = built(ansi);
        let sql = "SELECT CAST(nvl(nvl(make_timestamp_ntz(2024, 3, 10, 2, 30, 0), TRY_CAST(l AS TIMESTAMP)), \
                   TIMESTAMP '2024-09-08 03:30:00.000000 GMT') AS TIMESTAMP_NTZ) AS c FROM t";
        for batch in collected(&session, sql).await {
            let values = batch.column(0).as_primitive::<TimestampMicrosecondType>();
            assert!(
                values.iter().all(|value| value == Some(GAP_FORWARD_WALL)),
                "{sql}"
            );
        }
    }
}

#[tokio::test]
async fn text_beside_a_far_year_try_cast_wall_compares_with_ansi_on() {
    for session in [built("true"), default_kind("true")] {
        session
            .context()
            .register_batch("f", far_text())
            .expect("register");
        let sql = "SELECT id, CAST(nullif('2024-04-07 01:45:00', TRY_CAST(s AS TIMESTAMP_NTZ)) AS STRING) AS c \
                   FROM f ORDER BY id";
        let mut found = Vec::new();
        for batch in collected(&session, sql).await {
            let text = batch.column(1).as_string::<i32>();
            found.extend(text.iter().map(|value| value.map(str::to_owned)));
        }
        assert_eq!(
            found,
            vec![
                Some("2024-04-07 01:45:00".to_owned()),
                None,
                Some("2024-04-07 01:45:00".to_owned()),
            ],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn an_nvl2_beside_a_rendered_nvl_of_instants_stays_an_instant_outside_a_built_session() {
    let session = default_kind("false");
    let sql = "SELECT nvl2(l, nvl(l, CAST(n AS TIMESTAMP)), n) AS c FROM t";
    for batch in collected(&session, sql).await {
        assert!(
            matches!(
                batch.schema().field(0).data_type(),
                DataType::Timestamp(TimeUnit::Microsecond, Some(_))
            ),
            "{sql}"
        );
    }
}
