use std::sync::Arc;

use datafusion::arrow::array::{
    Array, AsArray, Int32Array, RecordBatch, TimestampMicrosecondArray,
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

fn rows() -> RecordBatch {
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

fn built(ansi: &str) -> ReparkSession {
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

async fn collected(session: &ReparkSession, sql: &str) -> Vec<RecordBatch> {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run `{sql}`: {error}"))
}

async fn ids(session: &ReparkSession, sql: &str) -> Vec<i32> {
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
