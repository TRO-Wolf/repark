use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{
    DataType, Field, Int32Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use repark_core::ReparkSession;
use repark_functions::timestamp_type::SPARK_SQL_TIMESTAMP_TYPE_KEY;
use repark_spark::{SparkDialect, SparkExtension};
use tempfile::TempDir;

const GAP_WALL: i64 = 1_710_037_800_000_000;
const GAP_FORWARD_WALL: i64 = 1_710_041_400_000_000;
const AFTER_GAP: i64 = 1_710_057_600_000_000;
const OVERLAP_WALL: i64 = 1_730_597_400_000_000;
const OVERLAP_LATE: i64 = 1_730_615_400_000_000;
const SUMMER_WALL: i64 = 1_717_243_200_000_000;
const SUMMER_INSTANT: i64 = 1_717_257_600_000_000;
const OVERLAP_EARLY: i64 = 1_730_611_800_000_000;
const ZONE: &str = "America/New_York";
const SPRING: i64 = 1_710_054_000;
const AUTUMN: i64 = 1_730_613_600;

fn instants(values: Vec<i64>, zone: &str) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(values).with_timezone(zone))
}

fn zoned(zone: &str) -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(zone.into()))
}

fn rows() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("l", zoned("UTC"), false),
        Field::new("p", zoned("+00:00"), false),
        Field::new("q", zoned(ZONE), false),
    ]));
    let l = vec![AFTER_GAP, AFTER_GAP, OVERLAP_LATE, SUMMER_INSTANT];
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
            instants(l.clone(), "UTC"),
            instants(l.clone(), "+00:00"),
            instants(l, ZONE),
        ],
    )
    .expect("rows")
}

fn session(batches: Vec<(&str, RecordBatch)>) -> ReparkSession {
    session_with(batches, "false")
}

fn session_with(batches: Vec<(&str, RecordBatch)>, ansi: &str) -> ReparkSession {
    session_in(ZONE, batches, ansi)
}

fn session_in(zone: &str, batches: Vec<(&str, RecordBatch)>, ansi: &str) -> ReparkSession {
    let session = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("spark.sql.session.timeZone", zone)
        .config(SPARK_SQL_TIMESTAMP_TYPE_KEY, "TIMESTAMP_NTZ")
        .config("spark.sql.ansi.enabled", ansi)
        .build()
        .expect("session");
    for (name, batch) in batches {
        session
            .context()
            .register_batch(name, batch)
            .expect("register");
    }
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

#[tokio::test]
async fn a_between_judges_its_constant_bound_by_walls_and_its_column_bound_by_instants() {
    let session = session(vec![("t", rows())]);
    assert_eq!(
        ids(
            &session,
            "SELECT id FROM t WHERE n BETWEEN TIMESTAMP_LTZ '2024-03-10 07:15:00 UTC' AND l",
        )
        .await,
        vec![2, 3, 4]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT id FROM t WHERE n NOT BETWEEN TIMESTAMP_LTZ '2024-03-10 07:15:00 UTC' AND l",
        )
        .await,
        vec![1]
    );
}

#[tokio::test]
async fn instants_with_different_zone_spellings_stay_the_same_instants() {
    let session = session(vec![("t", rows())]);
    assert_eq!(
        ids(
            &session,
            "SELECT id FROM t WHERE p = TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC'",
        )
        .await,
        vec![3]
    );
    assert_eq!(
        ids(&session, "SELECT id FROM t WHERE p = l AND q = l").await,
        vec![1, 2, 3, 4]
    );
    assert_eq!(
        ids(&session, "SELECT id FROM t WHERE coalesce(p, q) = l").await,
        vec![1, 2, 3, 4]
    );
}

#[tokio::test]
async fn a_constant_spark_folds_is_compared_by_walls_when_it_comes_back() {
    let session = session(vec![("t", rows())]);
    for constant in [
        "TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC'",
        "coalesce(TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC', l)",
        "if(id % 2 = 0, TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC', timestamp_seconds(1710055800))",
        "CASE WHEN id > 2 THEN timestamp_micros(1710055800000000) \
         ELSE TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' END",
        "(SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC')",
    ] {
        let sql = format!("SELECT id FROM t WHERE n = {constant}");
        assert_eq!(ids(&session, &sql).await, vec![2], "{sql}");
    }
    assert_eq!(
        ids(
            &session,
            "SELECT id FROM t WHERE n = TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC'",
        )
        .await,
        Vec::<i32>::new()
    );
    assert_eq!(
        ids(
            &session,
            "SELECT id FROM t WHERE n = coalesce(l, TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC')",
        )
        .await,
        vec![4]
    );
}

#[tokio::test]
async fn a_set_operation_of_a_wall_and_an_instant_answers_instants() {
    let session = session(vec![("t", rows())]);
    let ltz = zoned("UTC");
    for (sql, expected) in [
        (
            "SELECT n AS v FROM t INTERSECT SELECT l FROM t",
            vec![SUMMER_INSTANT],
        ),
        (
            "SELECT n AS v FROM t EXCEPT SELECT l FROM t",
            vec![OVERLAP_EARLY, AFTER_GAP - 1_800_000_000],
        ),
    ] {
        let batches = collected(&session, sql).await;
        let mut values = Vec::new();
        for batch in &batches {
            assert_eq!(batch.schema().field(0).data_type(), &ltz, "{sql}");
            let column = batch.column(0).as_primitive::<TimestampMicrosecondType>();
            values.extend((0..column.len()).map(|index| column.value(index)));
        }
        values.sort_unstable();
        let mut expected = expected;
        expected.sort_unstable();
        assert_eq!(values, expected, "{sql}");
    }
}

fn offset_hours(instant_seconds: i64) -> i64 {
    if (SPRING..AUTUMN).contains(&instant_seconds) {
        4
    } else {
        5
    }
}

fn clear_of_transitions(seconds: i64) -> bool {
    [SPRING, AUTUMN]
        .iter()
        .all(|transition| (seconds - transition).abs() > 2 * 86_400)
}

fn samples(seed: &mut u64, count: usize) -> Vec<i64> {
    let mut found = Vec::with_capacity(count);
    while found.len() < count {
        *seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let seconds = 1_704_067_200 + i64::try_from(*seed >> 40).expect("seconds") % 31_536_000;
        if clear_of_transitions(seconds) {
            found.push(seconds);
        }
    }
    found
}

#[tokio::test]
async fn away_from_the_gap_and_the_overlap_walls_and_instants_agree() {
    let mut seed = 20_261_229;
    let constants = samples(&mut seed, 12);
    let mut walls: Vec<i64> = samples(&mut seed, 200)
        .into_iter()
        .map(|seconds| seconds * 1_000_000)
        .collect();
    for constant in &constants {
        let wall = constant - offset_hours(*constant) * 3_600;
        walls.extend([wall - 1, wall, wall + 1].map(|seconds| seconds * 1_000_000));
    }
    let count = i32::try_from(walls.len()).expect("count");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("z", zoned("UTC"), true),
    ]));
    let absent: Vec<Option<i64>> = vec![None; walls.len()];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from((0..count).collect::<Vec<_>>())),
            Arc::new(TimestampMicrosecondArray::from(walls)),
            Arc::new(TimestampMicrosecondArray::from(absent).with_timezone("UTC")),
        ],
    )
    .expect("walls");
    let session = session(vec![("r", batch)]);
    for constant in constants {
        let literal = format!("timestamp_seconds({constant})");
        for op in ["=", "<>", "<", "<=", ">", ">=", "<=>"] {
            let walls = format!("SELECT id FROM r WHERE n {op} {literal}");
            let instants = format!(
                "SELECT id FROM r WHERE CAST(n AS TIMESTAMP_LTZ) {op} coalesce(z, {literal})"
            );
            assert_eq!(
                ids(&session, &walls).await,
                ids(&session, &instants).await,
                "{walls}"
            );
        }
    }
}

#[tokio::test]
async fn a_constant_that_comes_back_reaches_the_scan_as_a_plain_wall_literal() {
    let session = session(vec![("t", rows())]);
    let plan = session
        .sql("SELECT id FROM t WHERE n < TIMESTAMP_LTZ '2024-01-01 00:00:00 UTC'")
        .await
        .expect("plan")
        .into_optimized_plan()
        .expect("optimized");
    let shown = plan.display_indent().to_string();
    assert!(
        shown.contains("t.n < TimestampMicrosecond(1704049200000000, None)"),
        "{shown}"
    );
    assert!(!shown.contains("zone_seam"), "{shown}");
}

#[tokio::test]
async fn a_bound_relative_to_now_is_held_once_and_a_second_analysis_leaves_it() {
    let session = session(vec![("t", rows())]);
    let state = session.context().state();
    let analyzed = |plan| {
        state
            .analyzer()
            .execute_and_check(plan, state.config_options(), |_, _| {})
            .expect("analysis")
    };
    for sql in [
        "SELECT id FROM t WHERE n > current_timestamp() - INTERVAL 800 DAYS",
        "SELECT id FROM t WHERE current_timestamp() <= n",
    ] {
        let frame = session.sql(sql).await.expect("plan");
        let once = analyzed(frame.logical_plan().clone());
        let twice = analyzed(once.clone());
        let shown = once.display_indent().to_string();
        assert_eq!(twice.display_indent().to_string(), shown, "{sql}");
        assert!(!shown.contains("CASE"), "{sql}\n{shown}");
        assert_eq!(
            shown.matches("__repark_wall_bound__").count(),
            1,
            "{sql}\n{shown}"
        );
        assert_eq!(
            shown.matches("current_timestamp()").count(),
            1,
            "{sql}\n{shown}"
        );
    }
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

#[tokio::test]
async fn a_list_a_keyword_wall_and_a_constant_that_does_not_come_back_reach_the_scan() {
    let session = session(vec![("t", rows())]);
    for (sql, pushed) in [
        (
            "SELECT id FROM t WHERE n IN (TIMESTAMP_LTZ '2024-01-01 00:00:00 UTC', \
             TIMESTAMP_LTZ '2024-01-01 00:00:00 UTC' + INTERVAL 10 SECONDS)",
            "t.n = TimestampMicrosecond(1704049200000000, None) OR t.n = \
             TimestampMicrosecond(1704049210000000, None)",
        ),
        (
            "SELECT id FROM t WHERE l >= TIMESTAMP '2024-11-03 01:30:00'",
            "t.l >= TimestampMicrosecond(1730611800000000, Some(\"UTC\"))",
        ),
        (
            "SELECT id FROM t WHERE n = TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC'",
            "t.n = TimestampMicrosecond(1730597400000000, None)",
        ),
    ] {
        let shown = optimized(&session, sql).await;
        assert!(shown.contains(pushed), "{sql}\n{shown}");
    }
    for sql in [
        "SELECT id FROM t WHERE n < current_timestamp()",
        "SELECT id FROM t WHERE n > current_timestamp() - INTERVAL 1000 DAYS",
    ] {
        let shown = optimized(&session, sql).await;
        assert!(
            shown.contains("Filter: t.n")
                && !shown.contains("CASE")
                && !shown.contains("zone_seam"),
            "{sql}\n{shown}"
        );
    }
    for (sql, expected) in [
        (
            "SELECT id FROM t WHERE n IN (TIMESTAMP_LTZ '2024-11-03 05:30:00 UTC', \
             TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC')",
            vec![3],
        ),
        (
            "SELECT id FROM t WHERE l >= TIMESTAMP '2024-11-03 01:30:00'",
            vec![3],
        ),
        (
            "SELECT id FROM t WHERE n IN (TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC', \
             TIMESTAMP_LTZ '2024-03-10 07:30:10 UTC')",
            vec![1, 2],
        ),
        (
            "SELECT id FROM t WHERE n = TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC'",
            vec![],
        ),
    ] {
        assert_eq!(ids(&session, sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn a_null_wall_beside_an_instant_stays_null() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(TimestampMicrosecondArray::from(vec![None::<i64>])),
        ],
    )
    .expect("nulls");
    let session = session(vec![("u", batch)]);
    let batches = collected(
        &session,
        "SELECT n = TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' FROM u",
    )
    .await;
    assert!(batches[0].column(0).is_null(0));
}

fn texts() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("s", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![
                Some("2024-03-10 02:30:00"),
                Some("not-a-time"),
                None,
            ])),
        ],
    )
    .expect("texts")
}

async fn walls_by_id(session: &ReparkSession, sql: &str) -> (DataType, Vec<(i32, Option<i64>)>) {
    let mut found = Vec::new();
    let mut kind = DataType::Null;
    for batch in collected(session, sql).await {
        kind = batch.column(1).data_type().clone();
        let ids = batch.column(0).as_primitive::<Int32Type>();
        let walls = batch.column(1).as_primitive::<TimestampMicrosecondType>();
        for index in 0..batch.num_rows() {
            found.push((
                ids.value(index),
                walls.is_valid(index).then(|| walls.value(index)),
            ));
        }
    }
    found.sort_unstable();
    (kind, found)
}

async fn instants_of(session: &ReparkSession, sql: &str) -> Vec<i64> {
    let mut values = Vec::new();
    for batch in collected(session, sql).await {
        let column = batch.column(0).as_primitive::<TimestampMicrosecondType>();
        values.extend((0..column.len()).map(|index| column.value(index)));
    }
    values.sort_unstable();
    values
}

#[tokio::test]
async fn a_keyword_cast_of_a_mixture_takes_the_wall_of_its_instant() {
    let session = session(vec![("t", rows())]);
    let naive = DataType::Timestamp(TimeUnit::Microsecond, None);
    assert_eq!(
        walls_by_id(
            &session,
            "SELECT id, CAST(CASE WHEN id <> 2 THEN n ELSE l END AS TIMESTAMP) AS w FROM t",
        )
        .await,
        (
            naive,
            vec![
                (1, Some(GAP_FORWARD_WALL)),
                (2, Some(AFTER_GAP - 4 * 3_600_000_000)),
                (3, Some(OVERLAP_WALL)),
                (4, Some(SUMMER_WALL)),
            ]
        )
    );
}

#[tokio::test]
async fn a_keyword_try_cast_of_text_is_a_wall() {
    let session = session(vec![("u", texts())]);
    let naive = DataType::Timestamp(TimeUnit::Microsecond, None);
    assert_eq!(
        walls_by_id(&session, "SELECT id, TRY_CAST(s AS TIMESTAMP) AS w FROM u").await,
        (
            naive.clone(),
            vec![(1, Some(GAP_WALL)), (2, None), (3, None)]
        )
    );
    let batches = collected(
        &session,
        "SELECT TRY_CAST('2024-03-10 02:30:00' AS TIMESTAMP) AS w, \
         TRY_CAST('not-a-time' AS TIMESTAMP) AS x",
    )
    .await;
    let w = batches[0]
        .column(0)
        .as_primitive::<TimestampMicrosecondType>();
    let x = batches[0].column(1);
    assert_eq!(w.data_type(), &naive);
    assert_eq!(x.data_type(), &naive);
    assert_eq!(w.value(0), GAP_WALL);
    assert!(x.is_null(0));
}

#[tokio::test]
async fn a_comparison_holding_to_timestamp_keeps_staging_road() {
    let session = session(vec![("t", rows())]);
    assert_eq!(
        ids(
            &session,
            "SELECT id FROM t WHERE CASE WHEN id > 1 THEN coalesce(n, \
             to_timestamp('2024-01-01 00:00:00')) ELSE n END <> TIMESTAMP_NTZ '2024-11-03 01:30:00'",
        )
        .await,
        vec![1, 2, 4]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT id FROM t WHERE greatest(n, TIMESTAMP_LTZ '2024-01-01 00:00:00 UTC') \
             IN (make_timestamp(2024, 6, 1, 12, 0, 0), n)",
        )
        .await,
        vec![1, 2, 3, 4]
    );
}

#[tokio::test]
async fn a_set_operation_against_a_constant_compares_walls_where_spark_unwraps() {
    let session = session(vec![("t", rows())]);
    let gap_instant = AFTER_GAP - 1_800_000_000;
    for (sql, expected) in [
        (
            "SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' AS v EXCEPT SELECT n FROM t WHERE id <> 2",
            vec![gap_instant],
        ),
        (
            "SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' AS v INTERSECT SELECT n FROM t WHERE id <> 2",
            vec![],
        ),
        (
            "SELECT n AS v FROM t WHERE id <> 2 INTERSECT SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC'",
            vec![],
        ),
        (
            "SELECT n AS v FROM t WHERE id <> 2 EXCEPT SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC'",
            vec![SUMMER_INSTANT, OVERLAP_EARLY],
        ),
        (
            "SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' AS v EXCEPT SELECT n FROM t",
            vec![],
        ),
        (
            "SELECT TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC' AS v EXCEPT SELECT n FROM t",
            vec![OVERLAP_LATE],
        ),
        (
            "SELECT n AS v FROM t INTERSECT SELECT TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC'",
            vec![],
        ),
    ] {
        assert_eq!(instants_of(&session, sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn a_staged_comparison_reads_its_written_instant_cast_as_staging_did() {
    let session = session(vec![("t", rows())]);
    assert_eq!(
        ids(
            &session,
            "SELECT id FROM t WHERE CAST(n AS TIMESTAMP_LTZ) \
             IN (n, coalesce(n, to_timestamp('2024-01-01 00:00:00')))",
        )
        .await,
        vec![1, 2, 3, 4]
    );
}

#[tokio::test]
async fn a_numeric_cast_of_the_keyword_timestamp_is_refused_in_a_built_session() {
    let session = session(vec![("t", rows())]);
    for sql in [
        "SELECT CAST(TIMESTAMP '2024-11-03 01:30:00' AS DOUBLE) AS a",
        "SELECT CAST(CAST('2024-11-03 01:30:00' AS TIMESTAMP) AS BIGINT) AS a",
        "SELECT TRY_CAST(CAST(n AS TIMESTAMP) AS BIGINT) AS a FROM t",
    ] {
        let refused = match session.sql(sql).await {
            Ok(frame) => frame.collect().await.err().map(|error| error.to_string()),
            Err(error) => Some(error.to_string()),
        };
        let message = refused.unwrap_or_else(|| panic!("`{sql}` answered"));
        assert!(
            message.contains("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION"),
            "{sql}: {message}"
        );
    }
}

fn far_rows() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("l", zoned("UTC"), false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                OVERLAP_LATE,
                16_738_315_200_000_000,
            ])),
            instants(vec![1_730_633_400_000_000, 16_738_329_600_000_000], "UTC"),
        ],
    )
    .expect("far rows")
}

#[tokio::test]
async fn a_between_with_a_string_bound_compares_the_wall_with_the_string_read_as_a_wall() {
    let statements = [
        "SELECT id FROM w WHERE n BETWEEN '2024-11-03 06:30:00' AND l",
        "SELECT id FROM w WHERE n BETWEEN '2024-11-03 06:30:00 UTC' AND l",
        "SELECT a.id FROM w a JOIN w b ON a.id = b.id AND a.n BETWEEN '2024-11-03 06:30:00' AND b.l",
        "SELECT id FROM w WHERE CASE WHEN n BETWEEN '2024-11-03 06:30:00' AND l THEN 1 ELSE 0 END = 1",
    ];
    for ansi in ["false", "true"] {
        let session = ReparkSession::builder()
            .with_sql_dialect(Arc::new(SparkDialect))
            .with_extension(Arc::new(SparkExtension))
            .config("spark.sql.session.timeZone", ZONE)
            .config(SPARK_SQL_TIMESTAMP_TYPE_KEY, "TIMESTAMP_NTZ")
            .config("spark.sql.ansi.enabled", ansi)
            .build()
            .expect("session");
        session
            .context()
            .register_batch("w", far_rows())
            .expect("register");
        for sql in statements {
            assert_eq!(ids(&session, sql).await, vec![1, 2], "ansi {ansi}: {sql}");
        }
        assert_eq!(
            ids(
                &session,
                "SELECT id FROM w WHERE n NOT BETWEEN '2024-11-03 06:30:00' AND l",
            )
            .await,
            Vec::<i32>::new(),
            "ansi {ansi}"
        );
    }
}

fn staged_rows() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("s", DataType::Utf8, false),
        Field::new("l", zoned("UTC"), false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                SUMMER_WALL,
                SUMMER_WALL,
                OVERLAP_WALL,
            ])),
            Arc::new(StringArray::from(vec![
                "2024-06-01 08:00:00",
                "2024-06-01 12:00:00",
                "2024-11-03 01:30:00",
            ])),
            instants(vec![0, 0, 0], "UTC"),
        ],
    )
    .expect("staged rows")
}

async fn flagged(session: &ReparkSession, sql: &str) -> Vec<(i32, Option<bool>)> {
    let mut rows = Vec::new();
    for batch in collected(session, sql).await {
        let ids = batch.column(0).as_primitive::<Int32Type>();
        let flags = batch.column(1).as_boolean();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                flags.is_valid(row).then(|| flags.value(row)),
            ));
        }
    }
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn a_staged_comparison_keeps_staging_road_however_often_it_is_planned() {
    let session = session_with(Vec::new(), "true");
    let frame = session
        .context()
        .read_batch(staged_rows())
        .expect("frame of staged rows");
    session
        .create_or_replace_temp_view_from("t", &frame)
        .expect("frame view");
    collected(&session, "CREATE OR REPLACE TEMP VIEW v AS SELECT * FROM t").await;
    collected(&session, "CREATE OR REPLACE TEMP VIEW w AS SELECT * FROM v").await;
    for (predicate, staging) in [
        ("n = to_timestamp(s)", vec![1]),
        ("n IN (to_timestamp(s), l)", vec![1]),
        ("n < to_timestamp('2024-06-01 09:00:00')", vec![1, 2]),
    ] {
        let table = ids(&session, &format!("SELECT id FROM t WHERE {predicate}")).await;
        assert_eq!(table, staging, "{predicate}");
        for view in ["v", "w"] {
            let viewed = flagged(
                &session,
                &format!("SELECT id, ({predicate}) AS e FROM {view} WHERE {predicate}"),
            )
            .await;
            let expected: Vec<(i32, Option<bool>)> =
                staging.iter().map(|id| (*id, Some(true))).collect();
            assert_eq!(viewed, expected, "{view}: {predicate}");
        }
    }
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
async fn a_join_of_a_wall_with_a_staged_call_keeps_its_hash_keys() {
    let session = session(vec![("a", staged_rows()), ("b", staged_rows())]);
    for sql in [
        "SELECT count(*) FROM a JOIN b ON a.n = to_timestamp(b.s)",
        "SELECT count(*) FROM a LEFT JOIN b ON a.n = try_to_timestamp(b.s)",
        "SELECT count(*) FROM a JOIN b ON to_timestamp(b.s) = a.n",
        "SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE to_timestamp(b.s) = a.n)",
    ] {
        let plan = physical_text(&session, sql).await;
        assert!(
            plan.contains("HashJoinExec") && !plan.contains("NestedLoopJoinExec"),
            "{sql}\n{plan}"
        );
    }
}

#[tokio::test]
async fn a_written_instant_cast_of_a_wall_is_null_only_where_the_wall_is() {
    let session = session(vec![("t", staged_rows())]);
    let constant =
        "CAST(CAST(TIMESTAMP_NTZ '1900-01-01 00:00:00' AS TIMESTAMP_NTZ) AS TIMESTAMP_LTZ)";
    let compared = format!(
        "{constant} <= coalesce(CASE WHEN id > 10 THEN TIMESTAMP '2024-11-03 01:30:00' ELSE l END, \
         coalesce(TRY_CAST(s AS TIMESTAMP), TIMESTAMP '2024-11-03 01:30:00'))"
    );
    for (expr, nullable) in [
        (constant.to_owned(), false),
        (compared, false),
        ("CAST(n AS TIMESTAMP_LTZ)".to_owned(), false),
        (
            "CAST(CASE WHEN id > 1 THEN n END AS TIMESTAMP_LTZ)".to_owned(),
            true,
        ),
    ] {
        let sql = format!("SELECT {expr} AS c FROM t");
        for batch in collected(&session, &sql).await {
            let schema = batch.schema();
            let field = schema.field_with_name("c").expect("c");
            assert_eq!(field.is_nullable(), nullable, "{sql}");
        }
    }
}

fn walls_and_instants(rows: [(i32, i64, i64); 3]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("l", zoned("UTC"), false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(rows.map(|row| row.0).to_vec())),
            Arc::new(TimestampMicrosecondArray::from(
                rows.map(|row| row.1).to_vec(),
            )),
            instants(rows.map(|row| row.2).to_vec(), "UTC"),
        ],
    )
    .expect("walls and instants")
}

async fn counted(session: &ReparkSession, sql: &str) -> i64 {
    let batches = collected(session, sql).await;
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

#[tokio::test]
async fn a_between_over_a_wall_column_judges_each_half_in_a_projection_and_a_filter() {
    let rows = [
        (1, 1_710_037_800_000_000, 1_710_053_999_000_000),
        (3, 1_712_454_300_000_000, 1_730_611_800_000_000),
        (5, 1_710_037_800_000_000, 1_712_414_700_000_000),
    ];
    let low = "TIMESTAMP_LTZ '2024-03-10 06:00:00 UTC'";
    let high = "TIMESTAMP_LTZ '2024-03-10 08:00:00 UTC'";
    for ansi in ["false", "true"] {
        let session = session_in(
            "America/St_Johns",
            vec![("t", walls_and_instants(rows))],
            ansi,
        );
        for (expr, spark) in [
            (format!("n NOT BETWEEN {low} AND l"), [true, false, true]),
            (format!("n BETWEEN {low} AND l"), [false, true, false]),
            (
                format!("(n BETWEEN {low} AND {high})"),
                [false, false, false],
            ),
        ] {
            let flags = flagged(&session, &format!("SELECT id, {expr} AS b FROM t")).await;
            let expected = vec![
                (1, Some(spark[0])),
                (3, Some(spark[1])),
                (5, Some(spark[2])),
            ];
            assert_eq!(flags, expected, "{ansi}: {expr}");
        }
        for (negated, spark) in [("", 1), ("NOT ", 2)] {
            let sql = format!(
                "SELECT count(*) FILTER (WHERE n {negated}BETWEEN {low} AND l) AS c FROM t"
            );
            assert_eq!(counted(&session, &sql).await, spark, "{ansi}: {sql}");
        }
    }
}

#[tokio::test]
async fn a_wall_beside_nvl_of_an_instant_constant_compares_as_beside_coalesce() {
    let rows = [
        (47, -764_123_400_000_000, -764_146_800_000_000),
        (48, -764_123_400_000_000, -764_143_200_000_000),
        (51, -764_125_200_000_001, -764_145_000_000_000),
    ];
    let last = "TIMESTAMP_LTZ '1945-10-14 17:29:59.999999 UTC'";
    let second = "TIMESTAMP_LTZ '1945-10-14 18:00:00 UTC'";
    let after = "TIMESTAMP_LTZ '1945-10-14 19:00:00 UTC'";
    for ansi in ["false", "true"] {
        let session = session_in("Asia/Kolkata", vec![("t", walls_and_instants(rows))], ansi);
        for (expr, spark) in [
            (
                format!("TRY_CAST(l AS TIMESTAMP) > nvl({last}, l)"),
                [false, true, true],
            ),
            (
                format!("ifnull({last}, l) < CAST(l AS TIMESTAMP)"),
                [false, true, true],
            ),
            (format!("n > nvl({last}, l)"), [false, false, false]),
        ] {
            let flags = flagged(&session, &format!("SELECT id, {expr} AS c FROM t")).await;
            let expected = vec![
                (47, Some(spark[0])),
                (48, Some(spark[1])),
                (51, Some(spark[2])),
            ];
            assert_eq!(flags, expected, "{ansi}: {expr}");
        }
        for (predicate, spark) in [
            (
                format!("CAST(l AS TIMESTAMP) IN (nvl({second}, l), {after})"),
                Vec::<i32>::new(),
            ),
            (
                format!("TRY_CAST(l AS TIMESTAMP) BETWEEN nvl({last}, l) AND {after}"),
                vec![48, 51],
            ),
        ] {
            let sql = format!("SELECT id FROM t WHERE {predicate}");
            assert_eq!(ids(&session, &sql).await, spark, "{ansi}: {predicate}");
        }
    }
}

#[tokio::test]
async fn an_nvl_of_timestamps_types_and_stores_as_coalesce_in_a_built_session() {
    let constant = "SELECT DISTINCT TIMESTAMP '2024-11-03 01:30:00' > \
                    CAST(nvl(make_timestamp_ntz(2024, 3, 10, 2, 30, 0), \
                    TIMESTAMP_NTZ '1900-01-01 00:00:00') AS TIMESTAMP_NTZ) AS k FROM t";
    let mut written = vec![AFTER_GAP, AFTER_GAP, OVERLAP_LATE, SUMMER_INSTANT];
    written.sort_unstable();
    for ansi in ["false", "true"] {
        let session = session_with(vec![("t", rows())], ansi);
        let batches = collected(&session, constant).await;
        assert!(
            !batches[0].schema().field(0).is_nullable(),
            "{ansi}: {constant}"
        );
        let flags: Vec<Option<bool>> = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_boolean().iter().collect::<Vec<_>>())
            .collect();
        assert_eq!(flags, vec![Some(true)], "{ansi}: {constant}");
        let warehouse = TempDir::new().expect("warehouse");
        session
            .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
            .await
            .expect("catalog");
        collected(&session, "CREATE NAMESPACE ice.ns").await;
        collected(
            &session,
            "CREATE TABLE ice.ns.w USING iceberg AS SELECT id, nvl(l, l) AS v FROM t",
        )
        .await;
        let read = collected(&session, "SELECT v FROM ice.ns.w").await;
        let stored = read[0].schema().field(0).data_type().clone();
        assert!(
            matches!(stored, DataType::Timestamp(TimeUnit::Microsecond, Some(_))),
            "{ansi}: {stored}"
        );
        assert_eq!(
            instants_of(&session, "SELECT v FROM ice.ns.w").await,
            written,
            "{ansi}"
        );
    }
}

#[tokio::test]
async fn a_wall_beside_nvl_of_text_answers_where_it_stands() {
    let text = "'2024-11-03 01:00:00'";
    for ansi in ["false", "true"] {
        let rows = [1, 2, 3].map(|id| (id, OVERLAP_WALL, OVERLAP_EARLY));
        let session = session_with(vec![("t", walls_and_instants(rows))], ansi);
        let sql = format!("SELECT id, n > nvl(l, {text}) AS c FROM t");
        let spark = vec![(1, Some(false)), (2, Some(false)), (3, Some(false))];
        assert_eq!(flagged(&session, &sql).await, spark, "{ansi}");
        let sql = format!("SELECT id FROM t WHERE n <= nvl(l, {text})");
        assert_eq!(ids(&session, &sql).await, vec![1, 2, 3], "{ansi}");
    }
}
