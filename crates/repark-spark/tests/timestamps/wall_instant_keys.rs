use std::sync::Arc;

use datafusion::arrow::array::{
    AsArray, BooleanArray, Date32Array, Int32Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, Int32Type, Schema, TimeUnit};
use repark_core::ReparkSession;
use repark_functions::timestamp_type::SPARK_SQL_TIMESTAMP_TYPE_KEY;
use repark_spark::{SparkDialect, SparkExtension};

use super::wall_instant_shapes::{built, collected, default_kind, ids, rows, texts};

const LATE_UTC_INSTANT: i64 = 1_717_207_200_000_000;
const MAY_31: i32 = 19_874;
const TEHRAN_SKIPPED_HOUR: i64 = 1_616_358_600_000_000;
const TEHRAN_SECOND_HOUR: i64 = 1_616_362_200_000_000;
const TEHRAN_SPRING_DAY: i32 = 18_708;
const YEAR_ONE_INSTANT: i64 = -62_135_510_400_000_000;
const YEAR_ONE_WALL: i64 = -62_135_528_162_000_000;
const SUMMER_INSTANT: i64 = 1_717_257_600_000_000;
const SUMMER_WALL: i64 = 1_717_243_200_000_000;

fn flags(batches: &[RecordBatch]) -> Vec<Option<bool>> {
    let mut flags = Vec::new();
    for batch in batches {
        let column = batch
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("flags");
        flags.extend(column.iter());
    }
    flags
}

#[tokio::test]
async fn a_wall_key_against_a_constant_instant_behind_a_grouped_aggregate_compares_walls() {
    let session = built("false");
    let sql = "WITH c AS (SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' AS v, count(*) AS cnt \
               FROM t GROUP BY 1) SELECT t.id FROM t LEFT SEMI JOIN c ON t.n = c.v";
    assert_eq!(ids(&session, sql).await, vec![2]);
}

#[tokio::test]
async fn a_constant_instant_behind_having_or_union_all_meets_a_wall_key_as_spark_reads_it() {
    let constant = "TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' AS v";
    let union = format!(
        "SELECT {constant} FROM t WHERE id = 1 UNION ALL SELECT {constant} FROM t WHERE id = 2"
    );
    for ansi in ["false", "true"] {
        let session = built(ansi);
        for (sql, expected) in [
            (
                format!(
                    "WITH c AS (SELECT {constant}, id FROM t GROUP BY 1, id HAVING count(*) > 0) \
                     SELECT t.id FROM t LEFT SEMI JOIN c ON t.n = c.v"
                ),
                vec![2],
            ),
            (
                format!("WITH c AS ({union}) SELECT t.id FROM t LEFT SEMI JOIN c ON t.n = c.v"),
                vec![2],
            ),
            (
                format!("WITH c AS ({union}) SELECT t.id FROM t JOIN c ON t.n = c.v"),
                vec![2, 2],
            ),
        ] {
            assert_eq!(ids(&session, &sql).await, expected, "{ansi}: {sql}");
        }
        let sql = format!(
            "WITH c AS ({union}) SELECT t.id, c.v IS NOT NULL AS m FROM t \
             LEFT JOIN c ON t.n = c.v ORDER BY t.id, m"
        );
        assert_eq!(
            flags(&collected(&session, &sql).await),
            [true, true, true, true, false, false].map(Some).to_vec(),
            "{ansi}: {sql}"
        );
    }
}

#[tokio::test]
async fn a_constant_instant_behind_rollup_beside_a_wall_key_plans_and_compares_instants() {
    let sql = "WITH c AS (SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' AS v, id, count(*) AS cnt \
               FROM t GROUP BY ROLLUP(1, id)) SELECT t.id FROM t LEFT SEMI JOIN c ON t.n = c.v";
    for session in [default_kind("false"), built("false")] {
        assert_eq!(ids(&session, sql).await, vec![1, 2]);
    }
    let session = built("true");
    for grouped in [
        "count(*) AS cnt FROM t GROUP BY CUBE(1)",
        "id FROM t GROUP BY GROUPING SETS ((1, id), (1))",
    ] {
        let sql = format!(
            "WITH c AS (SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' AS v, {grouped}) \
             SELECT t.id FROM t LEFT SEMI JOIN c ON t.n = c.v"
        );
        assert_eq!(ids(&session, &sql).await, vec![1, 2], "{sql}");
    }
}

#[tokio::test]
async fn a_null_safe_key_of_a_wall_made_from_an_instant_against_a_constant_matches_as_spark() {
    let batch = rows();
    let fields = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone().with_nullable(true))
        .collect::<Vec<_>>();
    let nullable = RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec())
        .expect("nullable");
    for ansi in ["false", "true"] {
        let session = built(ansi);
        session
            .context()
            .register_batch("w", nullable.clone())
            .expect("register");
        for table in ["t", "w"] {
            let sql = format!(
                "WITH c AS (SELECT TIMESTAMP_LTZ '2024-11-03 05:30:00 UTC' AS v FROM {table} \
                 ORDER BY id LIMIT 1) SELECT x.id, c.v IS NOT NULL AS m FROM {table} x \
                 LEFT JOIN c ON CAST(x.l AS TIMESTAMP_NTZ) <=> c.v ORDER BY x.id"
            );
            assert_eq!(
                flags(&collected(&session, &sql).await),
                vec![Some(false); 4],
                "{ansi}: {sql}"
            );
        }
    }
}

#[tokio::test]
async fn try_cast_of_an_instant_to_date_takes_the_session_date_in_a_built_session() {
    let session = built("false");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "l",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(TimestampMicrosecondArray::from(vec![LATE_UTC_INSTANT]).with_timezone("UTC")),
        ],
    )
    .expect("batch");
    session
        .context()
        .register_batch("e", batch)
        .expect("register");
    let sql = "SELECT TRY_CAST(l AS DATE) AS a, CAST(l AS DATE) AS b, \
               TRY_CAST(coalesce(CAST(l AS TIMESTAMP_NTZ), l) AS DATE) AS c FROM e";
    let frame = session.sql(sql).await.expect("plan");
    assert!(frame.schema().field(0).is_nullable());
    assert!(frame.schema().field(2).is_nullable());
    let mut dates = Vec::new();
    for batch in collected(&session, sql).await {
        let tried = batch.column(0).as_primitive::<Date32Type>();
        let cast = batch.column(1).as_primitive::<Date32Type>();
        let mixed = batch.column(2).as_primitive::<Date32Type>();
        dates.extend(
            tried
                .iter()
                .zip(cast.iter())
                .zip(mixed.iter())
                .map(|((tried, cast), mixed)| (tried, cast, mixed)),
        );
    }
    assert_eq!(dates, vec![(Some(MAY_31), Some(MAY_31), Some(MAY_31))]);
}

#[tokio::test]
async fn a_union_of_a_wall_and_text_compared_with_a_written_instant_reads_the_wall_in_the_zone() {
    let sql = "SELECT g, CAST(c0 AS STRING) AS c0 FROM (SELECT id AS g, n AS c0 FROM t UNION \
               SELECT id AS g, CAST(n AS STRING) AS c0 FROM t) \
               WHERE c0 = CAST('2024-06-01 12:00:00' AS TIMESTAMP_LTZ) ORDER BY g";
    for ansi in ["false", "true"] {
        let session = built(ansi);
        assert_eq!(ids(&session, sql).await, vec![4], "{ansi}");
        assert_eq!(
            texts(&session, sql).await,
            vec![Some("2024-06-01 12:00:00".to_string())],
            "{ansi}"
        );
    }
}

#[tokio::test]
async fn a_between_of_a_wall_made_from_an_instant_and_a_date_compares_the_date_half_as_walls() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "l",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("d", DataType::Date32, true),
    ]));
    for ansi in ["false", "true"] {
        let session = ReparkSession::builder()
            .with_sql_dialect(Arc::new(SparkDialect))
            .with_extension(Arc::new(SparkExtension))
            .config("spark.sql.session.timeZone", "Asia/Tehran")
            .config(SPARK_SQL_TIMESTAMP_TYPE_KEY, "TIMESTAMP_NTZ")
            .config("spark.sql.ansi.enabled", ansi)
            .build()
            .expect("session");
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![TEHRAN_SKIPPED_HOUR, TEHRAN_SECOND_HOUR])
                        .with_timezone("UTC"),
                ),
                Arc::new(Date32Array::from(vec![
                    TEHRAN_SPRING_DAY,
                    TEHRAN_SPRING_DAY,
                ])),
            ],
        )
        .expect("batch");
        session
            .context()
            .register_batch("g", batch)
            .expect("register");
        let sql = "SELECT id, CAST(l AS TIMESTAMP_NTZ) BETWEEN l AND d AS b FROM g ORDER BY id";
        assert_eq!(
            flags(&collected(&session, sql).await),
            vec![Some(false); 2],
            "{ansi}"
        );
        let sql = "SELECT id, nullif(id, 1) <=> id AS m FROM g \
                   WHERE CAST(l AS TIMESTAMP_NTZ) NOT BETWEEN l AND d";
        let frame = session.sql(sql).await.expect("plan");
        assert!(!frame.schema().field(1).is_nullable(), "{ansi}");
        let batches = frame.collect().await.expect("rows");
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            2,
            "{ansi}"
        );
    }
}

fn first_texts(batches: &[RecordBatch]) -> Vec<Option<String>> {
    let mut values = Vec::new();
    for batch in batches {
        let column =
            datafusion::arrow::compute::cast(batch.column(0), &DataType::Utf8).expect("text");
        values.extend(
            column
                .as_string::<i32>()
                .iter()
                .map(|value| value.map(str::to_string)),
        );
    }
    values
}

fn id_pairs(batches: &[RecordBatch]) -> Vec<(Option<i32>, Option<i32>)> {
    let mut pairs = Vec::new();
    for batch in batches {
        let left = batch.column(0).as_primitive::<Int32Type>();
        let right = batch.column(1).as_primitive::<Int32Type>();
        pairs.extend(left.iter().zip(right.iter()));
    }
    pairs
}

#[tokio::test]
async fn a_set_operation_of_a_wall_and_text_reads_the_text_as_a_wall_with_ansi_on() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("s", DataType::Utf8, true),
    ]));
    let wall = "TRY_CAST('2024-06-01 12:00:00.123456789' AS TIMESTAMP_NTZ)";
    let intersect = format!(
        "SELECT id % 2 AS g, {wall} AS c0 FROM t INTERSECT SELECT id % 2 AS g, s AS c0 FROM x"
    );
    for session in [default_kind("true"), built("true")] {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    "2024-11-03 02:00",
                    "2024-06-01 12:00:00.123456",
                    "2024-03-10 02:30:00",
                ])),
            ],
        )
        .expect("texts");
        session
            .context()
            .register_batch("x", batch)
            .expect("register");
        let sql = format!("SELECT g, CAST(c0 AS STRING) AS c0 FROM ({intersect}) ORDER BY g");
        assert_eq!(ids(&session, &sql).await, vec![0], "{sql}");
        assert_eq!(
            texts(&session, &sql).await,
            vec![Some("2024-06-01 12:00:00.123456".to_string())],
            "{sql}"
        );
        let sql = format!(
            "SELECT g, CAST(c0 AS STRING) AS c0 FROM ({intersect}) \
             WHERE c0 <= '1969-12-31 23:59:59.999999'"
        );
        assert_eq!(
            collected(&session, &sql)
                .await
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            0,
            "{sql}"
        );
        let sql = "SELECT CAST(c0 AS STRING) AS c0 FROM \
                   (SELECT n AS c0 FROM t EXCEPT SELECT s AS c0 FROM x) ORDER BY c0";
        assert_eq!(
            first_texts(&collected(&session, sql).await),
            [
                "2024-03-10 03:30:00",
                "2024-06-01 12:00:00",
                "2024-11-03 01:30:00"
            ]
            .map(|text| Some(text.to_string()))
            .to_vec(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_year_one_key_beside_a_nullif_with_a_date_compares_in_microseconds_when_built() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "l",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    ]));
    for ansi in ["false", "true"] {
        let session = built(ansi);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![YEAR_ONE_INSTANT, SUMMER_INSTANT])
                        .with_timezone("UTC"),
                ),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    YEAR_ONE_WALL,
                    SUMMER_WALL,
                ])),
            ],
        )
        .expect("year one");
        session
            .context()
            .register_batch("y", batch)
            .expect("register");
        let sql = "SELECT a.id, b.id AS bid FROM y a RIGHT JOIN y b \
                   ON a.l = nullif(b.n, DATE '2024-11-03') \
                   AND CAST(a.l AS TIMESTAMP_NTZ) BETWEEN a.l AND '0001-12-31 00:00:00' ORDER BY bid";
        assert_eq!(
            id_pairs(&collected(&session, sql).await),
            vec![(Some(1), Some(1)), (None, Some(2))],
            "{ansi}"
        );
        let sql = "SELECT a.id, b.id AS bid FROM y a JOIN y b \
                   ON a.l = nullif(b.n, DATE '2024-11-03') ORDER BY a.id";
        assert_eq!(
            id_pairs(&collected(&session, sql).await),
            vec![(Some(1), Some(1)), (Some(2), Some(2))],
            "{ansi}"
        );
    }
}
