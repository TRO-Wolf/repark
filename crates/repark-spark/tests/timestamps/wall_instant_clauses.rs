use std::sync::Arc;

use datafusion::arrow::array::{
    AsArray, BooleanArray, Int32Array, RecordBatch, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{
    DataType, Field, Int32Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};

use super::wall_instant_shapes::{built, collected, default_kind, far_text, ids, texts};

const GAP_READ: i64 = 1_710_055_800_000_000;
const OVERLAP_READ: i64 = 1_730_611_800_000_000;
const SUMMER_READ: i64 = 1_717_257_600_000_000;
const GAP_DAY: i64 = 1_710_046_800_000_000;
const OVERLAP_DAY: i64 = 1_730_606_400_000_000;
const SUMMER_DAY: i64 = 1_717_214_400_000_000;
const GAP_WALL: i64 = 1_710_037_800_000_000;
const GAP_FORWARD_WALL: i64 = 1_710_041_400_000_000;
const AFTER_GAP: i64 = 1_710_057_600_000_000;
const OCTOBER_WALL: i64 = 1_728_180_900_000_000;
const OVERLAP_WALL: i64 = 1_730_597_400_000_000;
const SUMMER_WALL: i64 = 1_717_243_200_000_000;
const OVERLAP_EARLY_READ: i64 = 1_730_611_800_000_000;
const SUMMER_INSTANT: i64 = 1_717_257_600_000_000;
const APRIL_INSTANT: i64 = 1_712_414_700_000_000;

#[tokio::test]
async fn every_merge_insert_clause_reads_a_wall_a_date_or_text_in_the_session_zone() {
    let walls = [GAP_READ, GAP_READ, OVERLAP_READ, SUMMER_READ];
    let cases = [
        (
            "inserted",
            false,
            "SELECT id, n AS v FROM t",
            "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
            walls,
        ),
        (
            "gap",
            false,
            "SELECT id, TIMESTAMP_NTZ '2024-03-10 02:30:00' AS v FROM t",
            "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
            [GAP_READ; 4],
        ),
        (
            "starred",
            true,
            "SELECT id, n AS v FROM t",
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
            walls,
        ),
        (
            "text",
            true,
            "SELECT id, CAST(CAST(n AS STRING) AS TIMESTAMP_NTZ) AS v FROM t",
            "WHEN MATCHED THEN UPDATE SET v = src.v \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
            walls,
        ),
        (
            "dated",
            true,
            "SELECT id, CAST(n AS DATE) AS v FROM t",
            "WHEN MATCHED THEN UPDATE SET v = src.v \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
            [GAP_DAY, GAP_DAY, OVERLAP_DAY, SUMMER_DAY],
        ),
    ];
    for ansi in ["false", "true"] {
        let session = built(ansi);
        let warehouse = tempfile::TempDir::new().expect("warehouse");
        session
            .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
            .await
            .expect("catalog");
        collected(&session, "CREATE NAMESPACE ice.ns").await;
        for (name, matched, source, clauses, expected) in &cases {
            let table = format!("ice.ns.{name}");
            collected(
                &session,
                &format!("CREATE TABLE {table} (id INT, v TIMESTAMP_LTZ) USING iceberg"),
            )
            .await;
            if *matched {
                collected(
                    &session,
                    &format!(
                        "INSERT INTO {table} SELECT id, CAST(NULL AS TIMESTAMP_LTZ) FROM t WHERE id % 2 = 0"
                    ),
                )
                .await;
            }
            let merge = format!(
                "MERGE INTO {table} AS tgt USING ({source}) AS src ON tgt.id = src.id {clauses}"
            );
            collected(&session, &merge).await;
            let mut stored = Vec::new();
            for batch in
                collected(&session, &format!("SELECT id, v FROM {table} ORDER BY id")).await
            {
                let ids = batch.column(0).as_primitive::<Int32Type>();
                let values = batch.column(1).as_primitive::<TimestampMicrosecondType>();
                stored.extend(ids.iter().zip(values.iter()));
            }
            let wanted = (1..=4)
                .zip(expected.iter())
                .map(|(id, value)| (Some(id), Some(*value)))
                .collect::<Vec<_>>();
            assert_eq!(stored, wanted, "{ansi}: {merge}");
        }
    }
}

#[tokio::test]
async fn a_negated_list_of_instants_reads_as_its_list_does() {
    let one = "TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC'";
    let two = "TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC', TIMESTAMP_LTZ '2024-06-01 16:00:00 UTC'";
    for ansi in ["false", "true"] {
        let session = built(ansi);
        for (sql, expected) in [
            (
                format!("SELECT id FROM t WHERE n IN ({two})"),
                vec![1, 2, 4],
            ),
            (format!("SELECT id FROM t WHERE n NOT IN ({two})"), vec![3]),
            (
                format!("SELECT id FROM t WHERE NOT (n IN ({one}))"),
                vec![1, 3, 4],
            ),
        ] {
            assert_eq!(ids(&session, &sql).await, expected, "{sql}");
        }
        let sql = format!("SELECT n NOT IN ({one}) AS c FROM t ORDER BY id");
        let mut found = Vec::new();
        for batch in collected(&session, &sql).await {
            let column: &BooleanArray = batch.column(0).as_boolean();
            found.extend(column.iter());
        }
        assert_eq!(
            found,
            vec![Some(true), Some(false), Some(true), Some(true)],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_constant_behind_a_sort_a_semi_join_or_a_grouped_count_meets_a_key_as_spark_reads_it() {
    let made = "(SELECT id AS x, CAST(n AS TIMESTAMP_LTZ) AS v FROM t) p";
    let wall = "TIMESTAMP_NTZ '2024-03-10 03:30:00'";
    for ansi in ["false", "true"] {
        let session = built(ansi);
        for (sql, expected) in [
            (
                format!("SELECT x FROM {made} JOIN (SELECT {wall} AS v, id FROM t ORDER BY id LIMIT 3) q ON p.v = q.v"),
                vec![2, 2, 2],
            ),
            (
                format!("WITH q AS (SELECT {wall} AS v FROM t LIMIT 3) SELECT x FROM {made} JOIN q ON p.v = q.v"),
                vec![2, 2, 2],
            ),
            (
                format!("SELECT x FROM {made} LEFT SEMI JOIN (SELECT {wall} AS v FROM t LIMIT 3) q ON p.v = q.v"),
                vec![2],
            ),
            (
                "SELECT x FROM (SELECT id AS x, n AS v FROM t) p JOIN \
                 (SELECT TIMESTAMP_LTZ '2024-03-10 07:30:00 UTC' AS v FROM t LIMIT 3) q ON p.v = q.v"
                    .to_string(),
                vec![2, 2, 2],
            ),
            (
                format!(
                    "SELECT x FROM {made} JOIN (SELECT v, count(*) AS c FROM \
                     (SELECT {wall} AS v, id FROM t) GROUP BY v) q ON p.v = q.v"
                ),
                vec![2],
            ),
            (
                format!(
                    "SELECT x FROM {made} JOIN (SELECT v FROM (SELECT {wall} AS v, id FROM t) \
                     GROUP BY ROLLUP (v)) q ON p.v = q.v"
                ),
                vec![1, 2],
            ),
            (
                format!(
                    "SELECT x FROM {made} JOIN (SELECT {wall} AS v FROM t UNION ALL \
                     SELECT {wall} AS v FROM t) q ON p.v = q.v"
                ),
                [vec![1; 8], vec![2; 8]].concat(),
            ),
        ] {
            assert_eq!(ids(&session, &sql).await, expected, "{sql}");
        }
    }
}

fn nullable_walls() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new(
            "l",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(GAP_WALL), None])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![None, Some(AFTER_GAP)]).with_timezone("UTC"),
            ),
        ],
    )
    .expect("nullable walls")
}

#[tokio::test]
async fn a_cast_of_an_ifnull_with_a_literal_first_is_not_null_outside_a_built_session() {
    let cases = [
        (
            "CAST(ifnull(TIMESTAMP_NTZ '2024-03-10 02:30:00', n) AS TIMESTAMP_NTZ)",
            GAP_WALL,
        ),
        (
            "CAST(ifnull(TIMESTAMP_LTZ '2024-03-10 02:30:00', n) AS TIMESTAMP_NTZ)",
            GAP_FORWARD_WALL,
        ),
        (
            "CAST(ifnull(TIMESTAMP_NTZ '2024-10-06 02:15:00', l) AS TIMESTAMP_NTZ)",
            OCTOBER_WALL,
        ),
    ];
    for ansi in ["false", "true"] {
        let session = default_kind(ansi);
        session
            .context()
            .register_batch("w", nullable_walls())
            .expect("register");
        for (expr, expected) in cases {
            let sql = format!("SELECT id, {expr} AS c FROM w ORDER BY id");
            let frame = session
                .sql(&sql)
                .await
                .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"));
            assert!(!frame.schema().field(1).is_nullable(), "{ansi}: {sql}");
            let mut values = Vec::new();
            for batch in frame
                .collect()
                .await
                .unwrap_or_else(|error| panic!("run `{sql}`: {error}"))
            {
                values.extend(
                    batch
                        .column(1)
                        .as_primitive::<TimestampMicrosecondType>()
                        .iter(),
                );
            }
            assert_eq!(values, vec![Some(expected); 2], "{ansi}: {sql}");
        }
    }
}

#[tokio::test]
async fn an_nvl2_testing_a_number_beside_a_wall_and_text_plans_in_a_built_session() {
    let session = built("false");
    let sql = "SELECT id, nvl2(id, nvl(n, CAST(l AS TIMESTAMP_NTZ)), '2024-03-10 02:30:00') AS c \
               FROM t ORDER BY id";
    let mut texts = Vec::new();
    for batch in collected(&session, sql).await {
        assert!(
            matches!(
                batch.schema().field(1).data_type(),
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
            ),
            "{sql}"
        );
        let column = datafusion::arrow::compute::cast(batch.column(1), &DataType::Utf8)
            .unwrap_or_else(|error| panic!("text: {error}"));
        texts.extend(
            column
                .as_string::<i32>()
                .iter()
                .map(|value| value.map(str::to_owned)),
        );
    }
    let expected = [
        "2024-03-10 02:30:00",
        "2024-03-10 03:30:00",
        "2024-11-03 01:30:00",
        "2024-06-01 12:00:00",
    ];
    assert_eq!(
        texts,
        expected.map(|text| Some(text.to_owned())).to_vec(),
        "{sql}"
    );
}

#[tokio::test]
async fn a_constant_wall_read_beside_an_instant_keeps_its_nullability_in_a_built_session() {
    let session = built("false");
    session
        .context()
        .register_batch("w", nullable_walls())
        .expect("register");
    for (expr, nullable) in [
        (
            "CAST(nvl(make_timestamp_ntz(2024, 3, 10, 2, 30, 0), l) AS TIMESTAMP_NTZ)",
            true,
        ),
        (
            "CAST(nvl(TIMESTAMP_NTZ '2024-03-10 02:30:00', l) AS TIMESTAMP_NTZ)",
            false,
        ),
    ] {
        let sql = format!("SELECT id, {expr} AS c FROM w ORDER BY id");
        let frame = session
            .sql(&sql)
            .await
            .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"));
        assert_eq!(frame.schema().field(1).is_nullable(), nullable, "{sql}");
        let mut values = Vec::new();
        for batch in frame
            .collect()
            .await
            .unwrap_or_else(|error| panic!("run `{sql}`: {error}"))
        {
            values.extend(
                batch
                    .column(1)
                    .as_primitive::<TimestampMicrosecondType>()
                    .iter(),
            );
        }
        assert_eq!(values, vec![Some(GAP_FORWARD_WALL); 2], "{sql}");
    }
}

#[tokio::test]
async fn far_year_text_beside_a_wall_compares_as_a_wall_with_ansi_on() {
    for session in [built("true"), default_kind("true")] {
        session
            .context()
            .register_batch("f", far_text())
            .expect("register");
        for (predicate, expected) in [
            (
                "TRY_CAST(s AS TIMESTAMP_NTZ) IN ('2024-04-07 01:45:00-04:00')",
                1,
            ),
            (
                "TRY_CAST(s AS TIMESTAMP_NTZ) IN ('2024-04-07 01:45:00', '9999-12-31 23:59:59')",
                2,
            ),
            (
                "TRY_CAST(s AS TIMESTAMP_NTZ) BETWEEN '0001-01-01 00:00:00' AND '9999-12-31 23:59:59'",
                3,
            ),
            ("TRY_CAST(s AS TIMESTAMP_NTZ) > '2024-04-07 01:45:00'", 1),
        ] {
            let sql = format!("SELECT count(*) AS c FROM f WHERE {predicate}");
            let mut counts = Vec::new();
            for batch in collected(&session, &sql).await {
                counts.extend(batch.column(0).as_primitive::<Int64Type>().iter().flatten());
            }
            assert_eq!(counts, vec![expected], "{sql}");
        }
        let sql = "SELECT id, (TIMESTAMP_NTZ '2024-04-07 01:45:00' IN ('2024-04-07')) AS c FROM f ORDER BY id";
        let frame = session
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"));
        assert!(frame.schema().field(1).is_nullable(), "{sql}");
        let mut flags = Vec::new();
        for batch in frame
            .collect()
            .await
            .unwrap_or_else(|error| panic!("run `{sql}`: {error}"))
        {
            let column = batch
                .column(1)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("flags");
            flags.extend(column.iter());
        }
        assert_eq!(flags, vec![Some(false); 3], "{sql}");
        for (expr, expected) in [
            (
                "coalesce(nullif('2024-06-01 12:00:00.5', TRY_CAST(s AS TIMESTAMP_NTZ)), TRY_CAST(s AS TIMESTAMP_NTZ))",
                vec![Some(1_717_243_200_500_000); 3],
            ),
            (
                "nullif(TRY_CAST(s AS TIMESTAMP_NTZ), '2024-04-07 01:45:00')",
                vec![
                    Some(-62_135_596_800_000_000),
                    None,
                    Some(253_402_300_799_000_000),
                ],
            ),
        ] {
            let sql = format!("SELECT id, {expr} AS c FROM f ORDER BY id");
            let mut values = Vec::new();
            for batch in collected(&session, &sql).await {
                assert_eq!(
                    batch.schema().field(1).data_type(),
                    &DataType::Timestamp(TimeUnit::Microsecond, None),
                    "{sql}"
                );
                values.extend(
                    batch
                        .column(1)
                        .as_primitive::<TimestampMicrosecondType>()
                        .iter(),
                );
            }
            assert_eq!(values, expected, "{sql}");
        }
    }
}

#[tokio::test]
async fn zoned_text_in_a_list_beside_a_wall_compares_as_text_with_ansi_off_and_as_a_wall_with_ansi_on()
 {
    let sql = "SELECT count(*) AS c FROM f WHERE CAST(s AS TIMESTAMP_NTZ) IN ('2024-04-07 01:45:00 Europe/Dublin')";
    for (ansi, expected) in [("false", 0), ("true", 1)] {
        for session in [built(ansi), default_kind(ansi)] {
            session
                .context()
                .register_batch("f", far_text())
                .expect("register");
            let mut counts = Vec::new();
            for batch in collected(&session, sql).await {
                counts.extend(batch.column(0).as_primitive::<Int64Type>().iter().flatten());
            }
            assert_eq!(counts, vec![expected], "{ansi}: {sql}");
        }
    }
}

#[tokio::test]
async fn a_cast_of_an_nvl_of_a_wall_and_an_instant_moves_the_gap_wall_in_every_kind() {
    let sql = "SELECT id, CAST(nvl(n, l) AS TIMESTAMP_NTZ) AS c FROM t ORDER BY id";
    for ansi in ["false", "true"] {
        for session in [built(ansi), default_kind(ansi)] {
            let mut values = Vec::new();
            for batch in collected(&session, sql).await {
                values.extend(
                    batch
                        .column(1)
                        .as_primitive::<TimestampMicrosecondType>()
                        .iter(),
                );
            }
            assert_eq!(
                values,
                vec![
                    Some(GAP_FORWARD_WALL),
                    Some(GAP_FORWARD_WALL),
                    Some(OVERLAP_WALL),
                    Some(SUMMER_WALL),
                ],
                "{ansi}: {sql}"
            );
        }
    }
}

#[tokio::test]
async fn a_nested_nvl_of_walls_beside_an_instant_is_an_instant_in_a_built_session() {
    let sql = "SELECT id, nvl(nvl(n, n), l) AS c FROM t ORDER BY id";
    for ansi in ["false", "true"] {
        let session = built(ansi);
        let mut values = Vec::new();
        for batch in collected(&session, sql).await {
            assert!(
                matches!(
                    batch.schema().field(1).data_type(),
                    DataType::Timestamp(TimeUnit::Microsecond, Some(_))
                ),
                "{ansi}: {sql}"
            );
            values.extend(
                batch
                    .column(1)
                    .as_primitive::<TimestampMicrosecondType>()
                    .iter(),
            );
        }
        assert_eq!(
            values,
            vec![
                Some(GAP_READ),
                Some(GAP_READ),
                Some(OVERLAP_EARLY_READ),
                Some(SUMMER_INSTANT),
            ],
            "{ansi}: {sql}"
        );
    }
}

#[tokio::test]
async fn a_constant_beside_a_window_meets_a_made_key_as_a_wall_in_a_built_session() {
    let sql = "SELECT x FROM (SELECT id AS x, CAST(n AS TIMESTAMP_LTZ) AS v FROM t) p JOIN \
               (SELECT TIMESTAMP_NTZ '2024-03-10 03:30:00' AS v, row_number() OVER (ORDER BY id) AS rn FROM t) q \
               ON p.v = q.v";
    for session in [built("false"), built("true")] {
        let mut found = ids(&session, sql).await;
        found.sort_unstable();
        assert_eq!(found, vec![2, 2, 2, 2], "{sql}");
    }
}

#[tokio::test]
async fn a_wall_beside_an_instant_of_every_spark_kind_compares_as_a_wall_outside_a_built_session() {
    let cases = [
        ("n = timestamp_seconds(1710055800)", vec![2]),
        ("n <=> timestamp_seconds(1710055800)", vec![2]),
        (
            "n BETWEEN TIMESTAMP_LTZ '2024-03-10 02:30:00' AND TIMESTAMP_LTZ '2024-03-10 04:00:00'",
            vec![2],
        ),
        ("n < TIMESTAMP_LTZ '2024-03-10 02:30:00'", vec![1]),
        (
            "NOT (n = to_timestamp_ltz('2024-03-10 02:30:00'))",
            vec![1, 3, 4],
        ),
        (
            "n IN (timestamp_seconds(1710055800), timestamp_seconds(1717257600))",
            vec![1, 2, 4],
        ),
    ];
    for ansi in ["false", "true"] {
        let session = default_kind(ansi);
        for (predicate, expected) in &cases {
            let sql = format!("SELECT id FROM t WHERE {predicate}");
            assert_eq!(&ids(&session, &sql).await, expected, "{ansi}: {sql}");
        }
    }
}

#[tokio::test]
async fn a_wall_beside_text_is_spark_text_with_ansi_off_in_default_and_built_sessions() {
    let gap = Some("2024-03-10 02:30:00");
    let cases = [
        (
            "CASE WHEN id > 2 THEN n ELSE '2024-03-10 02:30:00' END",
            [
                gap,
                gap,
                Some("2024-11-03 01:30:00"),
                Some("2024-06-01 12:00:00"),
            ],
        ),
        (
            "nvl2(l, n, '2024-3-1')",
            [
                gap,
                Some("2024-03-10 03:30:00"),
                Some("2024-11-03 01:30:00"),
                Some("2024-06-01 12:00:00"),
            ],
        ),
        (
            "CASE WHEN id = 1 THEN '2024-3-1' WHEN id = 2 THEN NULL ELSE n END",
            [
                Some("2024-3-1"),
                None,
                Some("2024-11-03 01:30:00"),
                Some("2024-06-01 12:00:00"),
            ],
        ),
    ];
    for session in [default_kind("false"), built("false")] {
        for (expr, expected) in &cases {
            let sql = format!("SELECT id, {expr} AS v FROM t ORDER BY id");
            for batch in collected(&session, &sql).await {
                assert!(
                    matches!(
                        batch.schema().field(1).data_type(),
                        DataType::Utf8 | DataType::Utf8View
                    ),
                    "{sql}: {:?}",
                    batch.schema().field(1).data_type()
                );
            }
            let expected: Vec<Option<String>> = expected
                .iter()
                .map(|value| value.map(str::to_string))
                .collect();
            assert_eq!(texts(&session, &sql).await, expected, "{sql}");
        }
    }
    let sql =
        "SELECT id, CASE WHEN id > 2 THEN n ELSE '2024-03-10 02:30:00' END AS v FROM t ORDER BY id";
    for session in [default_kind("true"), built("true")] {
        let mut values = Vec::new();
        for batch in collected(&session, sql).await {
            assert_eq!(
                batch.schema().field(1).data_type(),
                &DataType::Timestamp(TimeUnit::Microsecond, None),
                "{sql}"
            );
            values.extend(
                batch
                    .column(1)
                    .as_primitive::<TimestampMicrosecondType>()
                    .iter(),
            );
        }
        assert_eq!(
            values,
            vec![
                Some(GAP_WALL),
                Some(GAP_WALL),
                Some(OVERLAP_WALL),
                Some(SUMMER_WALL)
            ],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn an_nvl_of_timestamps_beside_text_is_spark_text_with_ansi_off_in_a_built_session() {
    let cases = [
        (
            "CASE WHEN id > 2 THEN nvl(timestamp_micros(1730611800000000), n) ELSE CAST(id AS STRING) END",
            [
                Some("1"),
                Some("2"),
                Some("2024-11-03 01:30:00"),
                Some("2024-11-03 01:30:00"),
            ],
        ),
        (
            "ifnull(CASE WHEN id > 2 THEN NULL ELSE timestamp_seconds(1710055800) END, \
             nvl2(n, CAST(NULL AS STRING), CAST(NULL AS STRING)))",
            [
                Some("2024-03-10 03:30:00"),
                Some("2024-03-10 03:30:00"),
                None,
                None,
            ],
        ),
    ];
    let session = built("false");
    for (expr, expected) in &cases {
        let sql = format!("SELECT id, {expr} AS v FROM t ORDER BY id");
        for batch in collected(&session, &sql).await {
            assert!(
                matches!(
                    batch.schema().field(1).data_type(),
                    DataType::Utf8 | DataType::Utf8View
                ),
                "{sql}: {:?}",
                batch.schema().field(1).data_type()
            );
        }
        let expected: Vec<Option<String>> = expected
            .iter()
            .map(|value| value.map(str::to_string))
            .collect();
        assert_eq!(texts(&session, &sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn a_union_of_text_and_a_written_instant_is_an_instant_with_ansi_on_outside_a_built_session()
{
    let sql = "SELECT v FROM (SELECT '2024-11-03 01:30:00' AS v FROM t UNION \
               SELECT TIMESTAMP_LTZ '2024-04-06 14:45:00 UTC' AS v FROM t) ORDER BY v";
    let session = default_kind("true");
    let mut values = Vec::new();
    for batch in collected(&session, sql).await {
        values.extend(
            batch
                .column(0)
                .as_primitive::<TimestampMicrosecondType>()
                .iter(),
        );
    }
    assert_eq!(
        values,
        vec![Some(APRIL_INSTANT), Some(OVERLAP_READ)],
        "{sql}"
    );
}

fn case_rows() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new(
            "l",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![2, 8, 61, 70])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                1_710_036_000_000_000,
                1_730_595_600_000_000,
                -62_135_596_800_000_000,
                253_402_171_200_000_000,
            ])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![
                    1_710_054_000_000_000,
                    1_730_613_600_000_000,
                    -62_135_467_200_000_000,
                    253_402_171_200_000_000,
                ])
                .with_timezone("UTC"),
            ),
        ],
    )
    .expect("rows")
}

#[tokio::test]
async fn a_case_of_text_and_an_instant_compared_with_a_wall_answers_as_spark_built_or_not() {
    let column = "CASE WHEN id % 3 = 0 THEN NULL WHEN id % 3 = 1 THEN '2024-11-03 05:30:00-03:30' ELSE l END = n";
    let constants = "CASE WHEN id % 3 = 0 THEN '2024-10-27 00:30:00 Europe/Berlin' WHEN id % 3 = 1 THEN '2024-03-31 01:00:00+00:00' ELSE TIMESTAMP_LTZ '2024-03-31 01:00:00 Europe/Berlin' END = n - INTERVAL '45' MINUTE";
    for (ansi, expected) in [
        (
            "false",
            vec![Some(false), Some(true), Some(false), Some(false)],
        ),
        (
            "true",
            vec![Some(true), Some(false), Some(false), Some(false)],
        ),
    ] {
        for session in [default_kind(ansi), built(ansi)] {
            session
                .context()
                .register_batch("w", case_rows())
                .expect("register");
            for (expr, expected) in [
                (column, expected.clone()),
                (constants, vec![Some(false); 4]),
            ] {
                let sql = format!("SELECT id, {expr} AS c FROM w ORDER BY id");
                let mut flags = Vec::new();
                for batch in collected(&session, &sql).await {
                    let column = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .expect("flags");
                    flags.extend(column.iter());
                }
                assert_eq!(flags, expected, "{ansi}: {sql}");
            }
        }
    }
}

#[tokio::test]
async fn text_beside_a_timestamp_in_a_list_of_dates_compares_as_text_with_ansi_off_built_or_not() {
    let listed = [
        "SELECT id FROM t WHERE CASE WHEN id = 4 THEN 'not a time' ELSE n END \
         IN (DATE '2024-03-10', DATE '2024-11-03')",
        "SELECT id FROM t WHERE CASE WHEN id = 4 THEN CAST(NULL AS STRING) \
         ELSE CAST(n AS TIMESTAMP_LTZ) END IN (DATE '2024-03-10', DATE '2024-11-03')",
    ];
    for session in [default_kind("false"), built("false")] {
        for sql in listed {
            assert_eq!(ids(&session, sql).await, Vec::<i32>::new(), "{sql}");
        }
    }
}

#[tokio::test]
async fn a_delete_whose_condition_holds_text_beside_a_wall_in_a_list_of_dates_keeps_spark_rows() {
    for session in [default_kind("false"), built("false")] {
        let warehouse = tempfile::TempDir::new().expect("warehouse");
        session
            .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
            .await
            .expect("catalog");
        collected(&session, "CREATE NAMESPACE ice.ns").await;
        collected(
            &session,
            "CREATE TABLE ice.ns.d USING iceberg AS SELECT id, n FROM t",
        )
        .await;
        collected(
            &session,
            "DELETE FROM ice.ns.d WHERE CASE WHEN id = 4 THEN 'not a time' ELSE n END \
             IN (DATE '2024-03-10', DATE '2024-11-03')",
        )
        .await;
        assert_eq!(
            ids(&session, "SELECT id FROM ice.ns.d").await,
            vec![1, 2, 3, 4]
        );
    }
}

const TEXT_BESIDE_A_WALL: &str = "CASE WHEN id = 4 THEN 'not a time' ELSE n END";

#[tokio::test]
async fn text_beside_a_wall_read_through_a_cte_or_an_in_subquery_compares_as_spark_with_ansi_off() {
    for session in [default_kind("false"), built("false")] {
        let cte = format!(
            "WITH c AS (SELECT id, {TEXT_BESIDE_A_WALL} AS v FROM t) SELECT id FROM c \
             WHERE v IN (DATE '2024-03-10', DATE '2024-11-03')"
        );
        assert_eq!(ids(&session, &cte).await, Vec::<i32>::new(), "{cte}");
        let subquery = format!(
            "SELECT id FROM t WHERE {TEXT_BESIDE_A_WALL} IN (SELECT CAST(n AS DATE) FROM t)"
        );
        assert_eq!(
            ids(&session, &subquery).await,
            Vec::<i32>::new(),
            "{subquery}"
        );
    }
}

#[tokio::test]
async fn a_merge_deleting_through_a_subquery_of_text_beside_a_wall_keeps_spark_rows() {
    for session in [default_kind("false"), built("false")] {
        let warehouse = tempfile::TempDir::new().expect("warehouse");
        session
            .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
            .await
            .expect("catalog");
        collected(&session, "CREATE NAMESPACE ice.ns").await;
        collected(
            &session,
            "CREATE TABLE ice.ns.d USING iceberg AS SELECT id, n FROM t",
        )
        .await;
        collected(
            &session,
            &format!(
                "MERGE INTO ice.ns.d AS g USING (SELECT id FROM (SELECT id, {TEXT_BESIDE_A_WALL} AS v \
                 FROM t) y WHERE v IN (DATE '2024-03-10', DATE '2024-11-03')) AS r ON g.id = r.id \
                 WHEN MATCHED THEN DELETE"
            ),
        )
        .await;
        assert_eq!(
            ids(&session, "SELECT id FROM ice.ns.d").await,
            vec![1, 2, 3, 4]
        );
    }
}

#[tokio::test]
async fn an_nvl2_testing_a_number_beside_text_and_an_instant_plans_in_a_built_session_with_ansi_on()
{
    let session = built("true");
    let sql = "SELECT id, nvl2(id, '2024-11-03 01:30:00', CAST(n AS TIMESTAMP_LTZ)) \
               <=> TIMESTAMP_LTZ '2024-11-03 05:30:00 UTC' AS v FROM t ORDER BY id";
    let mut flags = Vec::new();
    for batch in collected(&session, sql).await {
        let column = batch
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("flags");
        flags.extend(column.iter());
    }
    assert_eq!(flags, vec![Some(true); 4], "{sql}");
}
