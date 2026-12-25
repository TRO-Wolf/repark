use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type, TimeUnit};
use repark_core::ReparkSession;
use repark_spark::{SparkDialect, SparkExtension};
use tempfile::TempDir;

const FAR_MICROS: i64 = 253_402_214_400_000_000;
const HOUR_MICROS: i64 = 3_600_000_000;
const STAMP_MICROS: i64 = 1_704_164_645_000_000;
const NEAR_DAY_NANOS: i64 = 1_704_153_600_000_000_000;
const ROWS: &str = "SELECT * FROM VALUES (1, TIMESTAMP '2024-01-02 03:04:05', DATE '2024-01-02'), \
                    (2, TIMESTAMP '2024-01-02 03:04:05', DATE '9999-12-31') AS p(n, ts, d)";
const OVERFLOW: &str = "[CAST_OVERFLOW] The value 2932896 of the type \"DATE\" cannot be cast to \
                        \"TIMESTAMPTZ_NS\"";

fn session(zone: &str, ansi: bool) -> ReparkSession {
    ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .config("spark.sql.session.timeZone", zone)
        .config(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .build()
        .expect("session")
}

async fn attempt(session: &ReparkSession, sql: &str) -> Result<Vec<RecordBatch>, String> {
    match session.sql(sql).await {
        Ok(frame) => frame.collect().await.map_err(|error| error.to_string()),
        Err(error) => Err(error.to_string()),
    }
}

async fn run(session: &ReparkSession, sql: &str) -> Vec<RecordBatch> {
    attempt(session, sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn column(batches: &[RecordBatch]) -> ArrayRef {
    let columns: Vec<ArrayRef> = batches
        .iter()
        .map(|batch| Arc::clone(batch.column(batch.num_columns() - 1)))
        .collect();
    let views: Vec<&dyn Array> = columns.iter().map(AsRef::as_ref).collect();
    datafusion::arrow::compute::concat(&views).expect("concat")
}

fn leaves(array: &ArrayRef) -> Vec<Option<i64>> {
    match array.data_type() {
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            (0..list.len())
                .flat_map(|row| {
                    if list.is_null(row) {
                        vec![None]
                    } else {
                        leaves(&list.value(row))
                    }
                })
                .collect()
        }
        DataType::Struct(_) => leaves(array.as_struct().column(0)),
        DataType::Map(_, _) => leaves(array.as_map().entries().column(1)),
        _ => {
            let ticks = cast(array, &DataType::Int64).expect("ticks");
            ticks.as_primitive::<Int64Type>().iter().collect()
        }
    }
}

fn leaf_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) => leaf_type(field.data_type()),
        DataType::Struct(fields) => leaf_type(fields[0].data_type()),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(pair) => leaf_type(pair[1].data_type()),
            other => other.clone(),
        },
        other => other.clone(),
    }
}

const SHAPES: [(&str, &str); 4] = [
    ("array", "array({x})"),
    ("struct", "named_struct('a', {x})"),
    ("map value", "map('k', {x})"),
    ("array of struct", "array(named_struct('a', {x}))"),
];

#[tokio::test]
async fn a_nested_date_beside_a_timestamp_answers_the_session_wall_in_microseconds() {
    for ansi in [true, false] {
        let session = session("America/New_York", ansi);
        run(&session, &format!("CREATE TEMPORARY VIEW p AS {ROWS}")).await;
        for (shape, build) in SHAPES {
            let (left, right) = (build.replace("{x}", "ts"), build.replace("{x}", "d"));
            for sql in [
                format!("SELECT n, CASE WHEN n = 1 THEN {left} ELSE {right} END FROM p ORDER BY n"),
                format!(
                    "SELECT n, coalesce(CASE WHEN n = 1 THEN {left} END, {right}) FROM p ORDER BY n"
                ),
                format!("SELECT n, if(n = 1, {left}, {right}) FROM p ORDER BY n"),
                format!(
                    "SELECT n, nvl2(CASE WHEN n = 1 THEN 1 END, {left}, {right}) FROM p ORDER BY n"
                ),
            ] {
                let got = column(&run(&session, &sql).await);
                assert_eq!(
                    leaf_type(got.data_type()),
                    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                    "{shape}: {sql}"
                );
                assert_eq!(
                    leaves(&got),
                    vec![
                        Some(STAMP_MICROS + 5 * HOUR_MICROS),
                        Some(FAR_MICROS + 5 * HOUR_MICROS)
                    ],
                    "{shape}: {sql}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_bare_nvl2_with_an_integer_test_answers_the_session_wall_of_its_date() {
    for ansi in [true, false] {
        let session = session("America/New_York", ansi);
        run(&session, &format!("CREATE TEMPORARY VIEW p AS {ROWS}")).await;
        let sql = "SELECT n, nvl2(CASE WHEN n = 1 THEN 1 END, ts, d) FROM p ORDER BY n";
        let got = column(&run(&session, sql).await);
        assert_eq!(
            got.data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            "{sql}"
        );
        assert_eq!(
            leaves(&got),
            vec![
                Some(STAMP_MICROS + 5 * HOUR_MICROS),
                Some(FAR_MICROS + 5 * HOUR_MICROS)
            ],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_bare_nvl2_keeps_a_timestamp_beside_an_untyped_null() {
    let zoned = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
    let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
    let wall = "CAST('2026-01-02 03:04:05.123456789' AS timestamp_ns)";
    for ansi in [true, false] {
        let session = session("America/New_York", ansi);
        run(&session, &format!("CREATE TEMPORARY VIEW p AS {ROWS}")).await;
        for (sql, data_type, first) in [
            (
                "SELECT n, nvl2(CASE WHEN n = 1 THEN 1 END, ts, NULL) FROM p ORDER BY n".to_owned(),
                &zoned,
                STAMP_MICROS + 5 * HOUR_MICROS,
            ),
            (
                "SELECT n, nvl2(CASE WHEN n = 2 THEN 1 END, NULL, ts) FROM p ORDER BY n".to_owned(),
                &zoned,
                STAMP_MICROS + 5 * HOUR_MICROS,
            ),
            (
                format!(
                    "SELECT n, nvl2(CASE WHEN n = 1 THEN 1 END, {wall}, NULL) FROM p ORDER BY n"
                ),
                &nanos,
                1_767_323_045_123_456_789,
            ),
        ] {
            let got = column(&run(&session, &sql).await);
            assert_eq!(got.data_type(), data_type, "{sql}");
            assert_eq!(leaves(&got), vec![Some(first), None], "{sql}");
        }
    }
}

const NAIVE_ROWS: &str = "SELECT * FROM VALUES (1, TIMESTAMP_NTZ '2024-01-02 03:04:05', \
                          DATE '2024-01-02'), (2, TIMESTAMP_NTZ '2024-01-02 03:04:05', \
                          DATE '9999-12-31') AS p(n, tz, d)";

#[tokio::test]
async fn a_date_beside_a_naive_timestamp_is_its_wall_at_every_depth() {
    for ansi in [true, false] {
        let session = session("America/New_York", ansi);
        run(
            &session,
            &format!("CREATE TEMPORARY VIEW p AS {NAIVE_ROWS}"),
        )
        .await;
        for build in [
            "{x}",
            "array({x})",
            "named_struct('a', {x})",
            "map('k', {x})",
        ] {
            let (left, right) = (build.replace("{x}", "tz"), build.replace("{x}", "d"));
            for sql in [
                format!("SELECT n, CASE WHEN n = 1 THEN {left} ELSE {right} END FROM p ORDER BY n"),
                format!(
                    "SELECT n, coalesce(CASE WHEN n = 1 THEN {left} END, {right}) FROM p ORDER BY n"
                ),
                format!(
                    "SELECT n, v FROM (SELECT n, {left} AS v FROM p WHERE n = 1 UNION ALL \
                     SELECT n, {right} FROM p WHERE n = 2) u ORDER BY n"
                ),
            ] {
                let got = column(&run(&session, &sql).await);
                assert_eq!(
                    leaf_type(got.data_type()),
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    "{sql}"
                );
                assert_eq!(
                    leaves(&got),
                    vec![Some(STAMP_MICROS), Some(FAR_MICROS)],
                    "{sql}"
                );
            }
        }
    }
}

async fn catalog(session: &ReparkSession) -> TempDir {
    let warehouse = TempDir::new().expect("warehouse");
    session
        .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
        .await
        .expect("catalog");
    run(session, "CREATE NAMESPACE ice.ns").await;
    run(session, &format!("CREATE TEMPORARY VIEW p AS {ROWS}")).await;
    warehouse
}

fn files_under(root: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(root) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| {
            let path = entry.path();
            if path.is_dir() { files_under(&path) } else { 1 }
        })
        .sum()
}

const LEAVES: [(&str, &str, &str); 3] = [
    ("array", "ARRAY<timestamptz_ns>", "array({x})"),
    (
        "struct",
        "STRUCT<v: timestamptz_ns>",
        "named_struct('v', {x})",
    ),
    ("map value", "MAP<STRING, timestamptz_ns>", "map('k', {x})"),
];
const WRITES: [(&str, &str); 6] = [
    ("insert values", "INSERT INTO {t} VALUES (2, {far})"),
    ("update", "UPDATE {t} SET v = {far} WHERE n = 2"),
    ("insert select", "INSERT INTO {t} SELECT n, {v} FROM p"),
    (
        "insert overwrite",
        "INSERT OVERWRITE {t} SELECT n, {v} FROM p",
    ),
    (
        "merge insert",
        "MERGE INTO {t} t USING p s ON t.n = s.n + 10 WHEN NOT MATCHED THEN INSERT (n, v) \
         VALUES (s.n, {sv})",
    ),
    (
        "merge update",
        "MERGE INTO {t} t USING p s ON t.n = s.n WHEN MATCHED THEN UPDATE SET v = {sv}",
    ),
];

#[tokio::test]
async fn a_nested_date_past_the_nanosecond_range_is_refused_by_name_and_nothing_is_stored() {
    let session = session("UTC", true);
    let warehouse = catalog(&session).await;
    let mut wrong = Vec::new();
    for (index, (shape, column_type, build)) in LEAVES.iter().enumerate() {
        for (door, write) in WRITES {
            let table = format!("ice.ns.t{index}_{}", door.replace(' ', "_"));
            run(
                &session,
                &format!(
                    "CREATE TABLE {table} (n INT, v {column_type}) USING iceberg \
                     TBLPROPERTIES ('format-version'='3')"
                ),
            )
            .await;
            run(
                &session,
                &format!("INSERT INTO {table} (n) VALUES (1), (2)"),
            )
            .await;
            let before = files_under(warehouse.path());
            let statement = write
                .replace("{t}", &table)
                .replace("{far}", &build.replace("{x}", "DATE '9999-12-31'"))
                .replace("{v}", &build.replace("{x}", "d"))
                .replace("{sv}", &build.replace("{x}", "s.d"));
            match attempt(&session, &statement).await {
                Ok(_) => wrong.push(format!("{shape} / {door}: stored")),
                Err(error) if !error.contains(OVERFLOW) => {
                    wrong.push(format!("{shape} / {door}: {error}"));
                }
                Err(_) => {}
            }
            if files_under(warehouse.path()) != before {
                wrong.push(format!("{shape} / {door}: a file was written"));
            }
        }
    }
    assert_eq!(wrong, Vec::<String>::new());
}

#[tokio::test]
async fn without_ansi_a_nested_date_past_the_range_stores_a_null_leaf_and_in_range_dates_store_as_before()
 {
    let session = session("UTC", false);
    let _warehouse = catalog(&session).await;
    for (index, (shape, column_type, build)) in LEAVES.iter().enumerate() {
        let table = format!("ice.ns.lenient{index}");
        run(
            &session,
            &format!(
                "CREATE TABLE {table} (n INT, v {column_type}) USING iceberg \
                 TBLPROPERTIES ('format-version'='3')"
            ),
        )
        .await;
        run(
            &session,
            &format!(
                "INSERT INTO {table} SELECT n, {} FROM p",
                build.replace("{x}", "d")
            ),
        )
        .await;
        let got = column(&run(&session, &format!("SELECT n, v FROM {table} ORDER BY n")).await);
        assert_eq!(leaves(&got), vec![Some(NEAR_DAY_NANOS), None], "{shape}");
    }
}

#[tokio::test]
async fn a_nested_union_of_a_date_and_a_timestamp_creates_spark_column_types() {
    let session = session("UTC", true);
    let _warehouse = catalog(&session).await;
    for (index, (shape, build)) in SHAPES.iter().enumerate() {
        let (left, right) = (build.replace("{x}", "ts"), build.replace("{x}", "d"));
        let table = format!("ice.ns.ctas{index}");
        run(
            &session,
            &format!(
                "CREATE TABLE {table} USING iceberg AS \
                 SELECT n, CASE WHEN n = 1 THEN {left} ELSE {right} END AS v FROM p"
            ),
        )
        .await;
        let got = column(&run(&session, &format!("SELECT n, v FROM {table} ORDER BY n")).await);
        assert_eq!(
            leaf_type(got.data_type()),
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            "{shape}"
        );
        assert_eq!(
            leaves(&got),
            vec![Some(STAMP_MICROS), Some(FAR_MICROS)],
            "{shape}"
        );
    }
}

fn ntz_session(zone: &str, ansi: bool) -> ReparkSession {
    ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .config("spark.sql.session.timeZone", zone)
        .config(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .build()
        .expect("session")
}

#[tokio::test]
async fn under_a_timestamp_ntz_session_a_nested_date_beside_a_timestamp_literal_is_its_wall() {
    let stamp = "TIMESTAMP '2024-01-02 03:04:05'";
    let far = "DATE '9999-12-31'";
    for ansi in [true, false] {
        let session = ntz_session("America/New_York", ansi);
        for (shape, build) in SHAPES {
            let (left, right) = (build.replace("{x}", stamp), build.replace("{x}", far));
            for (sql, expected) in [
                (
                    format!("SELECT CASE WHEN length('a') = 2 THEN {left} ELSE {right} END"),
                    vec![Some(FAR_MICROS)],
                ),
                (
                    format!("SELECT coalesce(CASE WHEN length('a') = 2 THEN {left} END, {right})"),
                    vec![Some(FAR_MICROS)],
                ),
                (
                    format!(
                        "SELECT v FROM (SELECT 1 AS n, {left} AS v UNION ALL \
                         SELECT 2 AS n, {right} AS v) u ORDER BY n"
                    ),
                    vec![Some(STAMP_MICROS), Some(FAR_MICROS)],
                ),
            ] {
                let got = column(&run(&session, &sql).await);
                assert_eq!(
                    leaf_type(got.data_type()),
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    "{shape}: {sql}"
                );
                assert_eq!(leaves(&got), expected, "{shape}: {sql}");
            }
        }
    }
}

#[tokio::test]
async fn under_a_timestamp_ntz_session_values_rows_and_their_insert_keep_the_wall() {
    let stamp = "TIMESTAMP '2024-01-02 03:04:05'";
    let far = "DATE '9999-12-31'";
    for ansi in [true, false] {
        let session = ntz_session("America/New_York", ansi);
        let _warehouse = catalog(&session).await;
        for (index, (shape, build)) in SHAPES.iter().enumerate() {
            if *shape == "map value" {
                continue;
            }
            let (left, right) = (build.replace("{x}", stamp), build.replace("{x}", far));
            let rows = format!("(1, {right}), (2, {left})");
            let selected = format!("SELECT v FROM VALUES {rows} AS s(n, v) ORDER BY n");
            let got = column(&run(&session, &selected).await);
            assert_eq!(
                leaf_type(got.data_type()),
                DataType::Timestamp(TimeUnit::Microsecond, None),
                "{shape}: {selected}"
            );
            assert_eq!(
                leaves(&got),
                vec![Some(FAR_MICROS), Some(STAMP_MICROS)],
                "{shape}: {selected}"
            );
            if *shape != "array" {
                continue;
            }
            let table = format!("ice.ns.walls{index}_{ansi}");
            run(
                &session,
                &format!("CREATE TABLE {table} (n INT, v ARRAY<TIMESTAMP>) USING iceberg"),
            )
            .await;
            run(&session, &format!("INSERT INTO {table} VALUES {rows}")).await;
            let stored =
                column(&run(&session, &format!("SELECT n, v FROM {table} ORDER BY n")).await);
            assert_eq!(
                leaf_type(stored.data_type()),
                DataType::Timestamp(TimeUnit::Microsecond, None),
                "{table}"
            );
            assert_eq!(
                leaves(&stored),
                vec![Some(FAR_MICROS), Some(STAMP_MICROS)],
                "{table}"
            );
        }
    }
}

#[tokio::test]
async fn values_rows_typed_by_the_insert_target_store_into_the_target_type() {
    const DAY_MICROS: i64 = 86_400_000_000;
    let session = session("UTC", true);
    let _warehouse = catalog(&session).await;
    let stamp = "TIMESTAMP '2024-01-02 03:04:05'";
    let near_days = STAMP_MICROS / DAY_MICROS;
    let far_days = FAR_MICROS / DAY_MICROS;
    for (index, (column_type, rows, expected)) in [
        (
            "DATE",
            format!("(1, NULL), (2, {stamp})"),
            vec![None, Some(near_days)],
        ),
        (
            "ARRAY<DATE>",
            format!("(1, array(DATE '9999-12-31')), (2, array({stamp}))"),
            vec![Some(far_days), Some(near_days)],
        ),
        (
            "ARRAY<TIMESTAMP>",
            format!(
                "(1, CASE WHEN length('a') = 1 THEN array(DATE '9999-12-31') \
                 ELSE array({stamp}) END)"
            ),
            vec![Some(FAR_MICROS)],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let table = format!("ice.ns.typed{index}");
        run(
            &session,
            &format!("CREATE TABLE {table} (n INT, v {column_type}) USING iceberg"),
        )
        .await;
        run(&session, &format!("INSERT INTO {table} VALUES {rows}")).await;
        let got = column(&run(&session, &format!("SELECT n, v FROM {table} ORDER BY n")).await);
        assert_eq!(leaves(&got), expected, "{column_type}: {rows}");
    }
}
