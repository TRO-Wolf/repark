use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, AsArray, Date32Array, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{
    DataType, Field, Int32Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::{Expr, LogicalPlan, col};
use datafusion::prelude::DataFrame;
use repark_core::{ReparkSession, default_cast_fields, is_default_cast_field};
use repark_functions::spark_type_planner::written_type_field;
use repark_functions::timestamp_type::SPARK_SQL_TIMESTAMP_TYPE_KEY;
use repark_spark::{SparkDialect, SparkExtension};
use tempfile::TempDir;

const SETUP: [&str; 5] = [
    "CREATE NAMESPACE ice.ns",
    "CREATE TABLE ice.ns.t (id INT, l TIMESTAMP_LTZ, n TIMESTAMP_NTZ, s STRING, dbl DOUBLE, \
     d DATE) USING iceberg",
    "INSERT INTO ice.ns.t SELECT id, CAST(ls AS TIMESTAMP_LTZ), CAST(ns AS TIMESTAMP_NTZ), s, \
     dbl, CAST(ds AS DATE) FROM VALUES \
     (1, '2024-03-10 07:30:00 UTC', '2024-03-10 02:30:00', '2024-03-10 02:30:00', 1.5, \
     '2024-03-10'), \
     (2, '2024-11-03 06:30:00 UTC', '2024-11-03 01:30:00', '2024-11-03 01:30:00', 172802.25, \
     '2024-11-03'), \
     (3, '2024-04-06 15:15:00 UTC', '2024-10-06 02:15:00', '2024-10-06 02:15:00', -0.5, \
     '2024-04-06'), \
     (4, NULL, NULL, NULL, NULL, NULL) AS x(id, ls, ns, s, dbl, ds)",
    "CREATE OR REPLACE TEMP VIEW v1 AS SELECT id, CAST(n AS TIMESTAMP_LTZ) AS a, \
     CAST(dbl AS TIMESTAMP_LTZ) AS b, CAST(s AS TIMESTAMP) AS c, CAST(l AS TIMESTAMP) AS w, l \
     FROM ice.ns.t",
    "CREATE OR REPLACE TEMP VIEW v2 AS SELECT * FROM v1 WHERE id > 1",
];

const ANSWERED: [&str; 16] = [
    "B01", "B03", "B04", "B06", "B08", "B09", "B13", "B14", "B15", "B16", "B25", "B26", "B27",
    "V02", "V03", "V04",
];

const STATEMENTS: [(&str, &str); 62] = [
    (
        "B01",
        "SELECT CAST(dbl AS TIMESTAMP_LTZ) AS k, count(*) AS c FROM ice.ns.t GROUP BY 1",
    ),
    (
        "B02",
        "SELECT CAST(dbl AS TIMESTAMP) AS k, count(*) AS c FROM ice.ns.t GROUP BY 1",
    ),
    (
        "B03",
        "SELECT CAST(l AS TIMESTAMP_LTZ) AS k, count(*) AS c FROM ice.ns.t GROUP BY 1",
    ),
    (
        "B04",
        "SELECT CAST(n AS TIMESTAMP_LTZ) AS k, count(*) AS c FROM ice.ns.t GROUP BY 1",
    ),
    (
        "B05",
        "SELECT CAST(s AS TIMESTAMP) AS k, count(*) AS c FROM ice.ns.t GROUP BY 1",
    ),
    (
        "B06",
        "SELECT DISTINCT CAST(dbl AS TIMESTAMP_LTZ) AS k FROM ice.ns.t",
    ),
    (
        "B07",
        "SELECT CAST(l AS TIMESTAMP_LTZ) AS k FROM ice.ns.t EXCEPT ALL \
         SELECT CAST(l AS TIMESTAMP_LTZ) FROM ice.ns.t WHERE id = 1",
    ),
    (
        "B08",
        "SELECT CAST(l AS TIMESTAMP) AS k FROM ice.ns.t INTERSECT ALL \
         SELECT CAST(l AS TIMESTAMP) FROM ice.ns.t",
    ),
    (
        "B09",
        "SELECT CAST(dbl AS TIMESTAMP_LTZ) AS k FROM ice.ns.t INTERSECT ALL \
         SELECT CAST(dbl AS TIMESTAMP_LTZ) FROM ice.ns.t",
    ),
    (
        "B10",
        "SELECT CAST(n AS TIMESTAMP_LTZ) AS k FROM ice.ns.t EXCEPT \
         SELECT CAST(n AS TIMESTAMP_LTZ) FROM ice.ns.t WHERE id > 2",
    ),
    (
        "B11",
        "SELECT id, count(*) OVER (PARTITION BY CAST(l AS TIMESTAMP_LTZ)) AS c FROM ice.ns.t",
    ),
    (
        "B12",
        "SELECT id, rank() OVER (PARTITION BY CAST(dbl AS TIMESTAMP_LTZ) \
         ORDER BY CAST(n AS TIMESTAMP_LTZ)) AS r FROM ice.ns.t",
    ),
    (
        "B13",
        "SELECT a.id, b.id AS bid FROM ice.ns.t a JOIN ice.ns.t b \
         ON CAST(a.l AS TIMESTAMP_LTZ) = CAST(b.l AS TIMESTAMP_LTZ)",
    ),
    (
        "B14",
        "SELECT a.id, b.id AS bid FROM ice.ns.t a JOIN ice.ns.t b \
         ON CAST(a.dbl AS TIMESTAMP_LTZ) = CAST(b.dbl AS TIMESTAMP_LTZ)",
    ),
    (
        "B15",
        "SELECT id FROM ice.ns.t WHERE CAST(l AS TIMESTAMP_LTZ) IN \
         (SELECT CAST(l AS TIMESTAMP_LTZ) FROM ice.ns.t WHERE id < 3)",
    ),
    (
        "B16",
        "SELECT id, (SELECT max(CAST(dbl AS TIMESTAMP_LTZ)) FROM ice.ns.t) AS m FROM ice.ns.t",
    ),
    (
        "B17",
        "SELECT max(CAST(dbl AS TIMESTAMP_LTZ)) AS m, min(CAST(l AS TIMESTAMP)) AS mi, \
         count(DISTINCT CAST(n AS TIMESTAMP_LTZ)) AS cd FROM ice.ns.t",
    ),
    (
        "B22",
        "SELECT CAST(CAST(id AS DOUBLE) AS TIMESTAMP_LTZ) AS k, count(*) AS c FROM ice.ns.t \
         GROUP BY 1",
    ),
    (
        "B24",
        "SELECT CAST(CAST(dbl AS DECIMAL(20,3)) AS TIMESTAMP_LTZ) AS k, count(*) AS c \
         FROM ice.ns.t GROUP BY 1",
    ),
    (
        "B25",
        "SELECT CAST(dbl AS TIMESTAMP_LTZ) AS k FROM ice.ns.t UNION \
         SELECT CAST(dbl AS TIMESTAMP_LTZ) FROM ice.ns.t",
    ),
    (
        "B26",
        "SELECT k, count(*) AS c FROM (SELECT CAST(l AS TIMESTAMP) AS k FROM ice.ns.t) GROUP BY k",
    ),
    (
        "B27",
        "SELECT CAST(l AS TIMESTAMP_LTZ) AS k, count(*) AS c FROM ice.ns.t \
         GROUP BY CAST(l AS TIMESTAMP_LTZ) HAVING count(*) > 0",
    ),
    ("V01", "SELECT * FROM v1"),
    ("V02", "SELECT b, count(*) AS c FROM v1 GROUP BY b"),
    (
        "V03",
        "SELECT x.id, y.id AS yid FROM v1 x JOIN v1 y ON x.a = y.a",
    ),
    (
        "V04",
        "SELECT a, b, c FROM v2 EXCEPT ALL SELECT a, b, c FROM v1 WHERE id = 2",
    ),
    (
        "W01",
        "SELECT id, coalesce(w, l) AS v FROM (SELECT id, CAST(l AS TIMESTAMP) AS w, l \
         FROM ice.ns.t)",
    ),
    ("W02", "SELECT id, coalesce(w, l) AS v FROM v1"),
    ("W03", "SELECT coalesce(max(w), max(l)) AS v FROM v1"),
    (
        "W04",
        "SELECT a.id, coalesce(a.w, b.l) AS v FROM v1 a JOIN ice.ns.t b ON a.id = b.id",
    ),
    (
        "W05",
        "SELECT id, coalesce(w, l) AS v FROM (SELECT id, w, l FROM v1 UNION ALL \
         SELECT id, w, l FROM v1 WHERE id = 1)",
    ),
    (
        "W07",
        "SELECT id, coalesce(st.w, l) AS v FROM (SELECT id, \
         named_struct('w', CAST(l AS TIMESTAMP)) AS st, l FROM ice.ns.t)",
    ),
    ("W08", "SELECT id, w = l AS eq, w < l AS lt FROM v1"),
    (
        "W09",
        "SELECT id, CASE WHEN id > 3 THEN w ELSE l END AS v FROM v1",
    ),
    (
        "W10",
        "SELECT w AS v FROM v1 UNION ALL SELECT l FROM ice.ns.t",
    ),
    (
        "W11",
        "SELECT id, coalesce(w, l) AS v FROM (SELECT id, w, l FROM v1 ORDER BY id LIMIT 10)",
    ),
    (
        "W12",
        "SELECT id, coalesce(w, l) AS v FROM (SELECT id, first(w) AS w, first(l) AS l FROM v1 \
         GROUP BY id)",
    ),
    (
        "W15",
        "SELECT id, coalesce(w, l) AS v FROM (SELECT id, w, l, \
         row_number() OVER (ORDER BY id) AS r FROM v1)",
    ),
    (
        "W17",
        "SELECT a.id, a.w = b.l AS eq FROM (SELECT id, CAST(l AS TIMESTAMP) AS w \
         FROM ice.ns.t) a JOIN ice.ns.t b ON a.w = b.l",
    ),
    ("N01", "SELECT CAST(n AS TIMESTAMP_LTZ) FROM ice.ns.t"),
    ("N02", "SELECT CAST(s AS TIMESTAMP) FROM ice.ns.t"),
    ("N03", "SELECT CAST(d AS TIMESTAMP_LTZ) FROM ice.ns.t"),
    ("N04", "SELECT TRY_CAST(s AS TIMESTAMP_LTZ) FROM ice.ns.t"),
    ("N05", "SELECT CAST(l AS TIMESTAMP_LTZ) FROM ice.ns.t"),
    ("N06", "SELECT CAST(s AS TIMESTAMP_LTZ) FROM ice.ns.t"),
    ("N07", "SELECT CAST(dbl AS TIMESTAMP_LTZ) FROM ice.ns.t"),
    ("N08", "SELECT CAST(n AS TIMESTAMP) FROM ice.ns.t"),
    ("N09", "SELECT CAST('2024-03-10 02:30:00' AS TIMESTAMP_LTZ)"),
    ("N10", "SELECT CAST('2024-03-10 02:30:00' AS TIMESTAMP)"),
    ("P01", "SELECT id, CAST(l AS TIMESTAMP) AS w FROM ice.ns.t"),
    (
        "P04",
        "SELECT id, TRY_CAST(l AS TIMESTAMP) AS w FROM ice.ns.t",
    ),
    (
        "P08",
        "SELECT CAST(TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC' AS TIMESTAMP) AS a",
    ),
    (
        "P11",
        "SELECT id, date_trunc('HOUR', CAST(l AS TIMESTAMP)) AS w FROM ice.ns.t",
    ),
    ("R05", "SELECT id, CAST(w AS TIMESTAMP_LTZ) AS v FROM v1"),
    (
        "R09",
        "SELECT id, greatest(w, l) AS g, w IN (l) AS i, w BETWEEN l AND l AS b FROM v1",
    ),
    ("R11", "SELECT id, l - w AS d FROM v1"),
    (
        "R12",
        "SELECT id, array(w, l) AS a, map('w', w, 'l', l) AS m FROM v1",
    ),
    (
        "R14",
        "SELECT id, unix_micros(CAST(w AS TIMESTAMP_LTZ)) AS u FROM v1",
    ),
    (
        "S01",
        "SELECT id FROM ice.ns.t WHERE n IN (SELECT l FROM ice.ns.t)",
    ),
    (
        "S02",
        "SELECT coalesce(named_struct('w', w), named_struct('w', l)) AS v FROM v1",
    ),
    (
        "S03",
        "SELECT CASE WHEN rid > 0 THEN n ELSE CAST('2024-06-01 12:00:00' AS TIMESTAMP_LTZ) END \
         AS v FROM (SELECT id AS rid, n FROM ice.ns.t)",
    ),
    (
        "S04",
        "SELECT k, count(*) AS c FROM (SELECT CAST(l AS TIMESTAMP_LTZ) AS k FROM ice.ns.t) \
         GROUP BY k",
    ),
];

async fn run(session: &ReparkSession, sql: &str) {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run `{sql}`: {error}"));
}

async fn session(built_ntz: bool, zone: &str, warehouse: &TempDir) -> ReparkSession {
    let mut builder = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("spark.sql.session.timeZone", zone);
    if built_ntz {
        builder = builder.config(SPARK_SQL_TIMESTAMP_TYPE_KEY, "TIMESTAMP_NTZ");
    }
    let session = builder.build().expect("session");
    session
        .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
        .await
        .expect("catalog");
    for sql in SETUP {
        run(&session, sql).await;
    }
    session
}

fn has_cast_field(plan: &LogicalPlan) -> bool {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            found = expr
                .exists(|node| {
                    Ok(matches!(
                        node,
                        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
                            if !is_default_cast_field(field)
                    ))
                })
                .expect("walk");
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })
    .expect("walk");
    found
}

fn refuse_internal(key: &str, error: &str) {
    assert!(
        !error.contains("Internal error") && !error.contains("Physical input schema"),
        "{key}: {error}"
    );
}

async fn holds(key: &str, frame: DataFrame, answered: bool) -> bool {
    let optimized = match frame.clone().into_optimized_plan() {
        Ok(plan) => plan,
        Err(error) => {
            refuse_internal(key, &error.to_string());
            assert!(!answered, "{key}: {error}");
            return false;
        }
    };
    let tagged = has_cast_field(&optimized);
    let handed = default_cast_fields(&optimized).expect("default fields");
    assert!(
        !has_cast_field(handed.as_ref()),
        "{key}: a cast with a non-default target field reaches the physical planner:\n{}",
        handed.display_indent()
    );
    match frame.collect().await {
        Ok(_) => {}
        Err(error) => {
            refuse_internal(key, &error.to_string());
            assert!(!answered, "{key}: {error}");
        }
    }
    tagged
}

fn written_cast(column: &str, spec: &str, try_cast: bool) -> Expr {
    let instant = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let field = written_type_field(spec, instant);
    if try_cast {
        Expr::TryCast(TryCast::new_from_field(Box::new(col(column)), field))
    } else {
        Expr::Cast(Cast::new_from_field(Box::new(col(column)), field))
    }
}

async fn frames(session: &ReparkSession) -> Vec<(&'static str, DataFrame)> {
    let table = session.sql("SELECT * FROM ice.ns.t").await.expect("table");
    let cast = |column, spec, try_cast| written_cast(column, spec, try_cast).alias("k");
    vec![
        (
            "B18",
            table
                .clone()
                .aggregate(vec![cast("dbl", "timestamp", false)], vec![])
                .expect("B18"),
        ),
        (
            "B20",
            table
                .clone()
                .select(vec![cast("dbl", "timestamp", false)])
                .and_then(DataFrame::distinct)
                .expect("B20"),
        ),
        (
            "B29",
            table
                .clone()
                .select(vec![cast("n", "timestamp", false), col("dbl")])
                .and_then(|frame| frame.aggregate(vec![col("k")], vec![]))
                .expect("B29"),
        ),
        (
            "D07",
            table
                .clone()
                .select(vec![cast("l", "timestamp", true)])
                .and_then(DataFrame::distinct)
                .expect("D07"),
        ),
        (
            "E05",
            table
                .clone()
                .select(vec![cast("l", "timestamp_ltz", false)])
                .and_then(DataFrame::distinct)
                .expect("E05"),
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_written_cast_field_reaches_the_physical_planner() {
    for built_ntz in [false, true] {
        for zone in ["America/New_York", "Australia/Lord_Howe"] {
            let warehouse = TempDir::new().expect("warehouse");
            let session = session(built_ntz, zone, &warehouse).await;
            let mut tagged = 0;
            for (key, sql) in STATEMENTS {
                let answered = ANSWERED.contains(&key);
                let label = format!("{key} built={built_ntz} {zone}");
                match session.sql(sql).await {
                    Ok(frame) => tagged += usize::from(holds(&label, frame, answered).await),
                    Err(error) => {
                        refuse_internal(&label, &error.to_string());
                        assert!(!answered, "{label}: {error}");
                    }
                }
            }
            for (key, frame) in frames(&session).await {
                let label = format!("{key} built={built_ntz} {zone}");
                tagged += usize::from(holds(&label, frame, true).await);
            }
            if built_ntz {
                assert!(
                    tagged > 10,
                    "{zone}: only {tagged} plans carried a written cast field"
                );
            }
        }
    }
}

const KNOWN_FIELDS: [&str; 4] = ["staged", "timestamp", "timestamp_ltz", "ts"];

const STAGED: [&str; 3] = [
    "SELECT id FROM ice.ns.t WHERE n = to_timestamp('2024-03-10 02:30:00')",
    "SELECT id FROM ice.ns.t WHERE n IN (make_timestamp(2024, 3, 10, 2, 30, 0), l)",
    "SELECT id FROM ice.ns.t WHERE n BETWEEN to_timestamp('2024-01-01 00:00:00') AND l",
];

fn cast_field_names(plan: &LogicalPlan) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|node| {
                if let Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) = node
                    && !is_default_cast_field(field)
                {
                    names.insert(field.name().clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })
    .expect("walk");
    names
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_cast_field_is_a_known_tag() {
    let known: BTreeSet<String> = KNOWN_FIELDS.iter().map(|name| (*name).to_owned()).collect();
    let mut seen = BTreeSet::new();
    for built_ntz in [false, true] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = session(built_ntz, "America/New_York", &warehouse).await;
        for sql in STATEMENTS.iter().map(|(_, sql)| *sql).chain(STAGED) {
            let Ok(frame) = session.sql(sql).await else {
                continue;
            };
            let Ok(plan) = frame.into_optimized_plan() else {
                continue;
            };
            seen.extend(cast_field_names(&plan));
            let handed = default_cast_fields(&plan).expect("default fields");
            assert!(cast_field_names(handed.as_ref()).is_empty(), "{sql}");
        }
    }
    let unknown: Vec<&String> = seen.difference(&known).collect();
    assert!(
        unknown.is_empty(),
        "unknown cast fields {unknown:?} in {seen:?}"
    );
    assert!(!seen.contains("staged"), "{seen:?}");
}

const FAR_WALLS: [i64; 4] = [
    1_705_305_600_000_000,
    16_738_315_200_000_000,
    253_402_300_799_000_000,
    -62_135_596_800_000_000,
];
const FAR_INSTANTS: [i64; 4] = [
    1_705_323_600_000_000,
    16_738_329_600_000_000,
    253_402_300_799_000_000,
    -62_135_510_400_000_000,
];

fn far_rows() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("n", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("d", DataType::Date32, false),
        Field::new(
            "l",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("s", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            Arc::new(TimestampMicrosecondArray::from(FAR_WALLS.to_vec())),
            Arc::new(Date32Array::from(vec![
                19_737, 193_730, 2_932_896, -719_162,
            ])),
            Arc::new(TimestampMicrosecondArray::from(FAR_INSTANTS.to_vec()).with_timezone("UTC")),
            Arc::new(StringArray::from(vec![
                "2024-01-15 08:00:00",
                "2500-06-01 12:00:00",
                "9999-12-31 23:59:59",
                "0001-01-01 00:00:00",
            ])),
        ],
    )
    .expect("far rows")
}

fn built_far_session(ansi: &str) -> ReparkSession {
    far_session(true, ansi)
}

fn far_session(built_ntz: bool, ansi: &str) -> ReparkSession {
    let mut builder = ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.ansi.enabled", ansi);
    if built_ntz {
        builder = builder.config(SPARK_SQL_TIMESTAMP_TYPE_KEY, "TIMESTAMP_NTZ");
    }
    let session = builder.build().expect("session");
    session
        .context()
        .register_batch("w", far_rows())
        .expect("register");
    session
}

async fn far_batches(session: &ReparkSession, sql: &str) -> Vec<RecordBatch> {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run `{sql}`: {error}"))
}

async fn timestamp_columns(
    session: &ReparkSession,
    sql: &str,
) -> Vec<(i32, Vec<(DataType, Option<i64>)>)> {
    let mut rows = Vec::new();
    for batch in far_batches(session, sql).await {
        let ids = batch.column(0).as_primitive::<Int32Type>();
        for row in 0..batch.num_rows() {
            let mut cells = Vec::new();
            for column in batch.columns().iter().skip(1) {
                let value = if matches!(column.data_type(), DataType::Timestamp(_, _)) {
                    let values = column.as_primitive::<TimestampMicrosecondType>();
                    values.is_valid(row).then(|| values.value(row))
                } else {
                    let values = column.as_primitive::<Int64Type>();
                    values.is_valid(row).then(|| values.value(row))
                };
                cells.push((column.data_type().clone(), value));
            }
            rows.push((ids.value(row), cells));
        }
    }
    rows.sort_by_key(|(id, _)| *id);
    rows
}

#[tokio::test]
async fn a_keyword_try_cast_takes_the_road_of_cast_in_a_built_session() {
    let wall = DataType::Timestamp(TimeUnit::Microsecond, None);
    let spark_first_row = [
        ("n", 1_705_305_600_000_000),
        ("d", 1_705_276_800_000_000),
        ("l", 1_705_305_600_000_000),
        ("s", 1_705_305_600_000_000),
    ];
    for ansi in ["false", "true"] {
        let session = built_far_session(ansi);
        for (source, spark) in spark_first_row {
            let sql = format!(
                "SELECT id, CAST({source} AS TIMESTAMP) AS c, TRY_CAST({source} AS TIMESTAMP) AS t \
                 FROM w"
            );
            let rows = timestamp_columns(&session, &sql).await;
            assert_eq!(rows.len(), 4, "{sql}");
            for (id, cells) in &rows {
                assert_eq!(cells[0].0, wall, "{sql} row {id} ansi={ansi}");
                assert_eq!(cells[1], cells[0], "{sql} row {id} ansi={ansi}");
            }
            assert_eq!(rows[0].1[1].1, Some(spark), "{sql} ansi={ansi}");
        }
        let seconds = timestamp_columns(
            &session,
            "SELECT id, unix_timestamp(TRY_CAST(n AS TIMESTAMP)) AS u FROM w WHERE id = 1",
        )
        .await;
        assert_eq!(seconds[0].1[0].1, Some(1_705_305_600), "ansi={ansi}");
    }
}

#[tokio::test]
async fn walls_and_instants_far_from_1970_keep_microseconds_in_a_built_session() {
    let wall = DataType::Timestamp(TimeUnit::Microsecond, None);
    for ansi in ["false", "true"] {
        let session = built_far_session(ansi);
        let rows = timestamp_columns(
            &session,
            "SELECT id, unix_micros(CAST(coalesce(greatest(n, n), CASE WHEN id > 3 THEN \
             CAST(d AS TIMESTAMP) ELSE l END) AS TIMESTAMP_LTZ)) AS c0, \
             unix_micros(CAST(n AS TIMESTAMP_LTZ)) AS c1, CAST(n AS TIMESTAMP_NTZ) AS c2 FROM w",
        )
        .await;
        assert_eq!(rows.len(), 4, "ansi={ansi}");
        for (index, (id, cells)) in rows.iter().enumerate() {
            assert_eq!(cells[0].1, cells[1].1, "row {id} ansi={ansi}");
            assert_eq!(cells[2], (wall.clone(), Some(FAR_WALLS[index])), "row {id}");
        }
        assert_eq!(rows[0].1[0].1, Some(1_705_323_600_000_000), "ansi={ansi}");
        assert_eq!(rows[1].1[0].1, Some(16_738_329_600_000_000), "ansi={ansi}");
        assert_eq!(rows[2].1[0].1, Some(253_402_318_799_000_000), "ansi={ansi}");
        let instants = timestamp_columns(&session, "SELECT id, to_timestamp(l) AS v FROM w").await;
        let read: Vec<Option<i64>> = instants.iter().map(|(_, cells)| cells[0].1).collect();
        assert_eq!(read, FAR_INSTANTS.map(Some).to_vec(), "ansi={ansi}");
    }
}

#[tokio::test]
async fn text_beside_a_case_that_becomes_an_instant_keeps_microseconds() {
    let sql = "SELECT id, CASE WHEN id > 3 THEN nvl(CAST(d AS TIMESTAMP_NTZ), \
               TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC') ELSE CASE WHEN id > 1 THEN \
               TRY_CAST(s AS TIMESTAMP_NTZ) ELSE to_timestamp_ltz(n) END END AS v FROM w";
    let mut answers = Vec::new();
    for ansi in ["false", "true"] {
        let session = far_session(false, ansi);
        let rows = timestamp_columns(&session, sql).await;
        let read: Vec<Option<i64>> = rows.iter().map(|(_, cells)| cells[0].1).collect();
        assert_eq!(
            read[..3],
            [
                Some(1_705_323_600_000_000),
                Some(16_738_329_600_000_000),
                Some(253_402_318_799_000_000),
            ],
            "ansi={ansi}"
        );
        answers.push(read);
    }
    assert_eq!(answers[0], answers[1]);
}

#[tokio::test]
async fn text_beside_a_case_that_becomes_an_instant_keeps_microseconds_through_a_union() {
    let sql = "SELECT id, CASE WHEN id > 3 THEN nvl(CAST(d AS TIMESTAMP_NTZ), \
               TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC') ELSE CASE WHEN id > 1 THEN \
               TRY_CAST(s AS TIMESTAMP_NTZ) ELSE to_timestamp_ltz(n) END END AS v FROM w \
               UNION ALL SELECT id + 100, CASE WHEN id > 16 THEN \
               CAST(TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC' AS TIMESTAMP_NTZ) ELSE \
               coalesce(TIMESTAMP '2024-11-03 01:30:00', CAST(d AS TIMESTAMP_NTZ)) END FROM w";
    for ansi in ["false", "true"] {
        let session = far_session(false, ansi);
        let rows = timestamp_columns(&session, sql).await;
        let read: Vec<Option<i64>> = rows.iter().map(|(_, cells)| cells[0].1).collect();
        assert_eq!(
            read[..3],
            [
                Some(1_705_323_600_000_000),
                Some(16_738_329_600_000_000),
                Some(253_402_318_799_000_000),
            ],
            "ansi={ansi}"
        );
    }
}
