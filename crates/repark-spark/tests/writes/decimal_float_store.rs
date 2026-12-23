use std::sync::Arc;

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use iceberg::{NamespaceIdent, TableIdent};
use repark_core::ReparkSession;
use repark_iceberg::write::conform_stage::{StageSite, conform_table_frame};
use repark_iceberg::write::overwrite::positional_map_overwrite_batch;
use repark_spark::{SparkDialect, SparkExtension};
use tempfile::TempDir;

const COLUMNS: &str =
    "(n INT, d DECIMAL(10,2), f FLOAT, i INT, tf FLOAT, ti INT, ts STRING) USING iceberg";
const SEED: &str =
    "INSERT INTO ice.ns.t (n, d, f, i) VALUES (1, 1.50, 1.5, 2), (2, NULL, NULL, NULL)";

fn session(ansi: bool) -> ReparkSession {
    ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect))
        .with_extension(Arc::new(SparkExtension))
        .config(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .build()
        .expect("session")
}

async fn collect(session: &ReparkSession, sql: &str) -> Vec<RecordBatch> {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

async fn fresh(session: &ReparkSession) {
    for sql in [
        "DROP TABLE IF EXISTS ice.ns.t".to_string(),
        format!("CREATE TABLE ice.ns.t {COLUMNS}"),
        SEED.to_string(),
    ] {
        collect(session, &sql).await;
    }
}

fn cells(batches: &[RecordBatch]) -> Vec<(DataType, String)> {
    let mut found = Vec::new();
    for batch in batches {
        for column in batch.columns() {
            for row in 0..column.len() {
                found.push((
                    column.data_type().clone(),
                    array_value_to_string(column, row).expect("value"),
                ));
            }
        }
    }
    found
}

async fn stored(session: &ReparkSession, column: &str) -> Vec<(DataType, String)> {
    cells(
        &collect(
            session,
            &format!("SELECT {column} FROM ice.ns.t ORDER BY n"),
        )
        .await,
    )
}

async fn spark_door(ansi: bool) -> (ReparkSession, TempDir) {
    let session = session(ansi);
    let warehouse = TempDir::new().expect("warehouse");
    session
        .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
        .await
        .expect("catalog");
    collect(&session, "CREATE NAMESPACE ice.ns").await;
    (session, warehouse)
}

fn float(value: &str) -> (DataType, String) {
    (DataType::Float32, value.to_string())
}

#[tokio::test]
async fn every_statement_store_casts_the_retyped_value_to_the_column() {
    let (session, _warehouse) = spark_door(true).await;
    for statement in [
        "UPDATE ice.ns.t SET tf = f * 1.1",
        "UPDATE ice.ns.t SET tf = f * 1.1 WHERE true",
        "UPDATE ice.ns.t SET tf = f * 1.1 WHERE n > 0",
        "MERGE INTO ice.ns.t t USING (SELECT n AS k FROM ice.ns.t) s ON t.n = s.k \
         WHEN MATCHED THEN UPDATE SET tf = t.f * 1.1",
    ] {
        fresh(&session).await;
        collect(&session, statement).await;
        assert_eq!(
            stored(&session, "tf").await,
            [float("1.65"), float("")],
            "{statement}"
        );
    }
    for statement in [
        "INSERT INTO ice.ns.t (n, tf) SELECT n + 10, f * 1.1 FROM ice.ns.t WHERE n = 1",
        "INSERT INTO ice.ns.t SELECT n + 10, d, f, i, f + d, ti, ts FROM ice.ns.t WHERE n = 1",
        "INSERT INTO ice.ns.t (n, tf) SELECT 11, CAST(1.5 AS FLOAT) * 1.1",
        "INSERT INTO ice.ns.t (n, tf) VALUES (11, CAST(1.5 AS FLOAT) * 1.1)",
    ] {
        fresh(&session).await;
        collect(&session, statement).await;
        let found = stored(&session, "tf").await;
        assert_eq!(
            found.last(),
            Some(&float(if statement.contains("f + d") {
                "3.0"
            } else {
                "1.65"
            })),
            "{statement}"
        );
    }
    fresh(&session).await;
    collect(
        &session,
        "UPDATE ice.ns.t SET ti = try_add(i, 1.5), ts = f * 1.1",
    )
    .await;
    assert_eq!(
        stored(&session, "ti, ts").await,
        [
            (DataType::Int32, "3".to_string()),
            (DataType::Int32, String::new()),
            (DataType::Utf8, "1.6500000000000001".to_string()),
            (DataType::Utf8, String::new()),
        ]
    );
}

#[tokio::test]
async fn the_micro_batch_sink_stores_the_retyped_value_as_the_column() {
    let (session, _warehouse) = spark_door(true).await;
    fresh(&session).await;
    let catalog = session
        .catalogs_snapshot()
        .get("ice")
        .cloned()
        .expect("catalog");
    let sink = catalog
        .load_table(&TableIdent::new(
            NamespaceIdent::new("ns".to_string()),
            "t".to_string(),
        ))
        .await
        .expect("table");
    let frame = session
        .sql("SELECT n + 10 AS n, d, f, i, f * 1.1 AS tf, try_add(i, 1.5) AS ti, f * 1.1 AS ts FROM ice.ns.t")
        .await
        .expect("frame");
    let conformed =
        conform_table_frame(session.context(), &sink, frame, StageSite::MicroBatchAppend)
            .await
            .expect("the micro-batch frame conforms");
    let write_schema = Arc::new(
        iceberg::arrow::schema_to_arrow_schema(sink.metadata().current_schema()).expect("schema"),
    );
    let stored = conformed
        .collect()
        .await
        .expect("rows")
        .iter()
        .map(|batch| positional_map_overwrite_batch(batch, &write_schema, &[]).expect("stored"))
        .collect::<Vec<_>>();
    let mut found = Vec::new();
    for batch in &stored {
        for name in ["tf", "ti", "ts"] {
            let column = batch.column_by_name(name).expect("column");
            for row in 0..column.len() {
                found.push((
                    column.data_type().clone(),
                    array_value_to_string(column, row).expect("value"),
                ));
            }
        }
    }
    for cell in [
        float("1.65"),
        (DataType::Int32, "3".to_string()),
        (DataType::Utf8, "1.6500000000000001".to_string()),
    ] {
        assert!(found.contains(&cell), "{found:?}");
    }
}

async fn refused(session: &ReparkSession, sql: &str) -> String {
    match session.sql(sql).await {
        Ok(frame) => match frame.collect().await {
            Ok(_) => panic!("{sql} was stored"),
            Err(error) => error.to_string(),
        },
        Err(error) => error.to_string(),
    }
}

fn unified_stores(template: &str) -> Vec<String> {
    let fill = |n: &str, d: &str, ts: &str| {
        template
            .replace("{n}", n)
            .replace("{d}", d)
            .replace("{ts}", ts)
    };
    let value = fill("n", "d", "ts");
    let source = fill("s.sn", "s.sd", "s.sts");
    let merge = |key: &str| {
        format!(
            "MERGE INTO ice.ns.t t USING \
             (SELECT n AS sn, {key} AS k, d AS sd, ts AS sts FROM ice.ns.t) s ON t.n = s.k"
        )
    };
    vec![
        format!("UPDATE ice.ns.t SET tf = {value}"),
        format!("UPDATE ice.ns.t SET tf = {value} WHERE n > 0"),
        format!("INSERT INTO ice.ns.t (n, tf) SELECT n + 10, {value} FROM ice.ns.t WHERE n = 1"),
        format!("{} WHEN MATCHED THEN UPDATE SET tf = {source}", merge("n")),
        format!(
            "{} WHEN NOT MATCHED AND s.sn = 1 THEN INSERT (n, tf) VALUES (s.k, {source})",
            merge("n + 10")
        ),
    ]
}

#[tokio::test]
async fn a_text_and_decimal_unified_as_double_is_stored_into_a_float_column() {
    let (session, _warehouse) = spark_door(true).await;
    for statement in unified_stores("CASE WHEN {n} > 1 THEN {ts} ELSE {d} END") {
        fresh(&session).await;
        collect(&session, &statement).await;
        let found = stored(&session, "tf").await;
        assert!(found.contains(&float("1.5")), "{statement}: {found:?}");
    }
}

#[tokio::test]
async fn a_text_unified_from_a_decimal_is_refused_by_a_numeric_column() {
    let (session, _warehouse) = spark_door(false).await;
    for statement in unified_stores("coalesce({d}, {ts})") {
        fresh(&session).await;
        let error = refused(&session, &statement).await;
        assert!(
            error.contains("INCOMPATIBLE_DATA_FOR_TABLE"),
            "{statement}: {error}"
        );
        assert_eq!(
            stored(&session, "tf").await,
            [float(""), float("")],
            "{statement}"
        );
    }
    fresh(&session).await;
    collect(&session, "UPDATE ice.ns.t SET ts = coalesce(d, ts)").await;
    assert_eq!(
        stored(&session, "ts").await,
        [
            (DataType::Utf8, "1.50".to_string()),
            (DataType::Utf8, String::new()),
        ]
    );
}

#[tokio::test]
async fn a_try_result_retyped_to_a_decimal_is_written_as_decimal_text() {
    for ansi in [true, false] {
        let (session, _warehouse) = spark_door(ansi).await;
        fresh(&session).await;
        let read = cells(
            &collect(
                &session,
                "SELECT CAST(try_divide(i, d) AS STRING) AS text, try_divide(i, d) AS value \
                 FROM ice.ns.t WHERE n = 1",
            )
            .await,
        );
        let [(text_type, text), (DataType::Decimal128(_, _), decimal)] = read.as_slice() else {
            panic!("ansi={ansi} {read:?}");
        };
        assert_eq!((text_type, text), (&DataType::Utf8, decimal), "ansi={ansi}");
        for statement in [
            "UPDATE ice.ns.t SET ts = try_divide(i, d)",
            "INSERT INTO ice.ns.t (n, ts) SELECT n + 10, try_divide(i, d) FROM ice.ns.t WHERE n = 1",
        ] {
            fresh(&session).await;
            collect(&session, statement).await;
            let found = stored(&session, "ts").await;
            assert!(
                found.contains(&(DataType::Utf8, decimal.clone())),
                "ansi={ansi} {statement}: {found:?}"
            );
        }
    }
}
