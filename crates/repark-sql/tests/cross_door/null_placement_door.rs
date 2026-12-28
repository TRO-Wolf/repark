use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::Int32Type;
use repark_core::{ReparkSession, SqlDialect};
use repark_spark::{SparkDialect, SparkExtension};
use repark_sql::AnsiDialect;
use tempfile::TempDir;

const SPARK_ROWS: &str = "SELECT CAST(k AS INT) AS k FROM VALUES (3), (NULL), (1) AS v(k)";

async fn run(
    session: &ReparkSession,
    dialect: &Arc<dyn SqlDialect>,
    sql: &str,
) -> Vec<datafusion::arrow::array::RecordBatch> {
    session
        .sql_with(dialect, sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("collect `{sql}`: {error}"))
}

async fn first_column(
    session: &ReparkSession,
    dialect: &Arc<dyn SqlDialect>,
    sql: &str,
) -> Vec<Option<i32>> {
    run(session, dialect, sql)
        .await
        .iter()
        .flat_map(|batch| {
            let column = batch.column(0).as_primitive::<Int32Type>().clone();
            (0..column.len()).map(move |row| column.is_valid(row).then(|| column.value(row)))
        })
        .collect()
}

#[tokio::test]
async fn a_spark_door_session_built_as_a_user_builds_it_places_and_stores_null_as_spark() {
    let warehouse = TempDir::new().expect("warehouse");
    let spark: Arc<dyn SqlDialect> = Arc::new(SparkDialect);
    let session = ReparkSession::builder()
        .with_extension(Arc::new(SparkExtension))
        .with_sql_dialect(Arc::clone(&spark))
        .build()
        .expect("spark session");
    session
        .register_memory_catalog("ice", warehouse.path().to_str().expect("utf8"))
        .await
        .expect("catalog");
    let insert = format!("INSERT INTO ice.ns.kept {SPARK_ROWS} ORDER BY k LIMIT 2");
    for sql in [
        "CREATE SCHEMA ice.ns",
        "CREATE TABLE ice.ns.kept (k INT) USING iceberg",
        insert.as_str(),
    ] {
        run(&session, &spark, sql).await;
    }
    let refused = session
        .sql_with(
            &spark,
            "SET datafusion.sql_parser.default_null_ordering.x = 'nulls_max'",
        )
        .await
        .expect_err("a sub-key reaches the door's placement")
        .to_string();
    assert!(refused.contains("[UNSUPPORTED_FEATURE]"), "{refused}");
    assert_eq!(
        first_column(&session, &spark, &format!("{SPARK_ROWS} ORDER BY k")).await,
        vec![None, Some(1), Some(3)]
    );
    assert_eq!(
        first_column(&session, &spark, &format!("{SPARK_ROWS} ORDER BY k DESC")).await,
        vec![Some(3), Some(1), None]
    );
    assert_eq!(
        first_column(
            &session,
            &spark,
            "SELECT k FROM ice.ns.kept ORDER BY k NULLS FIRST"
        )
        .await,
        vec![None, Some(1)]
    );
    let ansi: Arc<dyn SqlDialect> = Arc::new(AnsiDialect);
    let native = ReparkSession::builder().build().expect("native session");
    assert_eq!(
        first_column(
            &native,
            &ansi,
            "SELECT CAST(k AS INT) AS k FROM (VALUES (3), (NULL), (1)) AS v(k) ORDER BY k"
        )
        .await,
        vec![Some(1), Some(3), None]
    );
}
