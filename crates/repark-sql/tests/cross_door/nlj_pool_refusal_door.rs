use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use repark_core::{ReparkSession, SqlDialect};
use repark_spark::{SparkDialect, SparkExtension};
use repark_sql::AnsiDialect;

const PARTITIONS: i32 = 16;
const ROWS: i32 = 250;
const JOIN: &str = "SELECT count(*) AS c, count(ai) AS na FROM (SELECT a.id AS ai, b.id AS bi \
                    FROM t a RIGHT JOIN t b ON a.id < b.id AND b.id <= a.id + CAST(2 AS INT)) q";

fn spread() -> MemTable {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let partitions = (0..PARTITIONS)
        .map(|part| {
            let ids = Int32Array::from_iter_values(part * ROWS + 1..=part * ROWS + ROWS);
            vec![
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids)])
                    .unwrap_or_else(|error| panic!("batch: {error}")),
            ]
        })
        .collect::<Vec<_>>();
    MemTable::try_new(schema, partitions).unwrap_or_else(|error| panic!("table: {error}"))
}

async fn refusal(session: &ReparkSession, dialect: &Arc<dyn SqlDialect>) -> String {
    session
        .context()
        .register_table("t", Arc::new(spread()))
        .unwrap_or_else(|error| panic!("register: {error}"));
    session
        .sql_with(dialect, "SET datafusion.runtime.memory_limit = '8K'")
        .await
        .unwrap_or_else(|error| panic!("set: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("set: {error}"));
    match session.sql_with(dialect, JOIN).await {
        Ok(frame) => frame.collect().await.map_or_else(
            |error| error.to_string(),
            |batches| format!("answered {batches:?}"),
        ),
        Err(error) => error.to_string(),
    }
}

#[tokio::test]
async fn a_right_nested_loop_join_over_a_tight_pool_refuses_with_one_text_on_both_doors() {
    let spark: Arc<dyn SqlDialect> = Arc::new(SparkDialect);
    let spark_session = ReparkSession::builder()
        .with_extension(Arc::new(SparkExtension))
        .with_sql_dialect(Arc::clone(&spark))
        .config(
            "datafusion.execution.target_partitions",
            PARTITIONS.to_string(),
        )
        .build()
        .unwrap_or_else(|error| panic!("spark session: {error}"));
    let ansi: Arc<dyn SqlDialect> = Arc::new(AnsiDialect);
    let native = ReparkSession::builder()
        .config(
            "datafusion.execution.target_partitions",
            PARTITIONS.to_string(),
        )
        .build()
        .unwrap_or_else(|error| panic!("native session: {error}"));
    let through_spark = refusal(&spark_session, &spark).await;
    let through_native = refusal(&native, &ansi).await;
    let lowered = through_native.to_lowercase();
    assert!(lowered.contains("resources exhausted"), "{through_native}");
    assert!(lowered.contains("fair("), "{through_native}");
    assert!(lowered.contains("nestedloopjoinload"), "{through_native}");
    assert!(!lowered.contains("panic"), "{through_native}");
    assert!(
        through_native.contains("the bounded memory pool refused this plan"),
        "{through_native}"
    );
    assert_eq!(through_native, through_spark);
}
