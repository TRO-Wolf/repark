use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, StringArray};
use repark_core::ReparkSession;
use tempfile::TempDir;

use crate::{SparkDialect, SparkExtension};

const MOR_V2: &str = "'format-version' = '2', 'write.delete.mode' = 'merge-on-read'";

async fn spark_session(wh: &TempDir) -> ReparkSession {
    let warehouse = wh.path().to_str().unwrap().to_string();
    let session = ReparkSession::builder()
        .with_extension(Arc::new(SparkExtension))
        .with_sql_dialect(Arc::new(SparkDialect))
        .build()
        .unwrap();
    session
        .register_memory_catalog("ice", &warehouse)
        .await
        .unwrap();
    session
        .create_namespace(
            "ice",
            "sales",
            HashMap::from([("location".to_string(), format!("{warehouse}/sales"))]),
        )
        .await
        .unwrap();
    session
}

async fn run(session: &ReparkSession, sql: &str) {
    session.sql(sql).await.unwrap().collect().await.unwrap();
}

async fn explain_lines(session: &ReparkSession, sql: &str) -> Vec<String> {
    let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
    let mut lines = Vec::new();
    for batch in &batches {
        for column in batch.columns() {
            let Some(text) = column.as_any().downcast_ref::<StringArray>() else {
                continue;
            };
            for row in 0..text.len() {
                lines.extend(text.value(row).lines().map(str::to_string));
            }
        }
    }
    lines
}

fn metrics_of(line: &str) -> HashMap<String, String> {
    let start = line
        .find("metrics=[")
        .map_or(line.len(), |at| at + "metrics=[".len());
    let end = line[start..].find(']').map_or(line.len(), |at| start + at);
    line[start..end]
        .split(", ")
        .filter_map(|pair| pair.split_once('='))
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

#[tokio::test]
async fn explain_analyze_shows_what_the_iceberg_scan_did() {
    let wh = TempDir::new().unwrap();
    let session = spark_session(&wh).await;
    run(
        &session,
        &format!(
            "CREATE TABLE ice.sales.m (id INT, name STRING) USING iceberg TBLPROPERTIES ({MOR_V2})"
        ),
    )
    .await;
    for file in 0..4 {
        let base = file * 3;
        run(
            &session,
            &format!(
                "INSERT INTO ice.sales.m VALUES ({}, 'a'), ({}, 'b'), ({}, 'c')",
                base + 1,
                base + 2,
                base + 3
            ),
        )
        .await;
    }
    run(&session, "DELETE FROM ice.sales.m WHERE id = 8").await;
    let lines = explain_lines(
        &session,
        "EXPLAIN ANALYZE SELECT id FROM ice.sales.m WHERE id >= 5",
    )
    .await;
    let text = lines.join("\n");
    assert!(!text.contains("FilterExec"), "{text}");
    let scan = lines
        .iter()
        .find(|line| line.contains("IcebergTableScan"))
        .unwrap_or_else(|| panic!("no scan in {text}"));
    let metrics = metrics_of(scan);
    for (name, value) in [
        ("files_considered", "4"),
        ("files_skipped_statistics", "1"),
        ("files_opened", "3"),
        ("rows_considered", "9"),
        ("rows_removed_position_deletes", "1"),
        ("rows_decoded", "8"),
        ("rows_emitted", "7"),
        ("output_rows", "7"),
    ] {
        assert_eq!(
            metrics.get(name).map(String::as_str),
            Some(value),
            "{name} in {scan}"
        );
    }
    for name in [
        "bytes_read",
        "requests",
        "time_opening",
        "time_decoding",
        "time_filtering",
    ] {
        assert!(metrics.contains_key(name), "{name} in {scan}");
    }
}
