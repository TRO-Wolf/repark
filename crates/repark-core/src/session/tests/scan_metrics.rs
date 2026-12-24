use std::collections::HashMap;

use datafusion::arrow::array::{Array, StringArray};
use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::{NamespaceIdent, TableCreation};
use tempfile::TempDir;

use super::super::*;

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
    let warehouse = TempDir::new().unwrap();
    let root = warehouse.path().to_str().unwrap();
    let session = ReparkSession::builder().build().unwrap();
    session.register_memory_catalog("ice", root).await.unwrap();
    let handle = session.catalogs_snapshot().get("ice").cloned().unwrap();
    let sales = NamespaceIdent::new("sales".to_string());
    handle
        .create_namespace(&sales, HashMap::new())
        .await
        .unwrap();
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    let creation = TableCreation::builder()
        .name("m".to_string())
        .location(format!("{root}/sales/m"))
        .schema(schema)
        .format_version(FormatVersion::V2)
        .properties(HashMap::from([(
            "write.delete.mode".to_string(),
            "merge-on-read".to_string(),
        )]))
        .build();
    handle.create_table(&sales, creation).await.unwrap();
    session.refresh_catalog_provider("ice").await.unwrap();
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
