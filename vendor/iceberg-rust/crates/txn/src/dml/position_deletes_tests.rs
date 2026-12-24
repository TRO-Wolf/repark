// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use repark_iceberg_catalog::catalog::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use repark_iceberg_catalog::catalog::{Catalog, CatalogBuilder};
use repark_iceberg_format::catalog::{NamespaceIdent, TableCreation};
use repark_iceberg_format::metadata_columns::{
    RESERVED_FIELD_ID_DELETE_FILE_PATH, RESERVED_FIELD_ID_DELETE_FILE_POS,
};
use repark_iceberg_format::spec::{
    FormatVersion, NestedField, PrimitiveType, Schema, Schema as IcebergSchema, Type,
};
use repark_iceberg_io::LocalFsStorageFactory;
use tempfile::TempDir;

use super::*;

fn numbered_pairs(count: usize, path_len: usize) -> Vec<(String, i64)> {
    let mut pairs = Vec::with_capacity(count);
    for index in 0..count {
        let pos = i64::try_from(index).expect("test row count fits i64");
        pairs.push(("p".repeat(path_len), pos));
    }
    pairs
}

fn pair_path_bytes(pairs: &[(String, i64)]) -> usize {
    pairs.iter().map(|(path, _)| path.len()).sum()
}

async fn writer_pin_table() -> (Table, TempDir) {
    let warehouse = TempDir::new().expect("create writer-pin warehouse");
    let warehouse_path = warehouse
        .path()
        .to_str()
        .expect("writer-pin warehouse path is UTF-8")
        .to_string();
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "memory",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse_path)]),
        )
        .await
        .expect("build writer-pin catalog");
    let namespace = NamespaceIdent::new("posdel_writer_pin".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("create writer-pin namespace");
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .expect("build writer-pin schema");
    let table = catalog
        .create_table(
            &namespace,
            TableCreation::builder()
                .name("target".to_string())
                .location(format!(
                    "{}/target",
                    warehouse.path().to_str().expect("warehouse path is UTF-8")
                ))
                .schema(schema)
                .format_version(FormatVersion::V2)
                .build(),
        )
        .await
        .expect("create writer-pin table");
    (table, warehouse)
}

async fn read_position_delete_pairs(table: &Table, files: &[DataFile]) -> Vec<(String, i64)> {
    let mut seen = Vec::new();
    for file in files {
        let bytes = table
            .file_io()
            .new_input(file.file_path())
            .expect("open delete file")
            .read()
            .await
            .expect("read delete file");
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .expect("open delete parquet")
            .build()
            .expect("build delete reader");
        for batch in reader {
            let batch = batch.expect("read delete batch");
            let paths = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("delete file_path is Utf8");
            let positions = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("delete pos is Int64");
            for row in 0..batch.num_rows() {
                seen.push((paths.value(row).to_string(), positions.value(row)));
            }
        }
    }
    seen
}

#[tokio::test]
#[ignore]
async fn writer_loop_chunks_partition_past_i32_max() {
    let (table, _warehouse) = writer_pin_table().await;
    let pairs = numbered_pairs(3000, 819_200);
    assert!(
        pair_path_bytes(&pairs) > 2_147_483_647,
        "the fixture must hold more path bytes than i32::MAX"
    );
    let files = write_position_deletes(&table, &pairs, None)
        .await
        .expect("chunked writer loop covers the partition");
    let rows: u64 = files.iter().map(DataFile::record_count).sum();
    assert_eq!(rows, 3000);
    assert_eq!(read_position_delete_pairs(&table, &files).await, pairs);
}

async fn metrics_none_table() -> (Table, TempDir) {
    let warehouse = TempDir::new().expect("tempdir");
    let catalog = MemoryCatalogBuilder::default()
        .load(
            "metrics_none",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                warehouse.path().to_str().expect("utf8").to_string(),
            )]),
        )
        .await
        .expect("catalog");
    let namespace = NamespaceIdent::new("ns".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(2, "val", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema");
    let creation = TableCreation::builder()
        .name("t".to_string())
        .location(format!("{}/t", warehouse.path().to_str().expect("utf8")))
        .schema(schema)
        .format_version(FormatVersion::V2)
        .properties(HashMap::from([(
            "write.metadata.metrics.default".to_string(),
            "none".to_string(),
        )]))
        .build();
    let table = catalog
        .create_table(&namespace, creation)
        .await
        .expect("table");
    (table, warehouse)
}

#[tokio::test]
async fn test_write_position_deletes_honors_metrics_default_none() {
    let (table, _warehouse) = metrics_none_table().await;
    let deleted_path = format!(
        "{}/data/a-very-long-referenced-data-file-name.parquet",
        table.metadata().location()
    );
    let pairs = vec![(deleted_path.clone(), 0), (deleted_path.clone(), 7)];
    let files = write_position_deletes(&table, &pairs, None)
        .await
        .expect("write position deletes");
    assert_eq!(files.len(), 1);
    let file = &files[0];

    let reserved: HashSet<i32> = HashSet::from([
        RESERVED_FIELD_ID_DELETE_FILE_PATH,
        RESERVED_FIELD_ID_DELETE_FILE_POS,
    ]);
    for keys in [
        file.column_sizes()
            .keys()
            .copied()
            .collect::<HashSet<i32>>(),
        file.lower_bounds()
            .keys()
            .copied()
            .collect::<HashSet<i32>>(),
        file.upper_bounds()
            .keys()
            .copied()
            .collect::<HashSet<i32>>(),
    ] {
        assert_eq!(keys, reserved);
    }
    assert!(file.value_counts().is_empty());
    assert!(file.null_value_counts().is_empty());
    assert!(file.nan_value_counts().is_empty());
    let bound = file
        .lower_bounds()
        .get(&RESERVED_FIELD_ID_DELETE_FILE_PATH)
        .expect("file_path lower bound")
        .to_bytes()
        .unwrap();
    let path_str = String::from_utf8(bound.as_ref().to_vec()).unwrap();
    assert_eq!(path_str, deleted_path, "file_path bound must be FULL");
}
