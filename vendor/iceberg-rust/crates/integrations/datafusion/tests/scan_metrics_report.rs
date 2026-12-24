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

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array, RecordBatch, StringArray};
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::equality_delete_writer::{
    EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_datafusion::{IcebergCatalogProvider, IcebergTableScan};
use parquet::file::properties::WriterProperties;
use tempfile::TempDir;

const QUERY: &str = "SELECT id FROM catalog.ns.t WHERE id >= 5";

async fn bed(format_version: FormatVersion) -> (Arc<MemoryCatalog>, TableIdent, TempDir) {
    let warehouse = TempDir::new().expect("warehouse");
    let root = warehouse.path().to_str().expect("utf-8 path").to_string();
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "memory",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), root.clone())]),
        )
        .await
        .expect("memory catalog");
    let namespace = NamespaceIdent::new("ns".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(2, "grp", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema");
    catalog
        .create_table(
            &namespace,
            TableCreation::builder()
                .name("t".to_string())
                .location(format!("{root}/t"))
                .schema(schema)
                .properties(HashMap::from([(
                    "write.delete.mode".to_string(),
                    "merge-on-read".to_string(),
                )]))
                .format_version(format_version)
                .build(),
        )
        .await
        .expect("table");
    let ident = TableIdent::new(namespace, "t".to_string());
    (Arc::new(catalog), ident, warehouse)
}

async fn context(catalog: &Arc<MemoryCatalog>) -> SessionContext {
    let provider = IcebergCatalogProvider::try_new(catalog.clone())
        .await
        .expect("catalog provider");
    let context = SessionContext::new();
    context.register_catalog("catalog", Arc::new(provider));
    context
}

async fn run(context: &SessionContext, sql: &str) {
    context
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan `{sql}`: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run `{sql}`: {error}"));
}

async fn four_files_and_a_delete(catalog: &Arc<MemoryCatalog>) {
    let context = context(catalog).await;
    for file in 0..4 {
        let base = file * 3;
        run(
            &context,
            &format!(
                "INSERT INTO catalog.ns.t VALUES ({}, 'a'), ({}, 'b'), ({}, 'c')",
                base + 1,
                base + 2,
                base + 3
            ),
        )
        .await;
    }
    run(&context, "DELETE FROM catalog.ns.t WHERE id = 8").await;
}

async fn delete_by_equality(catalog: &Arc<MemoryCatalog>, ident: &TableIdent, id: i32) {
    let table = catalog.load_table(ident).await.expect("load table");
    let schema = table.metadata().current_schema().clone();
    let config = EqualityDeleteWriterConfig::new(vec![1], schema.clone()).expect("config");
    let projected = Arc::new(
        iceberg::arrow::arrow_schema_to_schema(config.projected_arrow_schema_ref())
            .expect("projected schema"),
    );
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(WriterProperties::builder().build(), projected),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).expect("locations"),
        DefaultFileNameGenerator::new(
            "eq".to_string(),
            Some(uuid::Uuid::now_v7().to_string()),
            DataFileFormat::Parquet,
        ),
    );
    let mut writer = EqualityDeleteFileWriterBuilder::new(rolling, config)
        .unpartitioned()
        .build(None)
        .await
        .expect("equality writer");
    let arrow = Arc::new(schema_to_arrow_schema(&schema).expect("arrow schema"));
    let rows = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int32Array::from(vec![id])) as Arc<dyn Array>,
            Arc::new(StringArray::from(vec!["x"])) as Arc<dyn Array>,
        ],
    )
    .expect("delete rows");
    writer.write(rows).await.expect("write equality delete");
    let files = writer.close().await.expect("close equality writer");
    let tx = Transaction::new(&table);
    tx.row_delta()
        .add_deletes(files)
        .apply(tx)
        .expect("row delta")
        .commit(catalog.as_ref())
        .await
        .expect("commit equality delete");
}

fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<&IcebergTableScan> {
    if let Some(scan) = plan.as_ref().downcast_ref::<IcebergTableScan>() {
        return Some(scan);
    }
    plan.children().into_iter().find_map(find_scan)
}

fn has_filter(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.name() == "FilterExec" || plan.children().into_iter().any(has_filter)
}

async fn scan_metrics(context: &SessionContext) -> (Vec<i32>, HashMap<String, usize>) {
    let plan = context
        .sql(QUERY)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    assert!(
        !has_filter(&plan),
        "the reader applies `id >= 5` exactly, so no filter stays above it:\n{}",
        displayable(plan.as_ref()).indent(true)
    );
    let batches = collect(plan.clone(), context.task_ctx())
        .await
        .expect("run");
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("int ids");
            column.values().to_vec()
        })
        .collect();
    ids.sort_unstable();
    let metrics = find_scan(&plan)
        .and_then(ExecutionPlan::metrics)
        .expect("scan metrics");
    let mut values = HashMap::new();
    for metric in metrics.iter() {
        *values.entry(metric.value().name().to_string()).or_insert(0) += metric.value().as_usize();
    }
    (ids, values)
}

fn value(values: &HashMap<String, usize>, name: &str) -> usize {
    values.get(name).copied().unwrap_or(0)
}

fn assert_accounts(values: &HashMap<String, usize>) {
    for name in [
        "time_opening",
        "time_decoding",
        "time_filtering",
        "time_waiting",
        "manifests_considered",
        "pages_considered",
        "batches_emitted",
    ] {
        assert!(values.contains_key(name), "no metric {name} in {values:?}");
    }
    assert_eq!(value(values, "files_considered"), 4, "{values:?}");
    assert_eq!(value(values, "files_skipped_statistics"), 1, "{values:?}");
    assert_eq!(value(values, "files_opened"), 3, "{values:?}");
    assert_eq!(value(values, "row_groups_considered"), 3, "{values:?}");
    assert_eq!(value(values, "rows_considered"), 9, "{values:?}");
    assert_eq!(value(values, "rows_decoded"), 8, "{values:?}");
    assert_eq!(value(values, "rows_emitted"), 6, "{values:?}");
    assert_eq!(
        value(values, "rows_removed_row_filter") + value(values, "rows_removed_residual"),
        1,
        "{values:?}"
    );
    assert_eq!(
        value(values, "rows_removed_equality_deletes"),
        1,
        "{values:?}"
    );
    assert_eq!(
        value(values, "rows_considered"),
        value(values, "rows_skipped_statistics")
            + value(values, "rows_skipped_page_index")
            + value(values, "rows_removed_position_deletes")
            + value(values, "rows_removed_deletion_vectors")
            + value(values, "rows_decoded"),
        "{values:?}"
    );
    assert_eq!(
        value(values, "rows_decoded"),
        value(values, "rows_removed_row_filter")
            + value(values, "rows_removed_residual")
            + value(values, "rows_removed_equality_deletes")
            + value(values, "rows_emitted"),
        "{values:?}"
    );
    assert!(value(values, "bytes_read") > 0, "{values:?}");
    assert!(value(values, "requests") > 0, "{values:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_scan_counts_position_and_equality_deletes_and_the_filter() {
    let (catalog, ident, _warehouse) = bed(FormatVersion::V2).await;
    four_files_and_a_delete(&catalog).await;
    delete_by_equality(&catalog, &ident, 11).await;
    let (ids, values) = scan_metrics(&context(&catalog).await).await;
    assert_eq!(ids, vec![5, 6, 7, 9, 10, 12]);
    assert_accounts(&values);
    assert_eq!(
        value(&values, "rows_removed_position_deletes"),
        1,
        "{values:?}"
    );
    assert_eq!(
        value(&values, "rows_removed_deletion_vectors"),
        0,
        "{values:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_scan_counts_deletion_vectors_apart_from_position_deletes() {
    let (catalog, ident, _warehouse) = bed(FormatVersion::V3).await;
    four_files_and_a_delete(&catalog).await;
    delete_by_equality(&catalog, &ident, 11).await;
    let (ids, values) = scan_metrics(&context(&catalog).await).await;
    assert_eq!(ids, vec![5, 6, 7, 9, 10, 12]);
    assert_accounts(&values);
    assert_eq!(
        value(&values, "rows_removed_deletion_vectors"),
        1,
        "{values:?}"
    );
    assert_eq!(
        value(&values, "rows_removed_position_deletes"),
        0,
        "{values:?}"
    );
}
