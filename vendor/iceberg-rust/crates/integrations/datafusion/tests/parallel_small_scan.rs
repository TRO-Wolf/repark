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

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::common::stats::Precision;
use datafusion::datasource::MemTable;
use datafusion::execution::config::SessionConfig;
use datafusion::execution::context::SessionContext;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{ExecutionPlan, collect};
use futures::TryStreamExt;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use iceberg_datafusion::{IcebergCatalogProvider, IcebergTableScan};
use tempfile::TempDir;

fn temp_path() -> String {
    TempDir::new()
        .expect("temp dir")
        .path()
        .to_str()
        .expect("utf-8")
        .to_string()
}

async fn ctx_with_files(
    ns: &str,
    files: usize,
    target_partitions: usize,
) -> (SessionContext, String) {
    ctx_with_table(ns, files, target_partitions, HashMap::new()).await
}

async fn ctx_with_table(
    ns: &str,
    files: usize,
    target_partitions: usize,
    properties: HashMap<String, String>,
) -> (SessionContext, String) {
    let warehouse = temp_path();
    let iceberg_catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "memory",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse)]),
        )
        .await
        .expect("memory catalog");
    let namespace = NamespaceIdent::new(ns.to_string());
    iceberg_catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "foo1", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(2, "foo2", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema");
    iceberg_catalog
        .create_table(
            &namespace,
            TableCreation::builder()
                .location(temp_path())
                .name("t".to_string())
                .schema(schema)
                .properties(properties)
                .build(),
        )
        .await
        .expect("create table");
    let provider = Arc::new(
        IcebergCatalogProvider::try_new(Arc::new(iceberg_catalog))
            .await
            .expect("provider"),
    );
    let config = SessionConfig::new().with_target_partitions(target_partitions);
    let ctx = SessionContext::new_with_config(config);
    ctx.register_catalog("catalog", provider);
    let table = format!("catalog.{ns}.t");
    for file in 0..files {
        let base = (file * 3) as i32;
        ctx.sql(&format!(
            "INSERT INTO {table} VALUES ({}, 'a'), ({}, 'b'), ({}, 'c')",
            base + 1,
            base + 2,
            base + 3
        ))
        .await
        .expect("insert")
        .collect()
        .await
        .expect("collect");
    }
    (ctx, table)
}

async fn scan_partition_count(
    ctx: &SessionContext,
    table: &str,
    projection: Option<Vec<usize>>,
) -> usize {
    let provider = ctx.table_provider(table).await.expect("table provider");
    let state = ctx.state();
    let plan = provider
        .scan(&state, projection.as_ref(), &[], None)
        .await
        .expect("scan");
    plan.properties().output_partitioning().partition_count()
}

async fn scan_with_limit(
    ctx: &SessionContext,
    table: &str,
    projection: Option<Vec<usize>>,
    limit: Option<usize>,
) -> Arc<dyn ExecutionPlan> {
    let provider = ctx.table_provider(table).await.expect("table provider");
    let state = ctx.state();
    let plan = provider
        .scan(&state, projection.as_ref(), &[], limit)
        .await
        .expect("scan");
    assert_eq!(
        plan.fetch(),
        None,
        "the provider leaves the cap to with_fetch"
    );
    match limit {
        None => plan,
        Some(_) => plan.with_fetch(limit).expect("a read scan takes a cap"),
    }
}

async fn sorted_ids(ctx: &SessionContext, table: &str) -> Vec<i32> {
    let batches = ctx
        .sql(&format!("SELECT foo1 FROM {table} ORDER BY foo1"))
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("id column")
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn small_table_scans_in_parallel() {
    let (ctx, table) = ctx_with_files("par_eight", 8, 8).await;
    assert_eq!(
        scan_partition_count(&ctx, &table, Some(vec![0, 1])).await,
        8
    );
    let expected: Vec<i32> = (1..=24).collect();
    assert_eq!(sorted_ids(&ctx, &table).await, expected);
}

#[tokio::test]
async fn small_table_scan_is_single_partition_at_target_one() {
    let (ctx, table) = ctx_with_files("par_one", 8, 1).await;
    assert_eq!(
        scan_partition_count(&ctx, &table, Some(vec![0, 1])).await,
        1
    );
    let expected: Vec<i32> = (1..=24).collect();
    assert_eq!(sorted_ids(&ctx, &table).await, expected);
}

#[tokio::test]
async fn a_limit_at_n_gt_1_caps_each_partition_and_leaves_the_row_count_unknown() {
    let (ctx, table) = ctx_with_files("par_limit", 8, 8).await;
    let plan = scan_with_limit(&ctx, &table, Some(vec![0, 1]), Some(2)).await;
    assert_eq!(plan.properties().output_partitioning().partition_count(), 8);
    let scan = (&*plan as &dyn Any)
        .downcast_ref::<IcebergTableScan>()
        .expect("IcebergTableScan");
    assert_eq!(scan.limit(), Some(2));
    let stats = plan.partition_statistics(None).expect("statistics");
    assert!(matches!(stats.num_rows, Precision::Absent));
    let task_ctx = Arc::new(TaskContext::default());
    let mut total = 0;
    for partition in 0..8 {
        let batches: Vec<_> = plan
            .execute(partition, task_ctx.clone())
            .expect("execute")
            .try_collect()
            .await
            .expect("collect");
        let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, 2);
        total += rows;
    }
    assert_eq!(total, 16);
    let limited = ctx
        .sql(&format!("SELECT foo1 FROM {table} LIMIT 5"))
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let mut some: Vec<i32> = limited
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("id column")
                .values()
                .to_vec()
        })
        .collect();
    some.sort_unstable();
    some.dedup();
    assert_eq!(some.len(), 5);
    assert!(some.iter().all(|id| (1..=24).contains(id)));
    let batches = ctx
        .sql(&format!("SELECT foo1 FROM {table} ORDER BY foo1 LIMIT 2"))
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let ids: Vec<i32> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("id column")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, vec![1, 2]);
}

#[tokio::test]
async fn empty_projection_scan_stays_single_partition() {
    let (ctx, table) = ctx_with_files("par_empty", 8, 8).await;
    assert_eq!(scan_partition_count(&ctx, &table, Some(vec![])).await, 1);
    let batches = ctx
        .sql(&format!("SELECT count(*) FROM {table}"))
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
}

fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<&IcebergTableScan> {
    if let Some(scan) = (plan.as_ref() as &dyn Any).downcast_ref::<IcebergTableScan>() {
        return Some(scan);
    }
    plan.children().into_iter().find_map(find_scan)
}

async fn count_of(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> i64 {
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
    let counts: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count column")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(counts.len(), 1, "one count row");
    counts[0]
}

#[tokio::test]
async fn a_count_over_a_limit_is_answered_from_statistics_on_one_and_on_eight_partitions() {
    let properties = HashMap::from([
        ("read.split.target-size".to_string(), "1".to_string()),
        ("read.split.open-file-cost".to_string(), "1".to_string()),
    ]);
    for partitions in [1, 8] {
        let (ctx, table) = ctx_with_table(
            &format!("par_count_{partitions}"),
            8,
            partitions,
            properties.clone(),
        )
        .await;
        assert_eq!(
            scan_partition_count(&ctx, &table, Some(vec![])).await,
            partitions
        );
        for (sql, expected) in [
            (
                format!("SELECT count(*) FROM (SELECT * FROM {table} LIMIT 5) AS limited"),
                5,
            ),
            (
                format!("SELECT count(*) FROM (SELECT * FROM {table} LIMIT 100) AS limited"),
                24,
            ),
            (
                format!(
                    "SELECT count(*) FROM (SELECT * FROM {table} LIMIT 5 OFFSET 21) AS limited"
                ),
                3,
            ),
            (
                format!("SELECT count(*) FROM (SELECT foo1 FROM {table} LIMIT 7) AS limited"),
                7,
            ),
        ] {
            let plan = ctx
                .sql(&sql)
                .await
                .expect("sql")
                .create_physical_plan()
                .await
                .expect("physical plan");
            assert!(
                find_scan(&plan).is_none(),
                "{sql} on {partitions} partitions must be answered without a scan"
            );
            assert_eq!(
                count_of(&ctx, plan).await,
                expected,
                "{sql} on {partitions}"
            );
        }
        let sql = format!("SELECT foo1 FROM {table} LIMIT 2");
        let plan = ctx
            .sql(&sql)
            .await
            .expect("sql")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let scan = find_scan(&plan).expect("an Iceberg scan in the plan");
        assert_eq!(scan.limit(), Some(2), "{sql} on {partitions}");
        let rows: usize = collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("collect")
            .iter()
            .map(|batch| batch.num_rows())
            .sum();
        assert_eq!(rows, 2, "{sql} on {partitions}");
    }
}

#[tokio::test]
async fn a_small_limit_on_eight_partitions_reads_no_partition_past_its_first_file() {
    let (ctx, table) = ctx_with_files("par_lead", 16, 8).await;
    for sql in [
        format!("SELECT foo1 FROM {table} LIMIT 2"),
        format!("SELECT foo1 FROM {table} WHERE foo1 > 0 LIMIT 2"),
        format!("SELECT foo1 FROM {table} LIMIT 2 OFFSET 1"),
    ] {
        let batches = ctx
            .sql(&sql)
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        let mut ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("id column")
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids.len(), 2, "{sql}");
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 2, "{sql}: {ids:?}");
        assert!(ids.iter().all(|id| (1..=48).contains(id)), "{sql}: {ids:?}");
    }
    for cap in [2, 3] {
        let plan = scan_with_limit(&ctx, &table, Some(vec![0]), Some(cap)).await;
        let partitions = plan.properties().output_partitioning().partition_count();
        assert_eq!(partitions, 8);
        let run = ctx.task_ctx();
        let streams: Vec<SendableRecordBatchStream> = (0..partitions)
            .map(|partition| plan.execute(partition, Arc::clone(&run)).expect("execute"))
            .collect();
        let mut rows = 0;
        for stream in streams {
            let ids = ids_of(stream).await;
            assert!(ids.len() <= cap, "cap {cap}: a partition returned {ids:?}");
            rows += ids.len();
        }
        assert!(
            rows >= cap,
            "cap {cap}: the partitions returned {rows} rows"
        );
        let opened: usize = plan
            .metrics()
            .expect("scan metrics")
            .iter()
            .filter(|metric| metric.value().name() == "files_opened")
            .map(|metric| metric.value().as_usize())
            .sum();
        assert!(
            (1..=partitions).contains(&opened),
            "cap {cap}: {opened} of 16 files opened, where each partition's first file fills its cap"
        );
    }
}

async fn run(ctx: &SessionContext, sql: &str) {
    ctx.sql(sql)
        .await
        .unwrap_or_else(|error| panic!("plan {sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("run {sql}: {error}"));
}

async fn ids_of(stream: SendableRecordBatchStream) -> Vec<i32> {
    let batches: Vec<RecordBatch> = stream.try_collect().await.expect("collect");
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("id column")
                .values()
                .to_vec()
        })
        .collect()
}

#[tokio::test]
async fn a_lead_that_passes_many_deleted_rows_lets_the_other_partition_read() {
    let properties =
        HashMap::from([("write.delete.mode".to_string(), "merge-on-read".to_string())]);
    let (writer, table) = ctx_with_table("par_deleted", 0, 1, properties).await;
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("foo1", DataType::Int32, false),
        Field::new("foo2", DataType::Utf8, false),
    ]));
    for file in 0..2 {
        let ids: Vec<i32> = (file * 100_000..(file + 1) * 100_000).collect();
        let names = StringArray::from(vec!["x"; ids.len()]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(ids)), Arc::new(names)],
        )
        .expect("batch");
        let source = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]]).expect("source");
        writer
            .register_table(format!("source{file}"), Arc::new(source))
            .expect("register source");
        run(
            &writer,
            &format!("INSERT INTO {table} SELECT foo1, foo2 FROM source{file}"),
        )
        .await;
    }
    run(
        &writer,
        &format!("DELETE FROM {table} WHERE foo1 % 100000 < 70000"),
    )
    .await;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    ctx.register_catalog("catalog", writer.catalog("catalog").expect("catalog"));
    let plan = scan_with_limit(&ctx, &table, Some(vec![0]), Some(20)).await;
    assert_eq!(plan.properties().output_partitioning().partition_count(), 2);
    let task = ctx.task_ctx();
    let lead = plan.execute(0, Arc::clone(&task)).expect("execute");
    let follower = plan.execute(1, task).expect("execute");
    let lead_ids = ids_of(lead).await;
    let follower_ids = ids_of(follower).await;
    assert_eq!(lead_ids.len(), 20);
    assert_eq!(
        follower_ids.len(),
        20,
        "a lead that has passed 70,000 deleted rows must let the other partition read"
    );
    assert!(
        lead_ids
            .iter()
            .chain(&follower_ids)
            .all(|id| id % 100_000 >= 70_000),
        "{lead_ids:?} {follower_ids:?}"
    );
}

#[tokio::test]
async fn a_plan_run_twice_at_once_gives_each_run_every_row_it_asks_for() {
    let (ctx, table) = ctx_with_files("par_twice", 8, 8).await;
    let plan = scan_with_limit(&ctx, &table, Some(vec![0]), Some(2)).await;
    let runs = [ctx.task_ctx(), ctx.task_ctx()];
    let streams: Vec<Vec<SendableRecordBatchStream>> = runs
        .iter()
        .map(|run| {
            (0..8)
                .map(|partition| plan.execute(partition, Arc::clone(run)).expect("execute"))
                .collect()
        })
        .collect();
    for (run, partitions) in streams.into_iter().enumerate() {
        let mut rows = 0;
        for stream in partitions {
            rows += ids_of(stream).await.len();
        }
        assert!(rows >= 2, "run {run} of the scan returned {rows} rows");
    }
    let sql = format!("SELECT foo1 FROM {table} LIMIT 2");
    let physical = ctx
        .sql(&sql)
        .await
        .expect("sql")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let (first, second) = tokio::join!(
        collect(Arc::clone(&physical), ctx.task_ctx()),
        collect(Arc::clone(&physical), ctx.task_ctx())
    );
    for batches in [first, second] {
        let rows: usize = batches
            .expect("collect")
            .iter()
            .map(|batch| batch.num_rows())
            .sum();
        assert_eq!(rows, 2, "{sql}");
    }
}
