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

use arrow_array::RecordBatch;
use futures::{TryStreamExt, stream};
use repark_iceberg_format::catalog::{NamespaceIdent, TableIdent};
use repark_iceberg_format::spec::{
    FormatVersion, NestedField, PrimitiveType, Schema, SortOrder, TableMetadataBuilder, Type,
    UnboundPartitionSpec,
};
use repark_iceberg_io::FileIO;
use repark_iceberg_read::arrow::page_prune_fixture::*;
use repark_iceberg_read::arrow::{ArrowReaderBuilder, ParquetFooterCache, TableFooterCache};
use repark_iceberg_read::cache_scope::CacheScope;
use repark_iceberg_read::scan::FileScanTaskStream;
use repark_iceberg_scan::scan::{
    CombinedScanTask, ScanFilterMode, assign_partition_work, stream_partition_work,
};
use repark_iceberg_scan::table::Table;

use crate::catalog::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use crate::catalog::{Catalog, CatalogBuilder};

#[tokio::test]
async fn c9_no_cache_keeps_todays_counts() {
    let tmp = tmpdir();
    let (io, _opens, ranges) = recording_io();
    let schema = id_schema();
    let ids: Vec<i32> = (0..ROWS as i32).collect();
    let mut paths = Vec::new();
    for i in 0..4 {
        let p = path(&tmp, &format!("c9-{i}.parquet"));
        write_id_pages(&p, &ids);
        paths.push(p);
    }
    let tasks = id_tasks(&paths, &schema);
    let sizes: Vec<u64> = tasks.iter().map(|t| t.file_size_in_bytes).collect();
    read_tasks(tasks.clone(), io.clone(), None, 4, true)
        .await
        .expect("cold scan");
    for (p, size) in paths.iter().zip(&sizes) {
        assert_eq!(footer_reads(&ranges, p, *size), 1, "cold scan: {p}");
    }
    read_tasks(tasks, io.clone(), None, 4, true)
        .await
        .expect("warm scan");
    for (p, size) in paths.iter().zip(&sizes) {
        assert_eq!(
            footer_reads(&ranges, p, *size),
            2,
            "uncached warm scan: {p}"
        );
    }
    assert!(
        ArrowReaderBuilder::new(io.clone()).footer_cache.is_none(),
        "ArrowReaderBuilder::new attaches no footer cache"
    );
    let bare_table = Table::builder()
        .metadata(minimal_metadata())
        .identifier(TableIdent::from_strs(["db", "t"]).expect("ident"))
        .file_io(io.clone())
        .metadata_location("memory://wh/t/metadata/v1.json")
        .build()
        .expect("bare table");
    assert!(
        bare_table.footer_cache().is_none(),
        "Table::builder attaches no footer cache"
    );
    let bare_scan = bare_table.scan().build().expect("bare scan");
    assert!(
        bare_scan.footer_cache.is_none(),
        "TableScan from a cache-less table attaches no footer cache"
    );
    assert!(
        bare_scan
            .configure_reader(ArrowReaderBuilder::new(io.clone()))
            .footer_cache
            .is_none(),
        "configure_reader attaches no footer cache"
    );
    let catalog = MemoryCatalogBuilder::default()
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                tmp.path().to_str().expect("utf8").to_string(),
            )]),
        )
        .await
        .expect("catalog");
    let namespace = NamespaceIdent::new("ns".into());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let created = catalog
        .create_table(
            &namespace,
            repark_iceberg_format::catalog::TableCreation::builder()
                .name("t".to_string())
                .schema(id_schema().as_ref().clone())
                .build(),
        )
        .await
        .expect("create");
    let loaded = catalog
        .load_table(&TableIdent::new(namespace, "t".to_string()))
        .await
        .expect("load");
    for candidate in [&created, &loaded] {
        assert!(
            candidate.footer_cache().is_none(),
            "a catalog without a shared footer cache attaches none"
        );
    }
}

fn minimal_metadata() -> repark_iceberg_format::spec::TableMetadata {
    let schema = Schema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .expect("schema");
    let spec = UnboundPartitionSpec::builder().with_spec_id(0).build();
    TableMetadataBuilder::new(
        schema,
        spec,
        SortOrder::unsorted_order(),
        "memory://wh/t".to_string(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .expect("builder")
    .build()
    .expect("metadata")
    .metadata
}

fn cached_table(io: FileIO, handle: TableFooterCache) -> Table {
    Table::builder()
        .metadata(minimal_metadata())
        .identifier(TableIdent::from_strs(["db", "t"]).expect("ident"))
        .file_io(io)
        .metadata_location("memory://wh/t/metadata/v1.json")
        .footer_cache(handle)
        .build()
        .expect("table")
}

#[tokio::test]
async fn fc5_table_reader_builder_carries_cache() {
    let tmp = tmpdir();
    let p = path(&tmp, "fc5-table.parquet");
    let ids: Vec<i32> = (0..ROWS as i32).collect();
    write_id_pages(&p, &ids);
    let size = std::fs::metadata(&p).expect("stat").len();
    let (io, _opens, ranges) = recording_io();
    let cache = Arc::new(ParquetFooterCache::new());
    let handle = TableFooterCache::new(cache.clone(), CacheScope::isolated("fc5-table"));
    let table = cached_table(io.clone(), handle);
    assert!(table.footer_cache().is_some());
    let schema = id_schema();
    for _ in 0..2 {
        table
            .reader_builder()
            .build()
            .read(
                Box::pin(stream::iter(vec![Ok(task(&p, schema.clone(), &[1], None))]))
                    as FileScanTaskStream,
            )
            .expect("read")
            .try_collect::<Vec<RecordBatch>>()
            .await
            .expect("collect");
    }
    assert_eq!(footer_reads(&ranges, &p, size), 1);
}

#[tokio::test]
async fn fc5_table_scan_configure_reader_carries_cache() {
    let tmp = tmpdir();
    let p = path(&tmp, "fc5-scan.parquet");
    let ids: Vec<i32> = (0..ROWS as i32).collect();
    write_id_pages(&p, &ids);
    let size = std::fs::metadata(&p).expect("stat").len();
    let (io, _opens, ranges) = recording_io();
    let cache = Arc::new(ParquetFooterCache::new());
    let handle = TableFooterCache::new(cache.clone(), CacheScope::isolated("fc5-scan"));
    let table = cached_table(io.clone(), handle);
    let scan = table.scan().build().expect("scan");
    let schema = id_schema();
    for _ in 0..2 {
        scan.configure_reader(ArrowReaderBuilder::new(io.clone()))
            .build()
            .read(
                Box::pin(stream::iter(vec![Ok(task(&p, schema.clone(), &[1], None))]))
                    as FileScanTaskStream,
            )
            .expect("read")
            .try_collect::<Vec<RecordBatch>>()
            .await
            .expect("collect");
    }
    assert_eq!(footer_reads(&ranges, &p, size), 1);
}

#[tokio::test]
async fn fc5_stream_partition_work_carries_cache() {
    let tmp = tmpdir();
    let p = path(&tmp, "fc5-partition.parquet");
    let ids: Vec<i32> = (0..ROWS as i32).collect();
    write_id_pages(&p, &ids);
    let size = std::fs::metadata(&p).expect("stat").len();
    let (io, _opens, ranges) = recording_io();
    let cache = Arc::new(ParquetFooterCache::new());
    let handle = TableFooterCache::new(cache.clone(), CacheScope::isolated("fc5-partition"));
    let table = cached_table(io.clone(), handle);
    let scan = table.scan().build().expect("scan");
    let schema = id_schema();
    let works = assign_partition_work(
        0,
        ScanFilterMode::Residual,
        vec![CombinedScanTask::new(vec![task(
            &p,
            schema.clone(),
            &[1],
            None,
        )])],
        1,
    );
    let work = works.first().expect("one work unit").clone();
    for _ in 0..2 {
        scan.stream_partition_work(&work)
            .expect("stream")
            .try_collect::<Vec<RecordBatch>>()
            .await
            .expect("collect");
    }
    assert_eq!(footer_reads(&ranges, &p, size), 1);
    let works2 = assign_partition_work(
        0,
        ScanFilterMode::Residual,
        vec![CombinedScanTask::new(vec![task(&p, schema, &[1], None)])],
        1,
    );
    let work2 = works2.first().expect("one work unit").clone();
    for _ in 0..2 {
        stream_partition_work(io.clone(), &work2, 4, None, true, true, None)
            .expect("stream")
            .try_collect::<Vec<RecordBatch>>()
            .await
            .expect("collect");
    }
    assert_eq!(footer_reads(&ranges, &p, size), 3, "no handle: two reads");
}

#[tokio::test]
async fn fc5_memory_catalog_attaches_footer_cache() {
    let tmp = tmpdir();
    let cache = Arc::new(ParquetFooterCache::new());
    let catalog = MemoryCatalogBuilder::default()
        .with_shared_footer_cache(cache.clone())
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                tmp.path().to_str().expect("utf8").to_string(),
            )]),
        )
        .await
        .expect("catalog");
    let namespace = NamespaceIdent::new("ns".into());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let table = catalog
        .create_table(
            &namespace,
            repark_iceberg_format::catalog::TableCreation::builder()
                .name("t".to_string())
                .schema(id_schema().as_ref().clone())
                .build(),
        )
        .await
        .expect("create");
    let loaded = catalog
        .load_table(&TableIdent::new(namespace, "t".to_string()))
        .await
        .expect("load");
    for candidate in [&table, &loaded] {
        let bound = candidate
            .footer_cache()
            .expect("catalog tables carry the shared footer cache");
        assert!(Arc::ptr_eq(&bound.shared(), &cache));
    }
}
