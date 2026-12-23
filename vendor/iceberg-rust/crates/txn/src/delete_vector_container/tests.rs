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

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use repark_iceberg_catalog::catalog::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use repark_iceberg_catalog::catalog::{Catalog, CatalogBuilder};
use repark_iceberg_format::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Literal, Struct,
};
use repark_iceberg_io::FileIOBuilder;
use repark_iceberg_scan::table::Table;
use tempfile::TempDir;

use super::counting::{CountingStorageFactory, append, synthetic_data_file};
use super::{
    DV_IO_CONCURRENCY, LegacyPositionDelete, close_touched_dv_containers_at,
    close_touched_dv_containers_with_partitions, load_legacy_positions,
    load_legacy_positions_by_path,
};
use crate::transaction::{ApplyTransactionAction, Transaction};

struct Fixture {
    table: Table,
    paths: Vec<String>,
    manifest_reads: Arc<AtomicU64>,
    data_manifest_reads: Arc<AtomicU64>,
    latent: Arc<AtomicBool>,
    _warehouse: TempDir,
}

async fn n_data_manifests(n: usize) -> Fixture {
    let warehouse = TempDir::new().expect("warehouse");
    let manifest_reads = Arc::new(AtomicU64::new(0));
    let data_manifest_reads = Arc::new(AtomicU64::new(0));
    let data_manifest_paths = Arc::new(Mutex::new(HashSet::new()));
    let latent = Arc::new(AtomicBool::new(false));
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(CountingStorageFactory {
            manifest_reads: manifest_reads.clone(),
            bytes_read: Arc::new(AtomicU64::new(0)),
            data_manifest_paths: data_manifest_paths.clone(),
            data_manifest_reads: data_manifest_reads.clone(),
            latent: latent.clone(),
            ..Default::default()
        }))
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                warehouse.path().to_str().expect("utf8").to_string(),
            )]),
        )
        .await
        .expect("catalog");
    let mut table = crate::transaction::tests::make_v3_minimal_table_in_catalog(&catalog).await;
    let mut paths = Vec::with_capacity(n);
    for index in 0..n {
        let path = format!("{}/data/f{index}.parquet", table.metadata().location());
        table = append(&catalog, &table, synthetic_data_file(&path)).await;
        paths.push(path);
    }
    let snapshot = table
        .metadata()
        .current_snapshot()
        .expect("current snapshot");
    let list = snapshot
        .load_manifest_list(table.file_io(), table.metadata())
        .await
        .expect("manifest list");
    let data_paths: HashSet<String> = list
        .entries()
        .iter()
        .filter(|manifest| {
            manifest.content == repark_iceberg_format::spec::ManifestContentType::Data
        })
        .map(|manifest| manifest.manifest_path.clone())
        .collect();
    *data_manifest_paths.lock().expect("data-manifest path set") = data_paths;
    manifest_reads.store(0, Ordering::Relaxed);
    data_manifest_reads.store(0, Ordering::Relaxed);
    Fixture {
        table,
        paths,
        manifest_reads,
        data_manifest_reads,
        latent,
        _warehouse: warehouse,
    }
}

async fn three_data_manifests() -> Fixture {
    n_data_manifests(3).await
}

#[tokio::test]
async fn a_supplied_partition_map_reads_no_data_manifest() {
    let fixture = three_data_manifests().await;
    let new_positions = HashMap::from([(fixture.paths[0].clone(), vec![0u64])]);
    let known = HashMap::from([(
        fixture.paths[0].clone(),
        (0i32, Struct::from_iter([Some(Literal::long(0))])),
    )]);
    let close = close_touched_dv_containers_with_partitions(
        &fixture.table,
        &new_positions,
        None,
        &known,
        None,
    )
    .await
    .expect("close with a supplied partition map");
    assert_eq!(close.added.len(), 1);
    assert_eq!(
        fixture.data_manifest_reads.load(Ordering::Relaxed),
        0,
        "zero-legacy complete known_partitions must not walk data manifests"
    );
    assert!(
        close.data_sequence_numbers.is_empty(),
        "data_sequence_numbers is empty when the data-manifest walk is skipped"
    );
}

#[tokio::test]
async fn without_the_map_every_data_manifest_is_read_once() {
    let fixture = three_data_manifests().await;
    let new_positions = HashMap::from([
        (fixture.paths[0].clone(), vec![0u64]),
        (fixture.paths[1].clone(), vec![0u64]),
        (fixture.paths[2].clone(), vec![0u64]),
    ]);
    let close = close_touched_dv_containers_at(&fixture.table, &new_positions, None)
        .await
        .expect("close without a partition map");
    assert_eq!(close.added.len(), 3);
    assert_eq!(
        fixture.manifest_reads.load(Ordering::Relaxed),
        3,
        "touching every file without a partition map reads each data manifest once"
    );
}

async fn write_pos_delete(table: &Table, deletes: &[(String, i64)]) -> DataFile {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use repark_iceberg_format::spec::{MetricsConfig, PartitionKey};
    use repark_iceberg_write::writer::base_writer::position_delete_writer::{
        PositionDeleteFileWriterBuilder, PositionDeleteWriterConfig,
        position_delete_writer_properties,
    };
    use repark_iceberg_write::writer::file_writer::ParquetWriterBuilder;
    use repark_iceberg_write::writer::file_writer::location_generator::{
        DefaultFileNameGenerator, DefaultLocationGenerator,
    };
    use repark_iceberg_write::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
    use repark_iceberg_write::writer::{IcebergWriter, IcebergWriterBuilder};
    let config = PositionDeleteWriterConfig::new().expect("pos-delete config");
    let location_gen = DefaultLocationGenerator::new(table.metadata()).expect("location gen");
    let file_name_gen = DefaultFileNameGenerator::new(
        "pos-del".to_string(),
        Some(uuid::Uuid::now_v7().to_string()),
        DataFileFormat::Parquet,
    );
    let parquet_builder =
        ParquetWriterBuilder::new(position_delete_writer_properties(), config.schema().clone())
            .with_metrics_config(MetricsConfig::for_position_delete());
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_builder,
        table.file_io().clone(),
        location_gen,
        file_name_gen,
    );
    let partition_key = PartitionKey::new(
        table.metadata().default_partition_spec().as_ref().clone(),
        table.metadata().current_schema().clone(),
        Struct::from_iter([Some(Literal::long(0))]),
    )
    .expect("partition key");
    let mut writer = PositionDeleteFileWriterBuilder::new(rolling, config.clone())
        .build(Some(partition_key))
        .await
        .expect("build pos-delete writer");
    let paths: Vec<&str> = deletes.iter().map(|(path, _)| path.as_str()).collect();
    let positions: Vec<i64> = deletes.iter().map(|(_, pos)| *pos).collect();
    let batch = RecordBatch::try_new(config.arrow_schema().clone(), vec![
        Arc::new(StringArray::from(paths)) as ArrayRef,
        Arc::new(Int64Array::from(positions)) as ArrayRef,
    ])
    .expect("pos-delete batch");
    writer.write(batch).await.expect("write pos-delete");
    writer
        .close()
        .await
        .expect("close pos-delete")
        .into_iter()
        .next()
        .expect("one pos-delete file")
}

async fn commit_delete(catalog: &impl Catalog, table: &Table, file: DataFile) -> Table {
    let tx = Transaction::new(table);
    let tx = tx
        .row_delta()
        .add_deletes(vec![file])
        .apply(tx)
        .expect("apply row delta");
    tx.commit(catalog).await.expect("commit row delta")
}

async fn upgrade_v3(catalog: &impl Catalog, table: &Table) -> Table {
    let tx = Transaction::new(table);
    let tx = tx
        .upgrade_table_version()
        .set_format_version(repark_iceberg_format::spec::FormatVersion::V3)
        .apply(tx)
        .expect("apply upgrade");
    tx.commit(catalog).await.expect("commit upgrade")
}

async fn delete_manifest_count(table: &Table) -> usize {
    let snapshot = table
        .metadata()
        .current_snapshot()
        .expect("current snapshot");
    let list = snapshot
        .load_manifest_list(table.file_io(), table.metadata())
        .await
        .expect("manifest list");
    list.entries()
        .iter()
        .filter(|manifest| {
            manifest.content == repark_iceberg_format::spec::ManifestContentType::Deletes
        })
        .count()
}

struct DeleteManifestFixture {
    table: Table,
    path: String,
    other: String,
    manifest_reads: Arc<AtomicU64>,
    delete_manifest_reads: Arc<AtomicU64>,
    data_manifest_reads: Arc<AtomicU64>,
    snapshot_list_reads: Arc<AtomicU64>,
    delete_manifests: usize,
    _warehouse: TempDir,
}

async fn n_delete_manifests(n: usize, with_legacy: bool) -> DeleteManifestFixture {
    let warehouse = TempDir::new().expect("warehouse");
    let manifest_reads = Arc::new(AtomicU64::new(0));
    let delete_manifest_reads = Arc::new(AtomicU64::new(0));
    let delete_manifest_paths = Arc::new(Mutex::new(HashSet::new()));
    let data_manifest_paths = Arc::new(Mutex::new(HashSet::new()));
    let data_manifest_reads = Arc::new(AtomicU64::new(0));
    let snapshot_list_reads = Arc::new(AtomicU64::new(0));
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(CountingStorageFactory {
            manifest_reads: manifest_reads.clone(),
            bytes_read: Arc::new(AtomicU64::new(0)),
            delete_manifest_paths: delete_manifest_paths.clone(),
            delete_manifest_reads: delete_manifest_reads.clone(),
            data_manifest_paths: data_manifest_paths.clone(),
            data_manifest_reads: data_manifest_reads.clone(),
            snapshot_list_reads: snapshot_list_reads.clone(),
            ..Default::default()
        }))
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                warehouse.path().to_str().expect("utf8").to_string(),
            )]),
        )
        .await
        .expect("catalog");
    let mut table = crate::transaction::tests::make_v2_minimal_table_in_catalog(&catalog).await;
    let path = format!("{}/data/f0.parquet", table.metadata().location());
    let other = format!("{}/data/f1.parquet", table.metadata().location());
    table = append(&catalog, &table, synthetic_data_file(&path)).await;
    table = append(&catalog, &table, synthetic_data_file(&other)).await;
    for index in 0..n {
        let target = if with_legacy { &path } else { &other };
        let pos_delete = write_pos_delete(&table, &[(
            target.clone(),
            i64::try_from(index).unwrap_or(0),
        )])
        .await;
        table = commit_delete(&catalog, &table, pos_delete).await;
    }
    table = upgrade_v3(&catalog, &table).await;
    let delete_manifests = delete_manifest_count(&table).await;
    let snapshot = table
        .metadata()
        .current_snapshot()
        .expect("current snapshot");
    let list = snapshot
        .load_manifest_list(table.file_io(), table.metadata())
        .await
        .expect("manifest list");
    let delete_paths: HashSet<String> = list
        .entries()
        .iter()
        .filter(|manifest| {
            manifest.content == repark_iceberg_format::spec::ManifestContentType::Deletes
        })
        .map(|manifest| manifest.manifest_path.clone())
        .collect();
    let data_paths: HashSet<String> = list
        .entries()
        .iter()
        .filter(|manifest| {
            manifest.content == repark_iceberg_format::spec::ManifestContentType::Data
        })
        .map(|manifest| manifest.manifest_path.clone())
        .collect();
    *delete_manifest_paths
        .lock()
        .expect("delete-manifest path set") = delete_paths;
    *data_manifest_paths.lock().expect("data-manifest path set") = data_paths;
    manifest_reads.store(0, Ordering::Relaxed);
    delete_manifest_reads.store(0, Ordering::Relaxed);
    data_manifest_reads.store(0, Ordering::Relaxed);
    snapshot_list_reads.store(0, Ordering::Relaxed);
    DeleteManifestFixture {
        table,
        path,
        other,
        manifest_reads,
        delete_manifest_reads,
        data_manifest_reads,
        snapshot_list_reads,
        delete_manifests,
        _warehouse: warehouse,
    }
}

#[tokio::test]
async fn delete_manifests_are_read_once_without_legacy_deletes() {
    let fixture = n_delete_manifests(8, false).await;
    let expected = fixture.delete_manifests;
    assert!(
        expected >= 8,
        "fixture must write one delete manifest per commit"
    );
    let known = HashMap::from([(
        fixture.path.clone(),
        (0i32, Struct::from_iter([Some(Literal::long(0))])),
    )]);
    let new_positions = HashMap::from([(fixture.path.clone(), vec![0u64])]);
    let close = close_touched_dv_containers_with_partitions(
        &fixture.table,
        &new_positions,
        None,
        &known,
        None,
    )
    .await
    .expect("close without applicable legacy deletes");
    assert_eq!(close.added.len(), 1);
    assert!(
        close.legacy_deletes.is_empty(),
        "no legacy delete names the touched file"
    );
    assert_eq!(
        fixture.delete_manifest_reads.load(Ordering::Relaxed),
        u64::try_from(expected).expect("count fits"),
        "each delete manifest is read exactly once"
    );
    assert!(
        close.data_sequence_numbers.is_empty(),
        "zero-legacy complete known_partitions leaves data_sequence_numbers empty"
    );
    assert_eq!(
        fixture.data_manifest_reads.load(Ordering::Relaxed),
        0,
        "zero-legacy complete known_partitions must not walk data manifests"
    );
    assert_eq!(
        fixture.snapshot_list_reads.load(Ordering::Relaxed),
        1,
        "close with None reads the snapshot list once"
    );
}

#[tokio::test]
async fn delete_manifests_are_read_once_with_legacy_deletes() {
    let fixture = n_delete_manifests(8, true).await;
    let expected = fixture.delete_manifests;
    assert!(
        expected >= 8,
        "fixture must write one delete manifest per commit"
    );
    let known = HashMap::from([(
        fixture.path.clone(),
        (0i32, Struct::from_iter([Some(Literal::long(0))])),
    )]);
    let new_positions = HashMap::from([(fixture.path.clone(), vec![99u64])]);
    let close = close_touched_dv_containers_with_partitions(
        &fixture.table,
        &new_positions,
        None,
        &known,
        None,
    )
    .await
    .expect("close with legacy deletes");
    assert_eq!(close.added.len(), 1);
    assert_eq!(
        close.legacy_deletes.len(),
        8,
        "every file-scoped parquet delete names the touched file"
    );
    assert!(
        close.legacy_deletes.iter().all(|item| item.file_scoped),
        "equal file_path bounds make each delete file-scoped"
    );
    assert_eq!(
        fixture.delete_manifest_reads.load(Ordering::Relaxed),
        u64::try_from(expected).expect("count fits"),
        "each delete manifest is read exactly once"
    );
}

#[tokio::test]
async fn a_supplied_partition_map_still_reads_each_data_manifest_once() {
    let fixture = n_delete_manifests(1, true).await;
    let partition = (0i32, Struct::from_iter([Some(Literal::long(0))]));
    let known = HashMap::from([
        (fixture.path.clone(), partition.clone()),
        (fixture.other.clone(), partition),
    ]);
    let new_positions = HashMap::from([
        (fixture.path.clone(), vec![99u64]),
        (fixture.other.clone(), vec![99u64]),
    ]);
    let close = close_touched_dv_containers_with_partitions(
        &fixture.table,
        &new_positions,
        None,
        &known,
        None,
    )
    .await
    .expect("close with legacy deletes and a complete partition map");
    assert_eq!(close.added.len(), 2);
    assert_eq!(
        fixture.data_manifest_reads.load(Ordering::Relaxed),
        2,
        "legacy deletes force one read of each data manifest even with a complete partition map"
    );
    assert!(
        close.data_sequence_numbers.contains_key(&fixture.path)
            && close.data_sequence_numbers.contains_key(&fixture.other),
        "the data-manifest walk fills data_sequence_numbers for every touched path"
    );
}

#[tokio::test]
async fn a_touched_file_in_the_first_data_manifest_stops_the_walk() {
    let fixture = n_data_manifests(192).await;
    let touched = fixture.paths.last().expect("n > 0").clone();
    let new_positions = HashMap::from([(touched, vec![0u64])]);
    let close = close_touched_dv_containers_at(&fixture.table, &new_positions, None)
        .await
        .expect("close without a partition map");
    assert_eq!(close.added.len(), 1);
    assert_eq!(
        fixture.data_manifest_reads.load(Ordering::Relaxed),
        1,
        "a file in the newest data manifest stops the walk after one read"
    );
}

#[tokio::test]
async fn a_latent_store_reads_one_data_manifest_for_a_newest_file_hit() {
    let fixture = n_data_manifests(192).await;
    fixture.latent.store(true, Ordering::Relaxed);
    let touched = fixture.paths.last().expect("n > 0").clone();
    let new_positions = HashMap::from([(touched, vec![0u64])]);
    let close = close_touched_dv_containers_at(&fixture.table, &new_positions, None)
        .await
        .expect("close without a partition map");
    fixture.latent.store(false, Ordering::Relaxed);
    assert_eq!(close.added.len(), 1);
    assert_eq!(
        fixture.data_manifest_reads.load(Ordering::Relaxed),
        1,
        "a store whose read is not ready on the first poll must still issue one GET, not {}",
        DV_IO_CONCURRENCY
    );
}

#[tokio::test]
async fn only_the_paths_the_map_misses_are_wanted_without_legacy_deletes() {
    let fixture = n_data_manifests(192).await;
    fixture.latent.store(true, Ordering::Relaxed);
    let newest = fixture.paths.last().expect("n > 0").clone();
    let oldest = fixture.paths.first().expect("n > 0").clone();
    let known = HashMap::from([(
        oldest.clone(),
        (0i32, Struct::from_iter([Some(Literal::long(0))])),
    )]);
    let new_positions = HashMap::from([(newest.clone(), vec![0u64]), (oldest, vec![0u64])]);
    let close = close_touched_dv_containers_with_partitions(
        &fixture.table,
        &new_positions,
        None,
        &known,
        None,
    )
    .await
    .expect("close with a partial partition map and no legacy deletes");
    fixture.latent.store(false, Ordering::Relaxed);
    assert_eq!(close.added.len(), 2);
    assert_eq!(
        fixture.data_manifest_reads.load(Ordering::Relaxed),
        1,
        "only the path the map missed is wanted, and it is in the newest data manifest"
    );
    assert_eq!(
        close.data_sequence_numbers.keys().collect::<Vec<_>>(),
        vec![&newest],
        "the no-legacy arm fills sequences only for the paths the map missed"
    );
}

#[tokio::test]
async fn preloaded_manifest_list_skips_the_list_reread() {
    let fixture = n_delete_manifests(3, true).await;
    let snapshot = fixture
        .table
        .metadata()
        .current_snapshot()
        .expect("current snapshot")
        .clone();
    fixture.manifest_reads.store(0, Ordering::Relaxed);
    fixture.snapshot_list_reads.store(0, Ordering::Relaxed);
    let list = snapshot
        .load_manifest_list(fixture.table.file_io(), fixture.table.metadata())
        .await
        .expect("preload manifest list");
    assert_eq!(
        fixture.snapshot_list_reads.load(Ordering::Relaxed),
        1,
        "pre-load reads the snapshot list once"
    );
    fixture.manifest_reads.store(0, Ordering::Relaxed);
    fixture.delete_manifest_reads.store(0, Ordering::Relaxed);
    fixture.snapshot_list_reads.store(0, Ordering::Relaxed);
    let known = HashMap::from([(
        fixture.path.clone(),
        (0i32, Struct::from_iter([Some(Literal::long(0))])),
    )]);
    let new_positions = HashMap::from([(fixture.path.clone(), vec![0u64])]);
    let close = close_touched_dv_containers_with_partitions(
        &fixture.table,
        &new_positions,
        None,
        &known,
        Some(&list),
    )
    .await
    .expect("close with a pre-loaded manifest list");
    assert_eq!(close.added.len(), 1);
    assert_eq!(
        fixture.delete_manifest_reads.load(Ordering::Relaxed),
        u64::try_from(fixture.delete_manifests).expect("count fits"),
        "pre-loaded list must not be read again; delete manifests still once"
    );
    assert_eq!(
        fixture.snapshot_list_reads.load(Ordering::Relaxed),
        0,
        "a pre-loaded ManifestList must not re-read snap-*.avro"
    );
}

#[tokio::test]
async fn partial_partition_map_with_legacy_reads_each_data_manifest_once() {
    let fixture = n_delete_manifests(1, true).await;
    let known = HashMap::from([(
        fixture.path.clone(),
        (0i32, Struct::from_iter([Some(Literal::long(0))])),
    )]);
    let new_positions = HashMap::from([
        (fixture.path.clone(), vec![0u64]),
        (fixture.other.clone(), vec![0u64]),
    ]);
    let close = close_touched_dv_containers_with_partitions(
        &fixture.table,
        &new_positions,
        None,
        &known,
        None,
    )
    .await
    .expect("close with a partial partition map and legacy deletes");
    assert_eq!(close.added.len(), 2);
    assert_eq!(
        fixture.data_manifest_reads.load(Ordering::Relaxed),
        2,
        "partial known_partitions plus legacy must walk each data manifest once"
    );
}

#[tokio::test]
async fn close_opens_one_partition_scoped_delete_file_once_for_two_paths() {
    let warehouse = TempDir::new().expect("warehouse");
    let opens = Arc::new(AtomicU64::new(0));
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(CountingStorageFactory {
            opens: opens.clone(),
            ..Default::default()
        }))
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                warehouse.path().to_str().expect("utf8").to_string(),
            )]),
        )
        .await
        .expect("catalog");
    let mut table = crate::transaction::tests::make_v2_minimal_table_in_catalog(&catalog).await;
    let path = format!("{}/data/f0.parquet", table.metadata().location());
    let other = format!("{}/data/f1.parquet", table.metadata().location());
    table = append(&catalog, &table, synthetic_data_file(&path)).await;
    table = append(&catalog, &table, synthetic_data_file(&other)).await;
    let pos_delete = write_pos_delete(&table, &[(path.clone(), 0), (other.clone(), 1)]).await;
    table = commit_delete(&catalog, &table, pos_delete).await;
    table = upgrade_v3(&catalog, &table).await;
    opens.store(0, Ordering::Relaxed);
    let known = HashMap::from([
        (
            path.clone(),
            (0i32, Struct::from_iter([Some(Literal::long(0))])),
        ),
        (
            other.clone(),
            (0i32, Struct::from_iter([Some(Literal::long(0))])),
        ),
    ]);
    let new_positions = HashMap::from([(path.clone(), vec![99u64]), (other.clone(), vec![99u64])]);
    let close =
        close_touched_dv_containers_with_partitions(&table, &new_positions, None, &known, None)
            .await
            .expect("close two paths against one partition-scoped delete");
    assert_eq!(close.legacy_deletes.len(), 1, "one partition-scoped delete");
    assert!(!close.legacy_deletes[0].file_scoped);
    let mut expected = vec![path, other];
    expected.sort();
    assert_eq!(
        close.legacy_deletes[0].touched, expected,
        "close returns touched paths in sorted order"
    );
    assert_eq!(
        opens.load(Ordering::Relaxed),
        1,
        "close must open the partition-scoped delete file once for two touched paths"
    );
}

#[tokio::test]
async fn file_scoped_delete_with_two_touched_paths_errors() {
    let file = DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path("s3://b/d.parquet".to_string())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(100)
        .record_count(1)
        .partition_spec_id(0)
        .partition(Struct::empty())
        .referenced_data_file(Some("s3://b/a.parquet".to_string()))
        .build()
        .expect("delete file");
    let delete = LegacyPositionDelete {
        file,
        touched: vec![
            "s3://b/a.parquet".to_string(),
            "s3://b/b.parquet".to_string(),
        ],
        file_scoped: true,
        data_sequence_number: Some(1),
    };
    let file_io = repark_iceberg_io::FileIO::new_with_memory();
    let err = load_legacy_positions_by_path(&file_io, &delete)
        .await
        .expect_err("file-scoped with two touched paths");
    assert!(
        err.message().contains("file-scoped but names 2 data files"),
        "error names the illegal touched len: {err}"
    );
}

#[tokio::test]
async fn close_returns_touched_data_sequence_numbers() {
    let fixture = three_data_manifests().await;
    let new_positions = HashMap::from([(fixture.paths[0].clone(), vec![0u64])]);
    let close = close_touched_dv_containers_at(&fixture.table, &new_positions, None)
        .await
        .expect("close without a partition map");
    assert!(
        close.data_sequence_numbers.contains_key(&fixture.paths[0]),
        "close reports the touched file's data sequence number"
    );
}

#[tokio::test]
async fn load_legacy_positions_projects_past_the_row_column() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::file::properties::WriterProperties;
    use repark_iceberg_format::metadata_columns::{
        RESERVED_FIELD_ID_DELETE_FILE_PATH, RESERVED_FIELD_ID_DELETE_FILE_POS,
    };
    use repark_iceberg_format::spec::DataFileBuilder;

    let warehouse = TempDir::new().expect("warehouse");
    let bytes_read = Arc::new(AtomicU64::new(0));
    let file_io = FileIOBuilder::new(Arc::new(CountingStorageFactory {
        bytes_read: bytes_read.clone(),
        ..Default::default()
    }))
    .build();
    let del_path = format!(
        "{}/row-del.parquet",
        warehouse.path().to_str().expect("utf8")
    );
    let data_path = "s3://b/a.parquet";
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("file_path", DataType::Utf8, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            RESERVED_FIELD_ID_DELETE_FILE_PATH.to_string(),
        )])),
        Field::new("pos", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            RESERVED_FIELD_ID_DELETE_FILE_POS.to_string(),
        )])),
        Field::new("row", DataType::Utf8, true),
    ]));
    let n = 4_000i64;
    let paths: Vec<String> = vec![data_path.to_string(); usize::try_from(n).expect("n")];
    let positions: Vec<i64> = (0..n).collect();
    let rows: Vec<String> = (0..n).map(|index| format!("row-{index:0200}")).collect();
    let batch = RecordBatch::try_new(arrow_schema.clone(), vec![
        Arc::new(StringArray::from(paths)) as _,
        Arc::new(Int64Array::from(positions)) as _,
        Arc::new(StringArray::from(rows)) as _,
    ])
    .expect("row-column batch");
    {
        let file = std::fs::File::create(&del_path).expect("create parquet");
        let props = WriterProperties::builder().build();
        let mut writer = ArrowWriter::try_new(file, arrow_schema, Some(props)).expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close parquet");
    }
    let file_size = std::fs::metadata(&del_path).expect("metadata").len();
    let file = DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(del_path.clone())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(file_size)
        .record_count(u64::try_from(n).expect("n"))
        .partition_spec_id(0)
        .partition(Struct::empty())
        .referenced_data_file(Some(data_path.to_string()))
        .build()
        .expect("delete file");
    let delete = LegacyPositionDelete {
        file,
        touched: vec![data_path.to_string()],
        file_scoped: true,
        data_sequence_number: Some(1),
    };
    bytes_read.store(0, Ordering::Relaxed);
    let index = load_legacy_positions_by_path(&file_io, &delete)
        .await
        .expect("load positions");
    let positions = load_legacy_positions(&index, data_path);
    assert_eq!(positions.len(), usize::try_from(n).expect("n"));
    let read = bytes_read.load(Ordering::Relaxed);
    assert!(
        read < file_size,
        "projected pos-only read {read} must be smaller than file size {file_size}"
    );
}

#[tokio::test]
async fn load_legacy_positions_by_path_opens_the_delete_file_once() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::file::properties::WriterProperties;
    use repark_iceberg_format::metadata_columns::{
        RESERVED_FIELD_ID_DELETE_FILE_PATH, RESERVED_FIELD_ID_DELETE_FILE_POS,
    };
    use repark_iceberg_format::spec::DataFileBuilder;

    let warehouse = TempDir::new().expect("warehouse");
    let opens = Arc::new(AtomicU64::new(0));
    let file_io = FileIOBuilder::new(Arc::new(CountingStorageFactory {
        opens: opens.clone(),
        ..Default::default()
    }))
    .build();
    let del_path = format!(
        "{}/two-path.parquet",
        warehouse.path().to_str().expect("utf8")
    );
    let path_a = "s3://b/a.parquet";
    let path_b = "s3://b/b.parquet";
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("file_path", DataType::Utf8, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            RESERVED_FIELD_ID_DELETE_FILE_PATH.to_string(),
        )])),
        Field::new("pos", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            RESERVED_FIELD_ID_DELETE_FILE_POS.to_string(),
        )])),
    ]));
    let batch = RecordBatch::try_new(arrow_schema.clone(), vec![
        Arc::new(StringArray::from(vec![path_a, path_b])) as _,
        Arc::new(Int64Array::from(vec![0i64, 1i64])) as _,
    ])
    .expect("two-path batch");
    {
        let file = std::fs::File::create(&del_path).expect("create parquet");
        let props = WriterProperties::builder().build();
        let mut writer = ArrowWriter::try_new(file, arrow_schema, Some(props)).expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close parquet");
    }
    let file_size = std::fs::metadata(&del_path).expect("metadata").len();
    let file = DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(del_path)
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(file_size)
        .record_count(2)
        .partition_spec_id(0)
        .partition(Struct::empty())
        .build()
        .expect("delete file");
    let delete = LegacyPositionDelete {
        file,
        touched: vec![path_a.to_string(), path_b.to_string()],
        file_scoped: false,
        data_sequence_number: Some(1),
    };
    opens.store(0, Ordering::Relaxed);
    let index = load_legacy_positions_by_path(&file_io, &delete)
        .await
        .expect("one read of the delete file");
    assert_eq!(
        opens.load(Ordering::Relaxed),
        1,
        "one parquet open per delete file"
    );
    assert_eq!(load_legacy_positions(&index, path_a), &[0]);
    assert_eq!(load_legacy_positions(&index, path_b), &[1]);
    assert_eq!(
        opens.load(Ordering::Relaxed),
        1,
        "a lookup on the loaded index must not open the delete file again"
    );
}

#[tokio::test]
#[ignore = "measurement, not a CI pin"]
async fn measure_close_at_8_and_192_delete_manifests() {
    for n in [8usize, 48usize, 192usize] {
        let fixture = n_delete_manifests(n, false).await;
        let known = HashMap::from([(
            fixture.path.clone(),
            (0i32, Struct::from_iter([Some(Literal::long(0))])),
        )]);
        let new_positions = HashMap::from([(fixture.path.clone(), vec![0u64])]);
        let walk_start = std::time::Instant::now();
        {
            let snapshot = fixture
                .table
                .metadata()
                .current_snapshot()
                .expect("current snapshot");
            let list = snapshot
                .load_manifest_list(fixture.table.file_io(), fixture.table.metadata())
                .await
                .expect("manifest list");
            for manifest_file in list.entries() {
                if manifest_file.content
                    == repark_iceberg_format::spec::ManifestContentType::Deletes
                {
                    let _ = manifest_file
                        .load_manifest(fixture.table.file_io())
                        .await
                        .expect("delete manifest");
                }
            }
        }
        let walk = walk_start.elapsed();
        let start = std::time::Instant::now();
        let close = close_touched_dv_containers_with_partitions(
            &fixture.table,
            &new_positions,
            None,
            &known,
            None,
        )
        .await
        .expect("close");
        let elapsed = start.elapsed();
        println!(
            "F-22 n={n} delete_manifests={} close={elapsed:?} sequential_delete_walk={walk:?} added={}",
            fixture.delete_manifests,
            close.added.len()
        );
        assert_eq!(close.added.len(), 1);
    }
}
