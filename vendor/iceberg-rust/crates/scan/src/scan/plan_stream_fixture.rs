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
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::expr::{Predicate, Reference};
use repark_iceberg_format::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Datum, Literal, ManifestContentType,
    ManifestEntry, ManifestFile, ManifestListWriter, ManifestStatus, ManifestWriterBuilder, Struct,
};
use repark_iceberg_io::{
    FileIO, FileIOBuilder, FileInfo, FileMetadata, FileRead, FileWrite, InputFile, LocalFsStorage,
    OutputFile, Storage, StorageConfig, StorageFactory,
};
use repark_iceberg_read::scan::{FileScanTask, FileScanTaskStream};
use serde::{Deserialize, Serialize};

use crate::scan::tests::TableTestFixture;
use crate::table::Table;

#[derive(Debug, Default)]
pub(super) struct Faults {
    calls: AtomicU64,
    inside: AtomicU64,
    most_inside: AtomicU64,
    fail_read: Mutex<HashSet<String>>,
    corrupt: Mutex<HashSet<String>>,
    delays: Mutex<HashMap<String, Duration>>,
    started: Mutex<Vec<String>>,
}

impl Faults {
    pub(super) fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    pub(super) fn fail_read(&self, path: &str) {
        lock(&self.fail_read).insert(path.to_string());
    }

    pub(super) fn corrupt(&self, path: &str) {
        lock(&self.corrupt).insert(path.to_string());
    }

    pub(super) fn delay(&self, path: &str, delay: Duration) {
        lock(&self.delays).insert(path.to_string(), delay);
    }

    pub(super) fn started(&self) -> Vec<String> {
        lock(&self.started).clone()
    }

    pub(super) fn most_inside(&self) -> u64 {
        self.most_inside.load(Ordering::SeqCst)
    }

    async fn enter(&self, path: &str) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        lock(&self.started).push(path.to_string());
        let delay = lock(&self.delays).get(path).copied();
        if let Some(delay) = delay {
            let _inside = Inside::enter(self);
            tokio::time::sleep(delay).await;
        }
        if lock(&self.fail_read).contains(path) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("injected read failure: {path}"),
            ));
        }
        Ok(())
    }

    fn is_corrupt(&self, path: &str) -> bool {
        lock(&self.corrupt).contains(path)
    }
}

struct Inside<'a>(&'a AtomicU64);

impl<'a> Inside<'a> {
    fn enter(faults: &'a Faults) -> Self {
        let now = faults.inside.fetch_add(1, Ordering::SeqCst) + 1;
        faults.most_inside.fetch_max(now, Ordering::SeqCst);
        Self(&faults.inside)
    }
}

impl Drop for Inside<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

static REGISTRY: LazyLock<Mutex<HashMap<u64, Arc<Faults>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FaultStorage {
    id: u64,
}

impl FaultStorage {
    fn faults(&self) -> Result<Arc<Faults>> {
        lock(&REGISTRY).get(&self.id).cloned().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                format!("no faults registered for {}", self.id),
            )
        })
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for FaultStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.faults()?.enter(path).await?;
        LocalFsStorage::new().exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.faults()?.enter(path).await?;
        LocalFsStorage::new().metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let faults = self.faults()?;
        faults.enter(path).await?;
        if faults.is_corrupt(path) {
            return Ok(Bytes::from_static(b"these bytes are not an avro file"));
        }
        LocalFsStorage::new().read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.faults()?.enter(path).await?;
        LocalFsStorage::new().reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        LocalFsStorage::new().write(path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        LocalFsStorage::new().writer(path).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        LocalFsStorage::new().delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        LocalFsStorage::new().delete_prefix(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<FileInfo>> {
        LocalFsStorage::new().list(prefix).await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FaultStorageFactory {
    id: u64,
}

#[typetag::serde]
impl StorageFactory for FaultStorageFactory {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(FaultStorage { id: self.id }))
    }
}

pub(super) fn fault_io() -> (FileIO, Arc<Faults>) {
    let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
    let faults = Arc::new(Faults::default());
    lock(&REGISTRY).insert(id, faults.clone());
    (
        FileIOBuilder::new(Arc::new(FaultStorageFactory { id })).build(),
        faults,
    )
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Layout {
    pub data_manifests: usize,
    pub delete_manifests: usize,
    pub empty_manifests: usize,
    pub max_entries: u64,
    pub partitions: u64,
}

impl Layout {
    pub(super) fn of_seed(seed: u64) -> Self {
        let mut rng = Rng::new(seed ^ 0xA5A5);
        match seed % 6 {
            0 => Self {
                data_manifests: 40 + rng.below(30) as usize,
                delete_manifests: 4 + rng.below(6) as usize,
                empty_manifests: rng.below(4) as usize,
                max_entries: 12,
                partitions: 5,
            },
            1 => Self {
                data_manifests: 0,
                delete_manifests: 3 + rng.below(5) as usize,
                empty_manifests: rng.below(3) as usize,
                max_entries: 8,
                partitions: 3,
            },
            2 => Self {
                data_manifests: 1,
                delete_manifests: 0,
                empty_manifests: 0,
                max_entries: 20,
                partitions: 4,
            },
            3 => Self {
                data_manifests: 3 + rng.below(8) as usize,
                delete_manifests: 0,
                empty_manifests: 2 + rng.below(4) as usize,
                max_entries: 30,
                partitions: 2,
            },
            _ => Self {
                data_manifests: 8 + rng.below(25) as usize,
                delete_manifests: 1 + rng.below(8) as usize,
                empty_manifests: rng.below(3) as usize,
                max_entries: 16,
                partitions: 6,
            },
        }
    }
}

pub(super) struct GeneratedTable {
    pub location: String,
    pub manifests: Vec<ManifestFile>,
    pub data_paths: Vec<String>,
    template: Table,
}

impl GeneratedTable {
    pub(super) fn table(&self) -> (Table, Arc<Faults>) {
        let (file_io, faults) = fault_io();
        let table = Table::builder()
            .metadata(self.template.metadata_ref())
            .identifier(self.template.identifier().clone())
            .metadata_location(self.template.metadata_location().unwrap_or_default())
            .file_io(file_io)
            .build()
            .unwrap_or_else(|error| panic!("cannot build the generated table: {error}"));
        (table, faults)
    }

    pub(super) fn planning_order(&self) -> Vec<String> {
        let deletes = self
            .manifests
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Deletes);
        let data = self
            .manifests
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Data);
        deletes
            .chain(data)
            .map(|manifest| manifest.manifest_path.clone())
            .collect()
    }
}

struct DataEntry {
    path: String,
    partition: i64,
    sequence: i64,
}

pub(super) async fn generate(seed: u64) -> GeneratedTable {
    let layout = Layout::of_seed(seed);
    let mut rng = Rng::new(seed);
    let fixture = TableTestFixture::new();
    let metadata = fixture.table.metadata();
    let snapshot = metadata
        .current_snapshot()
        .unwrap_or_else(|| panic!("the template has a current snapshot"));
    let parent_id = snapshot.parent_snapshot_id();
    let schema = snapshot
        .schema(metadata)
        .unwrap_or_else(|error| panic!("the template has a schema: {error}"));
    let spec = metadata.default_partition_spec().as_ref().clone();
    let snapshot_id = snapshot.snapshot_id();
    let location = fixture.table_location.clone();

    let mut manifests = Vec::new();
    let mut data_paths = Vec::new();
    let mut data_entries: Vec<DataEntry> = Vec::new();
    for manifest_number in 0..layout.data_manifests {
        let mut writer = ManifestWriterBuilder::new(
            fixture.next_manifest_file(),
            Some(snapshot_id),
            None,
            schema.clone(),
            spec.clone(),
        )
        .build_v2_data();
        let entries = rng.below(layout.max_entries + 1);
        for entry_number in 0..entries {
            let partition = rng.below(layout.partitions) as i64;
            let path = format!("{location}/data/m{manifest_number}-e{entry_number}.parquet");
            let low = rng.below(1000) as i64;
            let high = low + rng.below(100) as i64;
            let sequence = 1 + rng.below(4) as i64;
            let data_file = DataFileBuilder::default()
                .partition_spec_id(0)
                .content(DataContentType::Data)
                .file_path(path.clone())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100 + rng.below(10_000))
                .record_count(1 + rng.below(1000))
                .partition(Struct::from_iter([Some(Literal::long(partition))]))
                .lower_bounds(HashMap::from([(2, Datum::long(low))]))
                .upper_bounds(HashMap::from([(2, Datum::long(high))]))
                .split_offsets(rng.chance(30).then(|| vec![4, 40 + rng.below(40) as i64]))
                .build()
                .unwrap_or_else(|error| panic!("data file: {error}"));
            let roll = rng.below(100);
            let added = if roll < 10 {
                writer.add_delete_file(data_file, sequence, Some(sequence))
            } else if roll < 20 {
                writer.add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(data_file)
                        .build(),
                )
            } else {
                writer.add_existing_file(
                    data_file,
                    parent_id.unwrap_or(snapshot_id),
                    sequence,
                    Some(sequence),
                )
            };
            added.unwrap_or_else(|error| panic!("data entry: {error}"));
            if roll >= 10 {
                data_entries.push(DataEntry {
                    path,
                    partition,
                    sequence: if roll < 20 { 1 } else { sequence },
                });
            }
        }
        let written = writer
            .write_manifest_file()
            .await
            .unwrap_or_else(|error| panic!("data manifest: {error}"));
        data_paths.push(written.manifest_path.clone());
        manifests.push(written);
    }

    let mut dv_targets: HashSet<String> = HashSet::new();
    for manifest_number in 0..layout.delete_manifests {
        let mut writer = ManifestWriterBuilder::new(
            fixture.next_manifest_file(),
            Some(snapshot_id),
            None,
            schema.clone(),
            spec.clone(),
        )
        .build_v2_deletes();
        let entries = 1 + rng.below(layout.max_entries);
        for entry_number in 0..entries {
            let partition = rng.below(layout.partitions) as i64;
            let sequence = 1 + rng.below(5) as i64;
            let path = format!("{location}/deletes/m{manifest_number}-e{entry_number}");
            let target = (!data_entries.is_empty())
                .then(|| &data_entries[rng.below(data_entries.len() as u64) as usize]);
            let mut builder = DataFileBuilder::default();
            builder
                .partition_spec_id(0)
                .file_size_in_bytes(50 + rng.below(500))
                .record_count(1 + rng.below(20))
                .partition(Struct::from_iter([Some(Literal::long(partition))]));
            let kind = rng.below(4);
            let mut entry_sequence = sequence;
            match (kind, target) {
                (0, _) | (1, None) | (3, None) => {
                    builder
                        .content(DataContentType::PositionDeletes)
                        .file_format(DataFileFormat::Parquet)
                        .file_path(format!("{path}-pos.parquet"));
                }
                (1, Some(target)) => {
                    builder
                        .content(DataContentType::PositionDeletes)
                        .file_format(DataFileFormat::Parquet)
                        .file_path(format!("{path}-file.parquet"))
                        .partition(Struct::from_iter([Some(Literal::long(target.partition))]))
                        .referenced_data_file(Some(target.path.clone()));
                }
                (3, Some(target)) if dv_targets.insert(target.path.clone()) => {
                    entry_sequence = sequence.max(target.sequence);
                    builder
                        .content(DataContentType::PositionDeletes)
                        .file_format(DataFileFormat::Puffin)
                        .file_path(format!("{path}-dv.puffin"))
                        .partition(Struct::from_iter([Some(Literal::long(target.partition))]))
                        .referenced_data_file(Some(target.path.clone()))
                        .content_offset(Some(4))
                        .content_size_in_bytes(Some(40));
                }
                _ => {
                    builder
                        .content(DataContentType::EqualityDeletes)
                        .file_format(DataFileFormat::Parquet)
                        .file_path(format!("{path}-eq.parquet"))
                        .equality_ids(Some(vec![2]));
                }
            }
            let delete_file = builder
                .build()
                .unwrap_or_else(|error| panic!("delete file: {error}"));
            let added = if rng.chance(10) {
                writer.add_delete_file(delete_file, entry_sequence, Some(entry_sequence))
            } else {
                writer.add_existing_file(
                    delete_file,
                    parent_id.unwrap_or(snapshot_id),
                    entry_sequence,
                    Some(entry_sequence),
                )
            };
            added.unwrap_or_else(|error| panic!("delete entry: {error}"));
        }
        manifests.push(
            writer
                .write_manifest_file()
                .await
                .unwrap_or_else(|error| panic!("delete manifest: {error}")),
        );
    }

    for _ in 0..layout.empty_manifests {
        let writer = ManifestWriterBuilder::new(
            fixture.next_manifest_file(),
            Some(snapshot_id),
            None,
            schema.clone(),
            spec.clone(),
        );
        let writer = if rng.chance(50) {
            writer.build_v2_data()
        } else {
            writer.build_v2_deletes()
        };
        manifests.push(
            writer
                .write_manifest_file()
                .await
                .unwrap_or_else(|error| panic!("empty manifest: {error}")),
        );
    }

    for index in (1..manifests.len()).rev() {
        let other = rng.below(index as u64 + 1) as usize;
        manifests.swap(index, other);
    }

    let mut list = ManifestListWriter::v2(
        fixture
            .table
            .file_io()
            .new_output(snapshot.manifest_list())
            .unwrap_or_else(|error| panic!("manifest list output: {error}")),
        snapshot_id,
        parent_id,
        snapshot.sequence_number(),
    );
    list.add_manifests(manifests.clone().into_iter())
        .unwrap_or_else(|error| panic!("manifest list: {error}"));
    list.close()
        .await
        .unwrap_or_else(|error| panic!("manifest list close: {error}"));

    let listed = snapshot
        .load_manifest_list(fixture.table.file_io(), metadata)
        .await
        .unwrap_or_else(|error| panic!("reread manifest list: {error}"));
    GeneratedTable {
        location,
        manifests: listed.entries().to_vec(),
        data_paths,
        template: fixture.table.clone(),
    }
}

pub(super) fn filters() -> Vec<(&'static str, Option<Predicate>)> {
    vec![
        ("all", None),
        (
            "partition",
            Some(Reference::new("x").equal_to(Datum::long(1))),
        ),
        (
            "bounds",
            Some(Reference::new("y").less_than(Datum::long(300))),
        ),
        (
            "mixed",
            Some(
                Reference::new("x")
                    .greater_than_or_equal_to(Datum::long(2))
                    .and(Reference::new("y").greater_than(Datum::long(500))),
            ),
        ),
        (
            "prunes_files",
            Some(Reference::new("y").equal_to(Datum::long(-1))),
        ),
        (
            "prunes_manifests",
            Some(Reference::new("x").equal_to(Datum::long(9_999))),
        ),
    ]
}

pub(super) async fn plan(
    table: &Table,
    limit: usize,
    filter: Option<&Predicate>,
) -> Result<Vec<FileScanTask>> {
    use futures::TryStreamExt;
    stream(table, limit, filter).await?.try_collect().await
}

pub(super) async fn stream(
    table: &Table,
    limit: usize,
    filter: Option<&Predicate>,
) -> Result<FileScanTaskStream> {
    let mut builder = table.scan().with_concurrency_limit(limit);
    if let Some(filter) = filter {
        builder = builder.with_filter(filter.clone());
    }
    builder.build()?.plan_files().await
}

pub(super) async fn drain(stream: FileScanTaskStream) -> Vec<Result<FileScanTask>> {
    stream.collect().await
}

pub(super) fn digest(location: &str, tasks: &[FileScanTask]) -> String {
    let mut text = String::new();
    let local = |path: &str| path.strip_prefix(location).unwrap_or(path).to_string();
    for task in tasks {
        let _ = write!(
            text,
            "{}|{}|{}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{:?}|{}|",
            local(task.data_file_path()),
            task.start,
            task.length,
            task.record_count,
            task.file_record_count,
            task.partition,
            task.partition_spec.as_ref().map(|spec| spec.spec_id()),
            task.predicate
                .as_ref()
                .map(|predicate| predicate.to_string()),
            task.first_row_id,
            task.file_sequence_number,
            task.case_sensitive,
        );
        let _ = write!(text, "{:?}|", task.split_offsets);
        for delete in task.deletes.iter() {
            let _ = write!(
                text,
                "{}:{:?}:{}:{:?}:{:?};",
                local(&delete.file_path),
                delete.file_type,
                delete.partition_spec_id,
                delete.equality_ids,
                delete.file_size_in_bytes,
            );
        }
        text.push('\n');
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{}:{hash:016x}", tasks.len())
}
