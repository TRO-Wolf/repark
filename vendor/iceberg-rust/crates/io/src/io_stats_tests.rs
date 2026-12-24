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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use tempfile::TempDir;

use super::*;
use crate::counting_storage::{CountingStorage, CountingStorageFactory};
use crate::{
    FileIO, FileIOBuilder, FileInfo, FileMetadata, FileRead, FileWrite, InputFile,
    LocalFsStorageFactory, OutputFile, Storage, StorageFactory,
};

fn counting_file_io(counters: &Arc<IcebergIoCounters>) -> FileIO {
    FileIOBuilder::new(Arc::new(CountingStorageFactory::new(
        Arc::new(LocalFsStorageFactory),
        Arc::clone(counters),
    )))
    .build()
}

fn count(stats: &IcebergIoStats, op: IcebergIoOp, class: IcebergFileClass) -> IcebergIoCount {
    stats.get(op, class)
}

fn one(requests: u64, bytes: u64) -> IcebergIoCount {
    IcebergIoCount { requests, bytes }
}

#[tokio::test]
async fn every_op_kind_counts_once_with_its_bytes() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_str().unwrap();
    let data = format!("{root}/t/data/00000-0-a.parquet");
    let counters = Arc::new(IcebergIoCounters::new());
    let file_io = counting_file_io(&counters);
    let payload = Bytes::from(vec![7_u8; 1000]);

    file_io
        .new_output(&data)
        .unwrap()
        .write(payload.clone())
        .await
        .unwrap();
    let stats = counters.snapshot();
    assert_eq!(
        count(&stats, IcebergIoOp::Write, IcebergFileClass::DataFile),
        one(1, 1000)
    );
    assert_eq!(stats.total(), one(1, 1000));

    counters.reset();
    assert_eq!(counters.snapshot().total(), one(0, 0));

    assert!(file_io.exists(&data).await.unwrap());
    let input = file_io.new_input(&data).unwrap();
    assert_eq!(input.metadata().await.unwrap().size, 1000);
    assert_eq!(input.read().await.unwrap().len(), 1000);
    let listed = file_io.list(format!("{root}/t/data/")).await.unwrap();
    assert_eq!(listed.len(), 1);
    file_io.delete(&data).await.unwrap();
    file_io.delete_prefix(format!("{root}/t")).await.unwrap();

    let stats = counters.snapshot();
    assert_eq!(
        count(&stats, IcebergIoOp::Exists, IcebergFileClass::DataFile),
        one(1, 0)
    );
    assert_eq!(
        count(&stats, IcebergIoOp::Metadata, IcebergFileClass::DataFile),
        one(1, 0)
    );
    assert_eq!(
        count(&stats, IcebergIoOp::Read, IcebergFileClass::DataFile),
        one(1, 1000)
    );
    assert_eq!(stats.by_op(IcebergIoOp::List), one(1, 0));
    assert_eq!(
        count(&stats, IcebergIoOp::Delete, IcebergFileClass::DataFile),
        one(1, 0)
    );
    assert_eq!(stats.by_op(IcebergIoOp::Delete), one(2, 0));
    assert_eq!(stats.by_op(IcebergIoOp::Write), one(0, 0));
    assert_eq!(stats.by_op(IcebergIoOp::RangedRead), one(0, 0));
    assert_eq!(stats.by_op(IcebergIoOp::FooterRead), one(0, 0));
    assert_eq!(stats.total(), one(6, 1000));
}

#[tokio::test]
async fn ranged_reads_count_the_range_length() {
    let dir = TempDir::new().unwrap();
    let path = format!("{}/t/data/00000-0-a.parquet", dir.path().to_str().unwrap());
    let counters = Arc::new(IcebergIoCounters::new());
    let file_io = counting_file_io(&counters);
    let payload: Vec<u8> = (0..=255_u8).cycle().take(4096).collect();
    file_io
        .new_output(&path)
        .unwrap()
        .write(Bytes::from(payload))
        .await
        .unwrap();
    counters.reset();

    let reader = file_io.new_input(&path).unwrap().reader().await.unwrap();
    assert_eq!(counters.snapshot().total(), one(0, 0));
    assert_eq!(reader.read(10..110).await.unwrap().len(), 100);
    assert_eq!(reader.read(4000..4096).await.unwrap().len(), 96);

    let stats = counters.snapshot();
    assert_eq!(
        count(&stats, IcebergIoOp::RangedRead, IcebergFileClass::DataFile),
        one(2, 196)
    );
    assert_eq!(stats.total(), one(2, 196));
}

#[derive(Debug)]
struct ShortReadStorage;

struct ShortRead;

const SHORT_READ_LEN: usize = 10;

fn stub_unsupported<T>() -> repark_iceberg_error::Result<T> {
    Err(repark_iceberg_error::Error::new(
        repark_iceberg_error::ErrorKind::FeatureUnsupported,
        "stub storage",
    ))
}

impl serde::Serialize for ShortReadStorage {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_unit_struct("ShortReadStorage")
    }
}

#[async_trait::async_trait]
impl FileRead for ShortRead {
    async fn read(&self, _range: std::ops::Range<u64>) -> repark_iceberg_error::Result<Bytes> {
        Ok(Bytes::from(vec![1_u8; SHORT_READ_LEN]))
    }
}

#[async_trait::async_trait]
impl Storage for ShortReadStorage {
    async fn exists(&self, _path: &str) -> repark_iceberg_error::Result<bool> {
        stub_unsupported()
    }

    async fn metadata(&self, _path: &str) -> repark_iceberg_error::Result<FileMetadata> {
        stub_unsupported()
    }

    async fn read(&self, _path: &str) -> repark_iceberg_error::Result<Bytes> {
        stub_unsupported()
    }

    async fn reader(&self, _path: &str) -> repark_iceberg_error::Result<Box<dyn FileRead>> {
        Ok(Box::new(ShortRead))
    }

    async fn write(&self, _path: &str, _bs: Bytes) -> repark_iceberg_error::Result<()> {
        stub_unsupported()
    }

    async fn writer(&self, _path: &str) -> repark_iceberg_error::Result<Box<dyn FileWrite>> {
        stub_unsupported()
    }

    async fn delete(&self, _path: &str) -> repark_iceberg_error::Result<()> {
        stub_unsupported()
    }

    async fn delete_prefix(&self, _path: &str) -> repark_iceberg_error::Result<()> {
        stub_unsupported()
    }

    fn new_input(&self, _path: &str) -> repark_iceberg_error::Result<InputFile> {
        stub_unsupported()
    }

    fn new_output(&self, _path: &str) -> repark_iceberg_error::Result<OutputFile> {
        stub_unsupported()
    }

    fn typetag_name(&self) -> &'static str {
        "ShortReadStorage"
    }

    fn typetag_deserialize(&self) {}
}

#[tokio::test]
async fn a_ranged_read_counts_the_returned_length_not_the_requested_span() {
    let counters = Arc::new(IcebergIoCounters::new());
    let storage = CountingStorage::new(Arc::new(ShortReadStorage), Arc::clone(&counters));
    let reader = storage
        .reader("/wh/t/data/00000-0-a.parquet")
        .await
        .unwrap();
    assert_eq!(reader.read(0..1000).await.unwrap().len(), SHORT_READ_LEN);
    let stats = counters.snapshot();
    assert_eq!(
        count(&stats, IcebergIoOp::RangedRead, IcebergFileClass::DataFile),
        one(1, 10)
    );
    assert_eq!(stats.total(), one(1, 10));
}

#[derive(Debug, Default)]
struct DefaultedOnlyStorage {
    write_new_calls: AtomicUsize,
    list_calls: AtomicUsize,
}

impl serde::Serialize for DefaultedOnlyStorage {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_unit_struct("DefaultedOnlyStorage")
    }
}

#[async_trait::async_trait]
impl Storage for DefaultedOnlyStorage {
    async fn exists(&self, _path: &str) -> repark_iceberg_error::Result<bool> {
        stub_unsupported()
    }

    async fn metadata(&self, _path: &str) -> repark_iceberg_error::Result<FileMetadata> {
        stub_unsupported()
    }

    async fn read(&self, _path: &str) -> repark_iceberg_error::Result<Bytes> {
        stub_unsupported()
    }

    async fn reader(&self, _path: &str) -> repark_iceberg_error::Result<Box<dyn FileRead>> {
        stub_unsupported()
    }

    async fn write(&self, _path: &str, _bs: Bytes) -> repark_iceberg_error::Result<()> {
        stub_unsupported()
    }

    async fn write_new(&self, _path: &str, _bs: Bytes) -> repark_iceberg_error::Result<()> {
        self.write_new_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn writer(&self, _path: &str) -> repark_iceberg_error::Result<Box<dyn FileWrite>> {
        stub_unsupported()
    }

    async fn delete(&self, _path: &str) -> repark_iceberg_error::Result<()> {
        stub_unsupported()
    }

    async fn delete_prefix(&self, _path: &str) -> repark_iceberg_error::Result<()> {
        stub_unsupported()
    }

    async fn list(&self, prefix: &str) -> repark_iceberg_error::Result<Vec<FileInfo>> {
        self.list_calls.fetch_add(1, Ordering::Relaxed);
        Ok(vec![FileInfo::new(
            format!("{prefix}/listed.parquet"),
            7,
            0,
        )])
    }

    fn new_input(&self, _path: &str) -> repark_iceberg_error::Result<InputFile> {
        stub_unsupported()
    }

    fn new_output(&self, _path: &str) -> repark_iceberg_error::Result<OutputFile> {
        stub_unsupported()
    }

    fn typetag_name(&self) -> &'static str {
        "DefaultedOnlyStorage"
    }

    fn typetag_deserialize(&self) {}
}

#[tokio::test]
async fn every_defaulted_storage_method_delegates_to_the_inner_storage() {
    let counters = Arc::new(IcebergIoCounters::new());
    let inner = Arc::new(DefaultedOnlyStorage::default());
    let storage = CountingStorage::new(
        Arc::clone(&inner) as Arc<dyn Storage>,
        Arc::clone(&counters),
    );
    let data = "/wh/t/data/00000-0-a.parquet";
    storage
        .write_new(data, Bytes::from(vec![1_u8; 12]))
        .await
        .unwrap();
    assert_eq!(inner.write_new_calls.load(Ordering::Relaxed), 1);
    let listed = storage.list("/wh/t/data").await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].location, "/wh/t/data/listed.parquet");
    assert_eq!(listed[0].size, 7);
    assert_eq!(inner.list_calls.load(Ordering::Relaxed), 1);
    let stats = counters.snapshot();
    assert_eq!(
        count(&stats, IcebergIoOp::Write, IcebergFileClass::DataFile),
        one(1, 12)
    );
    assert_eq!(stats.by_op(IcebergIoOp::List).requests, 1);
    assert_eq!(stats.by_op(IcebergIoOp::Exists), one(0, 0));
    assert_eq!(stats.total(), one(2, 12));
}

async fn write_file(file_io: &FileIO, path: &str, payload: Vec<u8>) {
    file_io
        .new_output(path)
        .unwrap()
        .write(Bytes::from(payload))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_ranged_read_ending_on_the_tail_magic_of_a_data_or_delete_file_is_a_footer_read() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_str().unwrap();
    let counters = Arc::new(IcebergIoCounters::new());
    let file_io = counting_file_io(&counters);
    let mut parquet: Vec<u8> = b"PAR1".to_vec();
    parquet.extend((0..=255_u8).cycle().take(992));
    parquet.extend_from_slice(PARQUET_TAIL_MAGIC);
    let mut puffin: Vec<u8> = (0..=255_u8).cycle().take(96).collect();
    puffin.extend_from_slice(PUFFIN_TAIL_MAGIC);
    let data = format!("{root}/t/data/00000-0-a.parquet");
    let deletes = format!("{root}/t/data/00000-0-a-deletes.puffin");
    let manifest = format!("{root}/t/metadata/abc-m0.avro");
    write_file(&file_io, &data, parquet.clone()).await;
    write_file(&file_io, &deletes, puffin).await;
    write_file(&file_io, &manifest, parquet).await;
    counters.reset();

    let reader = file_io.new_input(&data).unwrap().reader().await.unwrap();
    assert_eq!(reader.read(488..1000).await.unwrap().len(), 512);
    assert_eq!(reader.read(4..100).await.unwrap().len(), 96);
    assert_eq!(reader.read(100..200).await.unwrap().len(), 100);
    let reader = file_io.new_input(&deletes).unwrap().reader().await.unwrap();
    assert_eq!(reader.read(0..100).await.unwrap().len(), 100);
    assert_eq!(reader.read(0..50).await.unwrap().len(), 50);
    let reader = file_io
        .new_input(&manifest)
        .unwrap()
        .reader()
        .await
        .unwrap();
    assert_eq!(reader.read(0..1000).await.unwrap().len(), 1000);

    let stats = counters.snapshot();
    assert_eq!(
        count(&stats, IcebergIoOp::FooterRead, IcebergFileClass::DataFile),
        one(1, 512)
    );
    assert_eq!(
        count(&stats, IcebergIoOp::RangedRead, IcebergFileClass::DataFile),
        one(2, 196)
    );
    assert_eq!(
        count(
            &stats,
            IcebergIoOp::FooterRead,
            IcebergFileClass::DeleteFile
        ),
        one(1, 100)
    );
    assert_eq!(
        count(
            &stats,
            IcebergIoOp::RangedRead,
            IcebergFileClass::DeleteFile
        ),
        one(1, 50)
    );
    assert_eq!(
        count(&stats, IcebergIoOp::RangedRead, IcebergFileClass::Manifest),
        one(1, 1000)
    );
    assert_eq!(stats.by_op(IcebergIoOp::FooterRead), one(2, 612));
}

#[test]
fn every_counter_cell_owns_its_cache_line() {
    let cells = IcebergIoOp::ALL.len() * IcebergFileClass::ALL.len();
    assert_eq!(std::mem::align_of::<IcebergIoCounters>(), 64);
    assert_eq!(std::mem::size_of::<IcebergIoCounters>(), cells * 64);
}

#[tokio::test]
async fn input_and_output_files_from_the_wrapper_still_count() {
    let dir = TempDir::new().unwrap();
    let path = format!(
        "{}/t/metadata/00001-abc.metadata.json",
        dir.path().to_str().unwrap()
    );
    let counters = Arc::new(IcebergIoCounters::new());
    let factory =
        CountingStorageFactory::new(Arc::new(LocalFsStorageFactory), Arc::clone(&counters));
    let storage = factory.build(&crate::StorageConfig::new()).unwrap();

    let output = storage.new_output(&path).unwrap();
    let mut writer = output.writer().await.unwrap();
    writer.write(Bytes::from_static(b"{\"a\":")).await.unwrap();
    writer.write(Bytes::from_static(b"1}")).await.unwrap();
    writer.close().await.unwrap();
    assert!(output.exists().await.unwrap());
    let input = output.to_input_file();
    assert_eq!(input.read().await.unwrap().len(), 7);
    let reader = storage.new_input(&path).unwrap().reader().await.unwrap();
    assert_eq!(reader.read(0..3).await.unwrap().len(), 3);
    storage.new_output(&path).unwrap().delete().await.unwrap();

    let stats = counters.snapshot();
    let class = IcebergFileClass::TableMetadata;
    assert_eq!(count(&stats, IcebergIoOp::Write, class), one(1, 7));
    assert_eq!(count(&stats, IcebergIoOp::Exists, class), one(1, 0));
    assert_eq!(count(&stats, IcebergIoOp::Read, class), one(1, 7));
    assert_eq!(count(&stats, IcebergIoOp::RangedRead, class), one(1, 3));
    assert_eq!(count(&stats, IcebergIoOp::Delete, class), one(1, 0));
    assert_eq!(stats.by_class(class), stats.total());
}

#[test]
fn the_classifier_reads_literal_iceberg_paths() {
    let cases = [
        (
            "s3://b/t/metadata/00003-1b2c.metadata.json",
            IcebergFileClass::TableMetadata,
        ),
        (
            "/wh/t/metadata/v2.metadata.json",
            IcebergFileClass::TableMetadata,
        ),
        (
            "/wh/t/metadata/v2.gz.metadata.json",
            IcebergFileClass::TableMetadata,
        ),
        (
            "/wh/t/metadata/00001-x.metadata.json.gz",
            IcebergFileClass::TableMetadata,
        ),
        (
            "/wh/t/metadata/snap-123-1-abc.avro",
            IcebergFileClass::ManifestList,
        ),
        ("/wh/t/metadata/abc-m0.avro", IcebergFileClass::Manifest),
        ("/wh/t/data/00000-0-abc.parquet", IcebergFileClass::DataFile),
        ("/wh/t/data/p=1/00000-0-abc.orc", IcebergFileClass::DataFile),
        (
            "/wh/t/data/00000-5-abc-00001-deletes.parquet",
            IcebergFileClass::DeleteFile,
        ),
        (
            "/wh/t/data/00000-5-abc-00001-deletes.puffin",
            IcebergFileClass::DeleteFile,
        ),
        ("/wh/t/metadata/version-hint.text", IcebergFileClass::Other),
        ("/wh/t/metadata/stats-1.puffin", IcebergFileClass::Other),
        ("/wh/t/", IcebergFileClass::Other),
    ];
    for (path, class) in cases {
        assert_eq!(classify_iceberg_path(path), class, "path {path}");
    }
}
