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

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use repark_iceberg_error::Result;
use serde::ser::SerializeStruct;
use serde::{Serialize, Serializer};

use crate::io_stats::{
    IcebergFileClass, IcebergIoCounters, IcebergIoOp, classify_iceberg_path, ranged_read_op,
};
use crate::{
    FileInfo, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};

#[derive(Debug, Clone)]
pub struct CountingStorageFactory {
    inner: Arc<dyn StorageFactory>,
    counters: Arc<IcebergIoCounters>,
}

impl CountingStorageFactory {
    #[must_use]
    pub fn new(inner: Arc<dyn StorageFactory>, counters: Arc<IcebergIoCounters>) -> Self {
        Self { inner, counters }
    }

    #[must_use]
    pub fn inner(&self) -> &Arc<dyn StorageFactory> {
        &self.inner
    }

    #[must_use]
    pub fn counters(&self) -> &Arc<IcebergIoCounters> {
        &self.counters
    }
}

impl Serialize for CountingStorageFactory {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("CountingStorageFactory", 1)?;
        state.serialize_field("inner", &*self.inner)?;
        state.end()
    }
}

impl StorageFactory for CountingStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(CountingStorage {
            inner: self.inner.build(config)?,
            counters: Arc::clone(&self.counters),
        }))
    }

    fn typetag_name(&self) -> &'static str {
        "CountingStorageFactory"
    }

    fn typetag_deserialize(&self) {}
}

#[derive(Debug, Clone)]
pub struct CountingStorage {
    inner: Arc<dyn Storage>,
    counters: Arc<IcebergIoCounters>,
}

impl CountingStorage {
    #[must_use]
    pub fn new(inner: Arc<dyn Storage>, counters: Arc<IcebergIoCounters>) -> Self {
        Self { inner, counters }
    }

    fn record(&self, op: IcebergIoOp, path: &str, bytes: u64) {
        self.counters.record_path(op, path, 1, bytes);
    }
}

impl Serialize for CountingStorage {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("CountingStorage", 1)?;
        state.serialize_field("inner", &*self.inner)?;
        state.end()
    }
}

fn byte_len(bytes: &Bytes) -> u64 {
    u64::try_from(bytes.len()).unwrap_or(u64::MAX)
}

#[async_trait]
impl Storage for CountingStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.record(IcebergIoOp::Exists, path, 0);
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.record(IcebergIoOp::Metadata, path, 0);
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let result = self.inner.read(path).await;
        let bytes = result.as_ref().map_or(0, byte_len);
        self.record(IcebergIoOp::Read, path, bytes);
        result
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let inner = self.inner.reader(path).await?;
        Ok(Box::new(CountingFileRead {
            inner,
            counters: Arc::clone(&self.counters),
            class: classify_iceberg_path(path),
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.record(IcebergIoOp::Write, path, byte_len(&bs));
        self.inner.write(path, bs).await
    }

    async fn write_new(&self, path: &str, bs: Bytes) -> Result<()> {
        self.record(IcebergIoOp::Write, path, byte_len(&bs));
        self.inner.write_new(path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let inner = self.inner.writer(path).await?;
        Ok(Box::new(CountingFileWrite {
            inner,
            counters: Arc::clone(&self.counters),
            class: classify_iceberg_path(path),
        }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.record(IcebergIoOp::Delete, path, 0);
        self.inner.delete(path).await
    }

    fn delete_now(&self, path: &str) -> Option<Result<()>> {
        let deleted = self.inner.delete_now(path)?;
        self.record(IcebergIoOp::Delete, path, 0);
        Some(deleted)
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.record(IcebergIoOp::Delete, path, 0);
        self.inner.delete_prefix(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<FileInfo>> {
        self.record(IcebergIoOp::List, prefix, 0);
        self.inner.list(prefix).await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn typetag_name(&self) -> &'static str {
        "CountingStorage"
    }

    fn typetag_deserialize(&self) {}
}

struct CountingFileRead {
    inner: Box<dyn FileRead>,
    counters: Arc<IcebergIoCounters>,
    class: IcebergFileClass,
}

#[async_trait]
impl FileRead for CountingFileRead {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let result = self.inner.read(range).await;
        let (op, bytes) = match &result {
            Ok(returned) => (ranged_read_op(self.class, returned), byte_len(returned)),
            Err(_) => (IcebergIoOp::RangedRead, 0),
        };
        self.counters.record(op, self.class, 1, bytes);
        result
    }
}

struct CountingFileWrite {
    inner: Box<dyn FileWrite>,
    counters: Arc<IcebergIoCounters>,
    class: IcebergFileClass,
}

#[async_trait]
impl FileWrite for CountingFileWrite {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        self.counters
            .record(IcebergIoOp::Write, self.class, 0, byte_len(&bs));
        self.inner.write(bs).await
    }

    async fn close(&mut self) -> Result<()> {
        self.counters.record(IcebergIoOp::Write, self.class, 1, 0);
        self.inner.close().await
    }
}
