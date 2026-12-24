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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_io::{
    FileInfo, FileMetadata, FileRead, FileWrite, InputFile, LocalFsStorageFactory, OutputFile,
    Storage, StorageConfig, StorageFactory,
};
use serde::{Serialize, Serializer};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    FailRead,
    FailWrite,
    HangWrite,
}

#[derive(Debug, Default)]
struct Script {
    armed: Option<(usize, Fault)>,
    seen: usize,
    hit: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Faults {
    script: Arc<Mutex<Script>>,
    hung: Arc<Notify>,
    released: Arc<Notify>,
    open_writers: Arc<AtomicUsize>,
}

impl Faults {
    pub(crate) fn arm(&self, call: usize, fault: Fault) {
        *self.script.lock().expect("script") = Script {
            armed: Some((call, fault)),
            ..Script::default()
        };
    }

    pub(crate) fn disarm(&self) -> Option<String> {
        let hit = std::mem::take(&mut *self.script.lock().expect("script")).hit;
        self.released.notify_waiters();
        hit
    }

    pub(crate) fn open_writers(&self) -> usize {
        self.open_writers.load(Ordering::SeqCst)
    }

    pub(crate) async fn hung(&self) {
        self.hung.notified().await;
    }

    async fn call(&self, path: &str, reads: bool) -> Result<()> {
        let fault = {
            let mut script = self.script.lock().expect("script");
            let armed = script
                .armed
                .filter(|(_, fault)| (*fault == Fault::FailRead) == reads);
            let Some((call, fault)) = armed else {
                return Ok(());
            };
            script.seen += 1;
            if script.seen != call + 1 {
                return Ok(());
            }
            script.hit = Some(path.to_string());
            fault
        };
        if fault == Fault::HangWrite {
            let released = self.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            self.hung.notify_one();
            released.await;
        }
        Err(Error::new(
            ErrorKind::Unexpected,
            format!("the storage failed at {path}"),
        ))
    }
}

#[derive(Debug)]
pub(crate) struct FaultyFactory(pub(crate) Faults);

impl Serialize for FaultyFactory {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_unit()
    }
}

impl StorageFactory for FaultyFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(FaultyStorage {
            inner: LocalFsStorageFactory.build(config)?,
            faults: self.0.clone(),
        }))
    }

    fn typetag_name(&self) -> &'static str {
        "FaultyFactory"
    }

    fn typetag_deserialize(&self) {}
}

#[derive(Clone, Debug)]
struct FaultyStorage {
    inner: Arc<dyn Storage>,
    faults: Faults,
}

impl Serialize for FaultyStorage {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_unit()
    }
}

struct FaultyRead {
    inner: Box<dyn FileRead>,
    path: String,
    faults: Faults,
}

#[async_trait]
impl FileRead for FaultyRead {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        self.faults.call(&self.path, true).await?;
        self.inner.read(range).await
    }
}

struct FaultyWrite {
    inner: Box<dyn FileWrite>,
    path: String,
    faults: Faults,
}

impl Drop for FaultyWrite {
    fn drop(&mut self) {
        self.faults.open_writers.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl FileWrite for FaultyWrite {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        self.faults.call(&self.path, false).await?;
        self.inner.write(bs).await
    }

    async fn close(&mut self) -> Result<()> {
        self.faults.call(&self.path, false).await?;
        self.inner.close().await?;
        self.faults.call(&self.path, false).await
    }
}

#[async_trait]
impl Storage for FaultyStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.faults.call(path, true).await?;
        self.inner.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        Ok(Box::new(FaultyRead {
            inner: self.inner.reader(path).await?,
            path: path.to_string(),
            faults: self.faults.clone(),
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.faults.call(path, false).await?;
        self.inner.write(path, bs).await?;
        self.faults.call(path, false).await
    }

    async fn write_new(&self, path: &str, bs: Bytes) -> Result<()> {
        self.faults.call(path, false).await?;
        self.inner.write_new(path, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        self.faults.call(path, false).await?;
        let inner = self.inner.writer(path).await?;
        self.faults.open_writers.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(FaultyWrite {
            inner,
            path: path.to_string(),
            faults: self.faults.clone(),
        }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.inner.delete(path).await
    }

    fn delete_now(&self, path: &str) -> Option<Result<()>> {
        self.inner.delete_now(path)
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.inner.delete_prefix(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<FileInfo>> {
        self.inner.list(prefix).await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn typetag_name(&self) -> &'static str {
        "FaultyStorage"
    }

    fn typetag_deserialize(&self) {}
}
