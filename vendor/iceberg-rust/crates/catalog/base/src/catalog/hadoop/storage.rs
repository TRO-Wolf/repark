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

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use flate2::read::GzDecoder;
use repark_iceberg_error::{Error, Result};
use repark_iceberg_io::{
    FileInfo, FileMetadata, FileRead, FileWrite, InputFile, LocalFsStorageFactory, OutputFile,
    Storage, StorageConfig, StorageFactory,
};
use serde::{Deserialize, Serialize, Serializer};

use super::commit::{version_gap_at, version_of};
use super::layout::local_path;
use super::publish::{StagedFile, table_is_gone};
use super::versions::hadoop_metadata_names;

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];
const OPEN_ATTEMPTS: usize = 3;

#[derive(Debug, Clone)]
pub struct TableStorageFactory;

impl Serialize for TableStorageFactory {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_unit_struct("TableStorageFactory")
    }
}

impl StorageFactory for TableStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(TableStorage {
            files: LocalFsStorageFactory.build(config)?,
        }))
    }

    fn typetag_name(&self) -> &'static str {
        "TableStorageFactory"
    }

    fn typetag_deserialize(&self) {}
}

#[derive(Debug, Clone)]
struct TableStorage {
    files: Arc<dyn Storage>,
}

impl Serialize for TableStorage {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_unit_struct("TableStorage")
    }
}

#[derive(Deserialize)]
struct TableIdentity {
    #[serde(rename = "table-uuid")]
    uuid: Option<String>,
}

fn table_uuid(metadata: &[u8]) -> Result<Option<String>> {
    let identity: TableIdentity = if metadata.starts_with(&GZIP_MAGIC) {
        serde_json::from_reader(GzDecoder::new(metadata))?
    } else {
        serde_json::from_slice(metadata)?
    };
    Ok(identity.uuid)
}

fn later_than_missing(target: &Path, version: i32) -> Option<PathBuf> {
    let present = |version: i32| {
        hadoop_metadata_names(version)
            .iter()
            .map(|name| target.with_file_name(name))
            .find(|file| file.exists())
    };
    let later = present(version.checked_add(1)?)?;
    present(version).is_none().then_some(later)
}

pub fn staged_version_gap(location: &str) -> Option<Error> {
    let version = version_of(location).filter(|version| *version > 1)?;
    let target = local_path(location);
    later_than_missing(&target, version).map(|later| version_gap_at(&target, version, &later))
}

fn publish_next_version(target: &Path, version: i32, bytes: &[u8]) -> Result<()> {
    let staged = StagedFile::beside(target, bytes)?;
    let gap = later_than_missing(target, version);
    let base = hadoop_metadata_names(version - 1)
        .iter()
        .find_map(|name| fs::read(target.with_file_name(name)).ok());
    let follows = match base {
        Some(base) => {
            let base = table_uuid(&base)?;
            base.is_none() || base == table_uuid(bytes)?
        }
        None => false,
    };
    if !follows {
        return Err(table_is_gone(target));
    }
    if let Some(later) = gap {
        return Err(version_gap_at(target, version, &later));
    }
    staged.publish().map(|_| ())
}

#[async_trait]
impl Storage for TableStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.files.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.files.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.files.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.files.reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        for _ in 1..OPEN_ATTEMPTS {
            if self.files.write(path, bs.clone()).await.is_ok() {
                return Ok(());
            }
        }
        self.files.write(path, bs).await
    }

    async fn write_new(&self, path: &str, bs: Bytes) -> Result<()> {
        match version_of(path).filter(|version| *version > 1) {
            Some(version) => publish_next_version(&local_path(path), version, &bs),
            None => self.files.write_new(path, bs).await,
        }
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        for _ in 1..OPEN_ATTEMPTS {
            if let Ok(opened) = self.files.writer(path).await {
                return Ok(opened);
            }
        }
        self.files.writer(path).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.files.delete(path).await
    }

    fn delete_now(&self, path: &str) -> Option<Result<()>> {
        self.files.delete_now(path)
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.files.delete_prefix(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<FileInfo>> {
        self.files.list(prefix).await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn typetag_name(&self) -> &'static str {
        "TableStorage"
    }

    fn typetag_deserialize(&self) {}
}

#[cfg(test)]
mod tests {
    use repark_iceberg_error::ErrorKind;
    use tempfile::TempDir;

    use super::super::faulty_storage_tests::{Fault, Faults, FaultyFactory};
    use super::*;

    fn version_text(uuid: &str) -> String {
        format!(r#"{{"format-version":2,"table-uuid":"{uuid}","last-updated-ms":1766400000000}}"#)
    }

    #[test]
    fn a_next_version_is_not_written_into_a_gap_below_a_later_version() {
        let own = version_text("0f0e0d0c-0b0a-4908-8706-050403020100");
        let other = version_text("1f1e1d1c-1b1a-4918-8716-151413121110");
        let directory = TempDir::new().expect("directory");
        let metadata = directory.path().join("t/metadata");
        fs::create_dir_all(&metadata).expect("directory");
        let later = metadata.join("v3.metadata.json");
        let next = metadata.join("v2.metadata.json");
        fs::write(metadata.join("v1.metadata.json"), &own).expect("write");
        fs::write(&later, &own).expect("write");
        let refused = publish_next_version(&next, 2, own.as_bytes()).expect_err("a gap");
        assert_eq!(refused.kind(), ErrorKind::DataInvalid);
        assert!(!refused.retryable());
        for part in ["this commit would be lost", "v3.metadata.json exists"] {
            assert!(refused.message().contains(part), "{refused}");
        }
        let gone = publish_next_version(&next, 2, other.as_bytes()).expect_err("another table");
        assert_eq!(gone.kind(), ErrorKind::TableNotFound);
        assert_eq!(fs::read_dir(&metadata).expect("list").count(), 2);
        fs::remove_file(&later).expect("remove");
        publish_next_version(&next, 2, own.as_bytes()).expect("the next version");
        fs::write(&later, &own).expect("write");
        let taken = publish_next_version(&next, 2, own.as_bytes()).expect_err("a taken name");
        assert_eq!(taken.kind(), ErrorKind::PreconditionFailed);
        assert_eq!(fs::read_dir(&metadata).expect("list").count(), 3);
    }

    #[tokio::test]
    async fn a_file_whose_directory_went_away_once_is_opened_at_the_next_try() {
        let directory = TempDir::new().expect("directory");
        let faults = Faults::default();
        let storage = TableStorage {
            files: FaultyFactory(faults.clone())
                .build(&StorageConfig::default())
                .expect("storage"),
        };
        let path = directory.path().join("t/data/row.parquet");
        let path = path.to_str().expect("utf-8");
        faults.arm(0, Fault::FailWrite);
        storage.write(path, "rows".into()).await.expect("written");
        assert_eq!(faults.disarm().as_deref(), Some(path));
        assert_eq!(storage.read(path).await.expect("read"), "rows");
        faults.arm(0, Fault::FailWrite);
        drop(storage.writer(path).await.expect("opened"));
        assert_eq!(faults.disarm().as_deref(), Some(path));
        let blocked = directory.path().join("file");
        fs::write(&blocked, "a file").expect("file");
        let below = blocked.join("row.parquet");
        assert!(
            storage
                .writer(below.to_str().expect("utf-8"))
                .await
                .is_err()
        );
    }
}
