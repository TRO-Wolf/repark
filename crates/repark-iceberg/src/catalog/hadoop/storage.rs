use std::fs;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use flate2::read::GzDecoder;
use iceberg::Result;
use iceberg::io::{
    FileInfo, FileMetadata, FileRead, FileWrite, InputFile, LocalFsStorageFactory, OutputFile,
    Storage, StorageConfig, StorageFactory,
};
use serde::{Deserialize, Serialize, Serializer};

use super::commit::version_of;
use super::layout::local_path;
use super::publish::{StagedFile, table_is_gone};
use super::versions::hadoop_metadata_names;

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];

#[derive(Debug, Clone)]
pub(crate) struct TableStorageFactory;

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

fn publish_next_version(target: &Path, version: i32, bytes: &[u8]) -> Result<()> {
    let staged = StagedFile::beside(target, bytes)?;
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
        self.files.write(path, bs).await
    }

    async fn write_new(&self, path: &str, bs: Bytes) -> Result<()> {
        match version_of(path).filter(|version| *version > 1) {
            Some(version) => publish_next_version(&local_path(path), version, &bs),
            None => self.files.write_new(path, bs).await,
        }
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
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
