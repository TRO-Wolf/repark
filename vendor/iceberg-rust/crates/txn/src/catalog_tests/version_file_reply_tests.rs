use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use repark_iceberg_catalog::catalog::memory::{
    MEMORY_CATALOG_METADATA_NAMING, MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder,
};
use repark_iceberg_catalog::catalog::{Catalog, CatalogBuilder};
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::catalog::{NamespaceIdent, TableCreation, TableIdent};
use repark_iceberg_format::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Schema, Struct,
    Type,
};
use repark_iceberg_io::{
    FileInfo, FileMetadata, FileRead, FileWrite, InputFile, MemoryStorage, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use repark_iceberg_scan::table::Table;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::transaction::{ApplyTransactionAction, Transaction};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    RefusedAfterLanding,
    RefusedAndUnreadable,
    LostToAnotherCommit,
    TimedOutAfterLanding,
    HeldAfterLanding,
}

#[derive(Debug, Default)]
struct Script {
    reply: Mutex<Option<Reply>>,
    unreadable: Mutex<Option<String>>,
    landed: Notify,
    release: Notify,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ScriptedStore {
    #[serde(skip, default = "memory_storage")]
    inner: Arc<dyn Storage>,
    #[serde(skip)]
    script: Arc<Script>,
}

fn memory_storage() -> Arc<dyn Storage> {
    Arc::new(MemoryStorage::default())
}

#[typetag::serde]
impl StorageFactory for ScriptedStore {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for ScriptedStore {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        if self.script.unreadable.lock().expect("script").as_deref() == Some(path) {
            return Err(Error::new(ErrorKind::Unexpected, "the store is away"));
        }
        self.inner.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.inner.reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.inner.write(path, bs).await
    }

    async fn write_new(&self, path: &str, bs: Bytes) -> Result<()> {
        let reply = self.script.reply.lock().expect("script").take();
        if reply == Some(Reply::LostToAnotherCommit) {
            self.inner.write_new(path, Bytes::from("{}")).await?;
        }
        self.inner.write_new(path, bs).await?;
        match reply {
            Some(Reply::RefusedAfterLanding) => Err(refused(path)),
            Some(Reply::RefusedAndUnreadable) => {
                *self.script.unreadable.lock().expect("script") = Some(path.to_string());
                Err(refused(path))
            }
            Some(Reply::TimedOutAfterLanding) => {
                Err(Error::new(ErrorKind::Unexpected, "the put timed out"))
            }
            Some(Reply::HeldAfterLanding) => {
                self.script.landed.notify_one();
                self.script.release.notified().await;
                Ok(())
            }
            Some(Reply::LostToAnotherCommit) | None => Ok(()),
        }
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        self.inner.writer(path).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.inner.delete(path).await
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
}

fn refused(path: &str) -> Error {
    Error::new(
        ErrorKind::PreconditionFailed,
        format!("Cannot create {path}: file already exists"),
    )
}

fn ident() -> TableIdent {
    TableIdent::new(NamespaceIdent::new("ns".to_string()), "t".to_string())
}

struct Fixture {
    catalog: Arc<MemoryCatalog>,
    script: Arc<Script>,
}

async fn fixture() -> Fixture {
    let script = Arc::new(Script::default());
    let store = ScriptedStore {
        inner: memory_storage(),
        script: Arc::clone(&script),
    };
    let properties = HashMap::from([
        (
            MEMORY_CATALOG_WAREHOUSE.to_string(),
            "memory:///warehouse".to_string(),
        ),
        (
            MEMORY_CATALOG_METADATA_NAMING.to_string(),
            "hadoop".to_string(),
        ),
    ]);
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(store))
        .load("memory", properties)
        .await
        .expect("catalog");
    catalog
        .create_namespace(ident().namespace(), HashMap::new())
        .await
        .expect("namespace");
    let fixture = Fixture {
        catalog: Arc::new(catalog),
        script,
    };
    fixture.create_table().await;
    fixture
}

impl Fixture {
    async fn create_table(&self) {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema");
        let properties = [
            ("commit.retry.num-retries", "1"),
            ("commit.retry.min-wait-ms", "1"),
            ("commit.retry.max-wait-ms", "1"),
            ("commit.status-check.num-retries", "0"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()));
        let creation = TableCreation::builder()
            .name(ident().name().to_string())
            .schema(schema)
            .properties(HashMap::from(properties))
            .build();
        self.catalog
            .create_table(ident().namespace(), creation)
            .await
            .expect("table");
    }

    fn arm(&self, reply: Reply) {
        *self.script.reply.lock().expect("script") = Some(reply);
    }

    async fn table(&self) -> Table {
        self.catalog.load_table(&ident()).await.expect("load")
    }
}

const DATA_FILE: &str = "memory:///warehouse/ns/t/data/a.parquet";

async fn append(catalog: Arc<MemoryCatalog>, table: Table) -> Result<Table> {
    let (table, attempt) = table.begin_write()?;
    let outcome = async {
        table
            .file_io()
            .new_output(DATA_FILE)?
            .write(Bytes::from("rows"))
            .await?;
        let file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(DATA_FILE.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(4)
            .record_count(1)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .map_err(|error| Error::new(ErrorKind::DataInvalid, error.to_string()))?;
        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![file]);
        action.apply(tx)?.commit(catalog.as_ref()).await
    }
    .await;
    attempt.finish(outcome).await
}

async fn data_file_is_there(table: &Table) -> bool {
    table.file_io().exists(DATA_FILE).await.expect("exists")
}

#[tokio::test]
async fn a_version_file_whose_reply_was_lost_is_this_commit() {
    let fixture = fixture().await;
    let table = fixture.table().await;
    fixture.arm(Reply::RefusedAfterLanding);
    let committed = append(Arc::clone(&fixture.catalog), table)
        .await
        .expect("the version file holds this commit");
    let location = committed.metadata_location().expect("location").to_string();
    assert!(location.ends_with("/v2.metadata.json"), "{location}");
    let loaded = fixture.table().await;
    assert_eq!(loaded.metadata_location(), Some(location.as_str()));
    assert_eq!(loaded.metadata().snapshots().count(), 1);
    assert!(data_file_is_there(&loaded).await);
}

#[tokio::test]
async fn the_version_file_of_another_commit_is_a_conflict() {
    let fixture = fixture().await;
    let table = fixture.table().await;
    fixture.arm(Reply::LostToAnotherCommit);
    let error = append(Arc::clone(&fixture.catalog), table.clone())
        .await
        .expect_err("another commit holds the version");
    assert_eq!(error.kind(), ErrorKind::CatalogCommitConflicts, "{error}");
    assert!(!data_file_is_there(&table).await);
}

#[tokio::test]
async fn a_version_file_that_cannot_be_read_back_leaves_the_outcome_unknown() {
    let fixture = fixture().await;
    let table = fixture.table().await;
    fixture.arm(Reply::RefusedAndUnreadable);
    let error = append(Arc::clone(&fixture.catalog), table.clone())
        .await
        .expect_err("nobody can tell");
    assert_eq!(error.kind(), ErrorKind::CommitStateUnknown, "{error}");
    assert!(data_file_is_there(&table).await);
}

#[tokio::test]
async fn a_put_that_times_out_after_it_landed_keeps_the_files() {
    let fixture = fixture().await;
    let table = fixture.table().await;
    fixture.arm(Reply::TimedOutAfterLanding);
    let error = append(Arc::clone(&fixture.catalog), table.clone())
        .await
        .expect_err("the reply is an error");
    assert_eq!(error.kind(), ErrorKind::Unexpected, "{error}");
    assert!(data_file_is_there(&table).await);
}

#[tokio::test]
async fn a_version_file_in_place_is_no_conflict_when_the_pointer_moved() {
    let fixture = fixture().await;
    let table = fixture.table().await;
    let tx = Transaction::new(&table);
    let action = tx.update_table_properties().set("k".into(), "v".into());
    let second_version = action.apply(tx).expect("property");
    let table = second_version
        .commit(fixture.catalog.as_ref())
        .await
        .expect("second version");
    fixture.arm(Reply::HeldAfterLanding);
    let statement = tokio::spawn(append(Arc::clone(&fixture.catalog), table.clone()));
    fixture.script.landed.notified().await;
    fixture.catalog.drop_table(&ident()).await.expect("drop");
    fixture.create_table().await;
    fixture.script.release.notify_one();
    let error = statement
        .await
        .expect("task")
        .expect_err("the table was replaced");
    assert_eq!(error.kind(), ErrorKind::CommitStateUnknown, "{error}");
    assert!(data_file_is_there(&table).await);
}
