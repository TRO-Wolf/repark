use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::Int32Type;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent,
};
use repark_core::statement::{StatementTables, in_statement};
use repark_core::{ReparkSession, SqlDialect};
use repark_iceberg::catalog::EncryptionGuardCatalog;
use repark_spark::{SparkDialect, SparkExtension};
use tempfile::TempDir;
use tokio::sync::Notify;

#[derive(Debug, Default)]
struct Gate {
    reached: Notify,
    open: Notify,
}

#[derive(Debug)]
struct Holding {
    inner: Arc<dyn Catalog>,
    gate: Mutex<Option<Arc<Gate>>>,
}

impl Holding {
    fn hold_next_commit(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.gate.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&gate));
        gate
    }
}

#[async_trait]
impl Catalog for Holding {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        self.inner.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        self.inner.drop_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        let gate = self
            .gate
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(gate) = gate {
            gate.reached.notify_one();
            gate.open.notified().await;
        }
        self.inner.update_table(commit).await
    }
}

async fn spark_over_holding(warehouse: &TempDir) -> (ReparkSession, Arc<Holding>) {
    let root = warehouse.path().to_str().expect("utf-8 path").to_string();
    let raw = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "memory",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), root.clone())]),
        )
        .await
        .expect("memory catalog");
    let holding = Arc::new(Holding {
        inner: Arc::new(raw),
        gate: Mutex::new(None),
    });
    let dialect: Arc<dyn SqlDialect> = Arc::new(SparkDialect);
    let session = ReparkSession::builder()
        .with_extension(Arc::new(SparkExtension))
        .with_sql_dialect(dialect)
        .build()
        .expect("session");
    session
        .register_iceberg_catalog(
            "ice",
            EncryptionGuardCatalog::install(Arc::clone(&holding) as Arc<dyn Catalog>),
        )
        .await
        .expect("catalog");
    run(
        &session,
        &format!("CREATE NAMESPACE ice.ns LOCATION '{root}/ns'"),
    )
    .await;
    (session, holding)
}

async fn run(session: &ReparkSession, sql: &str) -> Vec<RecordBatch> {
    session
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn ids(batches: &[RecordBatch]) -> Vec<i32> {
    let mut found: Vec<i32> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .to_vec()
        })
        .collect();
    found.sort_unstable();
    found
}

#[tokio::test]
async fn a_read_after_its_commit_answers_it_while_a_statement_holds_the_older_table() {
    let warehouse = TempDir::new().expect("warehouse");
    let (session, holding) = spark_over_holding(&warehouse).await;
    run(
        &session,
        "CREATE TABLE ice.ns.t (id INT, s STRING) USING iceberg",
    )
    .await;
    run(&session, "INSERT INTO ice.ns.t VALUES (1, 'a')").await;
    let catalog = Arc::clone(
        session
            .catalogs_snapshot()
            .get("ice")
            .expect("the session's catalog"),
    );
    let ident = TableIdent::from_strs(["ns", "t"]).expect("ident");
    let gate = holding.hold_next_commit();
    let writer = session.clone();
    let commit = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime of its own")
            .block_on(run(&writer, "INSERT INTO ice.ns.t VALUES (2, 'b')"));
    });
    gate.reached.notified().await;
    let other = StatementTables::new();
    let older = in_statement(Arc::clone(&other), catalog.load_table(&ident))
        .await
        .expect("another statement loads the table while the commit is under way");
    gate.open.notify_one();
    commit.join().expect("the session's own commit");
    let read = session
        .sql("SELECT id FROM ice.ns.t")
        .await
        .expect("plan the read");
    let again = in_statement(other, catalog.load_table(&ident))
        .await
        .expect("the other statement's next load");
    assert_eq!(again.metadata_location(), older.metadata_location());
    let answered = read.collect().await.expect("the read");
    assert_eq!(ids(&answered), vec![1, 2]);
    assert_eq!(
        ids(&run(&session, "SELECT id FROM ice.ns.t").await),
        vec![1, 2]
    );
}
