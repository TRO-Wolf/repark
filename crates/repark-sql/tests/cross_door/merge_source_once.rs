use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use datafusion::arrow::array::{AsArray, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::datasource::MemTable;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::memory::MemoryStream;
use datafusion::physical_plan::streaming::PartitionStream;
use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use iceberg::table::Table;
use iceberg::{Catalog, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent};
use repark_core::{ReparkSession, SqlDialect};
use repark_iceberg::catalog::EncryptionGuardCatalog;
use repark_spark::{SparkDialect, SparkExtension};
use repark_sql::AnsiDialect;
use tempfile::TempDir;

pub(super) type Row = (i32, String, String);

pub(super) const COW: &str = "copy-on-write";
pub(super) const MOR: &str = "merge-on-read";
const SNAPSHOTS: usize = 12;
const SPILL_POOL: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Door {
    Spark,
    Native,
}

impl Door {
    fn session(self) -> ReparkSession {
        self.built(ReparkSession::builder())
    }

    fn bounded_session(self, spill: &Path) -> ReparkSession {
        self.built(
            ReparkSession::builder()
                .memory_limit_bytes(SPILL_POOL)
                .target_partitions(2)
                .config(
                    "datafusion.runtime.temp_directory",
                    spill.to_str().expect("path"),
                )
                .config("repark.merge.max-source-fraction", "0.000001")
                .config(
                    "datafusion.execution.sort_spill_reservation_bytes",
                    "1048576",
                ),
        )
    }

    fn built(self, builder: repark_core::ReparkSessionBuilder) -> ReparkSession {
        let builder = match self {
            Self::Spark => builder
                .with_extension(Arc::new(SparkExtension))
                .with_sql_dialect(Arc::new(SparkDialect) as Arc<dyn SqlDialect>),
            Self::Native => builder.with_sql_dialect(Arc::new(AnsiDialect) as Arc<dyn SqlDialect>),
        };
        builder.build().expect("session")
    }

    fn text(self) -> &'static str {
        match self {
            Self::Spark => "STRING",
            Self::Native => "VARCHAR",
        }
    }

    fn namespace_sql(self) -> &'static str {
        match self {
            Self::Spark => "CREATE NAMESPACE IF NOT EXISTS ice.ns",
            Self::Native => "CREATE SCHEMA IF NOT EXISTS ice.ns",
        }
    }
}

pub(super) async fn run(session: &ReparkSession, sql: &str) -> Result<Vec<RecordBatch>, String> {
    match session.sql(sql).await {
        Ok(frame) => frame.collect().await.map_err(|error| error.to_string()),
        Err(error) => Err(error.to_string()),
    }
}

pub(super) async fn door(door: Door, warehouse: &TempDir) -> ReparkSession {
    prepared(door.session(), door, warehouse).await
}

async fn prepared(session: ReparkSession, door: Door, warehouse: &TempDir) -> ReparkSession {
    session
        .register_memory_catalog("ice", warehouse.path().to_str().expect("path"))
        .await
        .expect("catalog");
    run(&session, door.namespace_sql())
        .await
        .expect("namespace");
    session
}

fn text_column(batch: &RecordBatch, index: usize) -> StringArray {
    let column = cast(batch.column(index), &DataType::Utf8).expect("text");
    column.as_string::<i32>().clone()
}

pub(super) async fn rows(session: &ReparkSession, table: &str, names: [&str; 3]) -> Vec<Row> {
    let [id, first, second] = names;
    let batches = run(
        session,
        &format!("SELECT {id}, {first}, {second} FROM {table}"),
    )
    .await
    .unwrap_or_else(|error| panic!("read {table}: {error}"));
    let mut found = Vec::new();
    for batch in &batches {
        let ids = cast(batch.column(0), &DataType::Int32).expect("ids");
        let ids = ids.as_primitive::<Int32Type>();
        let (first, second) = (text_column(batch, 1), text_column(batch, 2));
        for row in 0..batch.num_rows() {
            found.push((
                ids.value(row),
                first.value(row).to_string(),
                second.value(row).to_string(),
            ));
        }
    }
    found.sort();
    found
}

fn arrow_schema(names: [&str; 3]) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(names[0], DataType::Int32, true),
        Field::new(names[1], DataType::Utf8, true),
        Field::new(names[2], DataType::Utf8, true),
    ]))
}

pub(super) fn batch_of(names: [&str; 3], rows: &[Row]) -> RecordBatch {
    RecordBatch::try_new(
        arrow_schema(names),
        vec![
            Arc::new(Int32Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.1.clone()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.2.clone()).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("batch")
}

pub(super) async fn create_target(
    session: &ReparkSession,
    name: &str,
    mode: &str,
    names: [&str; 3],
    rows: &[Row],
) {
    let catalogs = session.catalogs_snapshot();
    let catalog = catalogs.get("ice").expect("the ice catalog");
    let namespace = NamespaceIdent::new("ns".to_string());
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            NestedField::optional(1, names[0], Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, names[1], Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, names[2], Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema");
    let properties: HashMap<String, String> =
        ["write.merge.mode", "write.update.mode", "write.delete.mode"]
            .into_iter()
            .map(|key| (key.to_string(), mode.to_string()))
            .collect();
    let creation = TableCreation::builder()
        .name(name.to_string())
        .schema(schema)
        .format_version(FormatVersion::V2)
        .properties(properties)
        .build();
    catalog
        .create_table(&namespace, creation)
        .await
        .expect("create target");
    repark_iceberg::append(
        catalog,
        &TableIdent::new(namespace, name.to_string()),
        vec![batch_of(names, rows)],
    )
    .await
    .expect("seed target");
}

fn target_rows() -> Vec<Row> {
    (1..=10)
        .map(|id| (id, format!("k{id}"), format!("t{id}")))
        .collect()
}

fn shifted(execution: usize) -> Vec<Row> {
    let extra = i32::try_from(execution).expect("execution") * 100;
    (5..=14)
        .chain(extra + 1..=extra + 3)
        .map(|id| (id, format!("k{id}"), format!("u{execution}-{id}")))
        .collect()
}

#[derive(Debug)]
struct Shifting {
    schema: SchemaRef,
    executions: Arc<AtomicUsize>,
}

impl PartitionStream for Shifting {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let execution = self.executions.fetch_add(1, Ordering::SeqCst) + 1;
        let batch = batch_of(["id", "k", "s"], &shifted(execution));
        Box::pin(
            MemoryStream::try_new(vec![batch], Arc::clone(&self.schema), None)
                .expect("memory stream"),
        )
    }
}

fn register_shifting(session: &ReparkSession, name: &str) -> Arc<AtomicUsize> {
    let executions = Arc::new(AtomicUsize::new(0));
    let schema = arrow_schema(["id", "k", "s"]);
    let partition = Shifting {
        schema: Arc::clone(&schema),
        executions: Arc::clone(&executions),
    };
    let table = StreamingTable::try_new(schema, vec![Arc::new(partition)]).expect("source");
    session
        .context()
        .register_table(name, Arc::new(table))
        .expect("register source");
    executions
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Shape {
    Update,
    Delete,
    Insert,
    Upsert,
    Conditional,
    TwoInserts,
    UpsertDeleteBySource,
    UpdateBySource,
    Star,
    StringKey,
}

const SHAPES: [Shape; 10] = [
    Shape::Update,
    Shape::Delete,
    Shape::Insert,
    Shape::Upsert,
    Shape::Conditional,
    Shape::TwoInserts,
    Shape::UpsertDeleteBySource,
    Shape::UpdateBySource,
    Shape::Star,
    Shape::StringKey,
];

const UPDATE: &str = "WHEN MATCHED THEN UPDATE SET s = u.s";
const INSERT: &str = "WHEN NOT MATCHED THEN INSERT (id, k, s) VALUES (u.id, u.k, u.s)";

impl Shape {
    fn admitted(self, door: Door) -> bool {
        !(door == Door::Native && self == Self::Star)
    }

    fn statement(self, target: &str, source: &str) -> String {
        let on = match self {
            Self::StringKey => "t.k = u.k",
            _ => "t.id = u.id",
        };
        let clauses = match self {
            Self::Update => UPDATE.to_string(),
            Self::Delete => "WHEN MATCHED THEN DELETE".to_string(),
            Self::Insert => INSERT.to_string(),
            Self::Upsert | Self::StringKey => format!("{UPDATE} {INSERT}"),
            Self::Conditional => "WHEN MATCHED AND u.id % 2 = 0 THEN UPDATE SET s = u.s \
                                  WHEN NOT MATCHED AND u.id % 2 = 1 THEN INSERT (id, k, s) \
                                  VALUES (u.id, u.k, u.s)"
                .to_string(),
            Self::TwoInserts => format!(
                "{UPDATE} WHEN NOT MATCHED AND u.id % 2 = 0 THEN INSERT (id, k, s) \
                 VALUES (u.id, u.k, concat('even-', u.s)) {INSERT}"
            ),
            Self::UpsertDeleteBySource => {
                format!("{UPDATE} {INSERT} WHEN NOT MATCHED BY SOURCE THEN DELETE")
            }
            Self::UpdateBySource => {
                "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET s = 'gone'".to_string()
            }
            Self::Star => {
                "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *".to_string()
            }
        };
        format!("MERGE INTO {target} t USING {source} u ON {on} {clauses}")
    }

    pub(super) fn expected(self, target: &[Row], source: &[Row]) -> Vec<Row> {
        let held: BTreeSet<i32> = target.iter().map(|row| row.0).collect();
        let by_id = |id: i32| source.iter().find(|row| row.0 == id);
        let updated = |row: &Row| match by_id(row.0) {
            Some(found) => (row.0, row.1.clone(), found.2.clone()),
            None => row.clone(),
        };
        let fresh: Vec<Row> = source
            .iter()
            .filter(|row| !held.contains(&row.0))
            .cloned()
            .collect();
        let mut rows: Vec<Row> = match self {
            Self::Update => target.iter().map(updated).collect(),
            Self::Delete => target
                .iter()
                .filter(|row| by_id(row.0).is_none())
                .cloned()
                .collect(),
            Self::Insert => target.iter().cloned().chain(fresh).collect(),
            Self::Upsert | Self::Star | Self::StringKey => {
                target.iter().map(updated).chain(fresh).collect()
            }
            Self::Conditional => target
                .iter()
                .map(|row| {
                    if row.0 % 2 == 0 {
                        updated(row)
                    } else {
                        row.clone()
                    }
                })
                .chain(fresh.into_iter().filter(|row| row.0 % 2 == 1))
                .collect(),
            Self::TwoInserts => target
                .iter()
                .map(updated)
                .chain(fresh.into_iter().map(|row| {
                    if row.0 % 2 == 0 {
                        (row.0, row.1, format!("even-{}", row.2))
                    } else {
                        row
                    }
                }))
                .collect(),
            Self::UpsertDeleteBySource => target
                .iter()
                .filter(|row| by_id(row.0).is_some())
                .map(updated)
                .chain(fresh)
                .collect(),
            Self::UpdateBySource => target
                .iter()
                .map(|row| match by_id(row.0) {
                    Some(_) => row.clone(),
                    None => (row.0, row.1.clone(), "gone".to_string()),
                })
                .collect(),
        };
        rows.sort();
        rows
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_merge_shape_evaluates_its_source_once_on_both_doors_and_both_modes() {
    let mut failures = Vec::new();
    let mut cells = 0;
    for door_kind in [Door::Spark, Door::Native] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = door(door_kind, &warehouse).await;
        for mode in [COW, MOR] {
            for shape in SHAPES.into_iter().filter(|shape| shape.admitted(door_kind)) {
                let name = format!("t_{}_{:?}", mode.replace('-', "_"), shape).to_lowercase();
                let source = format!("src_{name}");
                create_target(&session, &name, mode, ["id", "k", "s"], &target_rows()).await;
                let executions = register_shifting(&session, &source);
                let statement = shape.statement(&format!("ice.ns.{name}"), &source);
                cells += 1;
                if let Err(error) = run(&session, &statement).await {
                    failures.push(format!("{door_kind:?} {mode} {shape:?}: {error}"));
                    continue;
                }
                let evaluated = executions.load(Ordering::SeqCst);
                if evaluated != 1 {
                    failures.push(format!(
                        "{door_kind:?} {mode} {shape:?}: the source ran {evaluated} times"
                    ));
                }
                let stored = rows(&session, &format!("ice.ns.{name}"), ["id", "k", "s"]).await;
                let wanted = shape.expected(&target_rows(), &shifted(1));
                if stored != wanted {
                    failures.push(format!(
                        "{door_kind:?} {mode} {shape:?}: stored {stored:?}, wanted {wanted:?}"
                    ));
                }
            }
        }
    }
    assert_eq!(cells, 38);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_merge_reads_one_clock_in_the_source_and_in_every_assignment() {
    let mut failures = Vec::new();
    for door_kind in [Door::Spark, Door::Native] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = door(door_kind, &warehouse).await;
        let text = door_kind.text();
        for mode in [COW, MOR] {
            let name = format!("c_{}", mode.replace('-', "_"));
            let old: Vec<Row> = (1..=10)
                .map(|id| (id, "old".to_string(), "old".to_string()))
                .collect();
            create_target(&session, &name, mode, ["id", "ts", "src"], &old).await;
            let shifting = format!("src_{name}");
            let executions = register_shifting(&session, &shifting);
            let statement = format!(
                "MERGE INTO ice.ns.{name} t USING (SELECT id, CAST(current_timestamp() AS {text}) \
                 AS at FROM {shifting}) u ON t.id = u.id \
                 WHEN MATCHED THEN UPDATE SET ts = CAST(current_timestamp() AS {text}), src = u.at \
                 WHEN NOT MATCHED THEN INSERT (id, ts, src) \
                 VALUES (u.id, CAST(current_timestamp() AS {text}), u.at)"
            );
            if let Err(error) = run(&session, &statement).await {
                failures.push(format!("{door_kind:?} {mode}: {error}"));
                continue;
            }
            let stored = rows(&session, &format!("ice.ns.{name}"), ["id", "ts", "src"]).await;
            let touched: BTreeSet<i32> = shifted(1).iter().map(|row| row.0).collect();
            let mut clocks = BTreeSet::new();
            for (id, ts, src) in &stored {
                if touched.contains(id) {
                    clocks.insert(ts.clone());
                    clocks.insert(src.clone());
                } else if (ts.as_str(), src.as_str()) != ("old", "old") {
                    failures.push(format!("{door_kind:?} {mode}: row {id} changed"));
                }
            }
            if clocks.len() != 1 || clocks.contains("old") {
                failures.push(format!(
                    "{door_kind:?} {mode}: {} clock values {clocks:?}",
                    clocks.len()
                ));
            }
            if stored.len() != 10 + 7 {
                failures.push(format!("{door_kind:?} {mode}: {} rows", stored.len()));
            }
            if executions.load(Ordering::SeqCst) != 1 {
                failures.push(format!(
                    "{door_kind:?} {mode}: the source ran more than once"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[derive(Debug)]
struct Advancing {
    inner: Arc<dyn Catalog>,
    ident: TableIdent,
    states: Vec<Table>,
    loads: AtomicUsize,
}

#[async_trait]
impl Catalog for Advancing {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        if *table != self.ident {
            return self.inner.load_table(table).await;
        }
        let turn = self.loads.fetch_add(1, Ordering::SeqCst);
        Ok(self.states[turn.min(self.states.len() - 1)].clone())
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.inner.update_table(commit).await
    }
}

fn take_away_spill_folders(root: &Path) {
    let mut taken = 0;
    for entry in std::fs::read_dir(root).expect("spill root") {
        std::fs::remove_dir_all(entry.expect("spill entry").path()).expect("spill folder");
        taken += 1;
    }
    assert!(taken > 0, "the session made no spill folder to take away");
}

fn snapshot_rows(state: usize) -> Vec<Row> {
    let letter = char::from(b'a' + u8::try_from(state).expect("state"));
    let last = 14 + i32::try_from(state).expect("state");
    (5..=last)
        .map(|id| (id, format!("k{id}"), format!("{letter}{id}")))
        .collect()
}

async fn advancing_states(warehouse: &TempDir) -> (Arc<dyn Catalog>, Vec<Table>) {
    let inner = repark_iceberg::memory_catalog(warehouse.path().to_str().expect("path"))
        .await
        .expect("source catalog");
    let session = Door::Spark.session();
    session
        .register_iceberg_catalog("raw", Arc::clone(&inner))
        .await
        .expect("raw catalog");
    let location = warehouse.path().join("ns");
    for setup in [
        format!(
            "CREATE NAMESPACE raw.ns LOCATION '{}'",
            location.to_str().expect("path")
        ),
        "CREATE TABLE raw.ns.src (id INT, k STRING, s STRING) USING iceberg".to_string(),
    ] {
        run(&session, &setup).await.expect(&setup);
    }
    let ident = TableIdent::new(NamespaceIdent::new("ns".to_string()), "src".to_string());
    let mut states = Vec::new();
    for state in 0..SNAPSHOTS {
        let values: Vec<String> = snapshot_rows(state)
            .iter()
            .map(|(id, k, s)| format!("({id}, '{k}', '{s}')"))
            .collect();
        let overwrite = format!("INSERT OVERWRITE raw.ns.src VALUES {}", values.join(", "));
        run(&session, &overwrite).await.expect("overwrite source");
        states.push(inner.load_table(&ident).await.expect("load source"));
    }
    (inner, states)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unheld_iceberg_source_reads_one_snapshot_in_every_pass() {
    let source_warehouse = TempDir::new().expect("source warehouse");
    let (inner, states) = advancing_states(&source_warehouse).await;
    let ident = TableIdent::new(NamespaceIdent::new("ns".to_string()), "src".to_string());
    let consistent: Vec<Vec<Row>> = (0..SNAPSHOTS)
        .map(|state| Shape::Upsert.expected(&target_rows(), &snapshot_rows(state)))
        .collect();
    let mut failures = Vec::new();
    for door_kind in [Door::Spark, Door::Native] {
        for mode in [COW, MOR] {
            let warehouse = TempDir::new().expect("warehouse");
            let spill = TempDir::new().expect("spill folder");
            let session = prepared(
                door_kind.bounded_session(spill.path()),
                door_kind,
                &warehouse,
            )
            .await;
            take_away_spill_folders(spill.path());
            let advancing = Arc::new(Advancing {
                inner: Arc::clone(&inner),
                ident: ident.clone(),
                states: states.clone(),
                loads: AtomicUsize::new(0),
            });
            let guarded =
                EncryptionGuardCatalog::install(Arc::clone(&advancing) as Arc<dyn Catalog>);
            session
                .register_iceberg_catalog("alt", guarded)
                .await
                .expect("advancing catalog");
            create_target(&session, "t", mode, ["id", "k", "s"], &target_rows()).await;
            let statement = Shape::Upsert.statement("ice.ns.t", "alt.ns.src");
            if let Err(error) = run(&session, &statement).await {
                failures.push(format!(
                    "{door_kind:?} {mode}: the MERGE failed where only a held source spills: {error}"
                ));
                continue;
            }
            let stored = rows(&session, "ice.ns.t", ["id", "k", "s"]).await;
            if !consistent.contains(&stored) {
                failures.push(format!(
                    "{door_kind:?} {mode}: the passes read more than one snapshot: {stored:?}"
                ));
            }
            if advancing.loads.load(Ordering::SeqCst) == 0 {
                failures.push(format!("{door_kind:?} {mode}: the source was never loaded"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Inner {
    Sql,
    Frame,
}

async fn inner_view(session: &ReparkSession, inner: Inner, body: &str) {
    match inner {
        Inner::Sql => {
            let statement = format!("CREATE OR REPLACE TEMP VIEW r_in AS {body}");
            run(session, &statement).await.expect(&statement);
        }
        Inner::Frame => {
            let frame = session.sql(body).await.expect(body);
            session
                .create_or_replace_temp_view_from("r_in", &frame)
                .expect("frame view");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_temp_view_over_an_inner_view_replaced_after_it_was_made_reads_its_source_once() {
    let mut failures = Vec::new();
    for inner in [Inner::Sql, Inner::Frame] {
        for mode in [COW, MOR] {
            let warehouse = TempDir::new().expect("warehouse");
            let session = door(Door::Spark, &warehouse).await;
            let name = format!("r_{inner:?}_{}", mode.replace('-', "_")).to_lowercase();
            create_target(&session, &name, mode, ["id", "k", "s"], &target_rows()).await;
            let still = MemTable::try_new(
                arrow_schema(["id", "k", "s"]),
                vec![vec![batch_of(["id", "k", "s"], &shifted(0))]],
            )
            .expect("memory table");
            session
                .context()
                .register_table("still", Arc::new(still))
                .expect("register the memory table");
            let executions = register_shifting(&session, "moving");
            inner_view(&session, inner, "SELECT * FROM still").await;
            run(
                &session,
                "CREATE OR REPLACE TEMP VIEW r_out AS SELECT * FROM r_in",
            )
            .await
            .expect("outer view");
            inner_view(&session, inner, "SELECT * FROM moving").await;
            let statement = Shape::Upsert.statement(&format!("ice.ns.{name}"), "r_out");
            if let Err(error) = run(&session, &statement).await {
                failures.push(format!("{inner:?} {mode}: {error}"));
                continue;
            }
            let evaluated = executions.load(Ordering::SeqCst);
            if evaluated != 1 {
                failures.push(format!(
                    "{inner:?} {mode}: the source ran {evaluated} times"
                ));
            }
            let stored = rows(&session, &format!("ice.ns.{name}"), ["id", "k", "s"]).await;
            let wanted = Shape::Upsert.expected(&target_rows(), &shifted(1));
            if stored != wanted {
                failures.push(format!(
                    "{inner:?} {mode}: stored {stored:?}, wanted {wanted:?}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
