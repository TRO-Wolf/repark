//! pins: v3-4-serve-lineage-columns/C-001, C-002, C-005, C-006, C-007, C-008, C-009, C-010
//! pins: v3-4-serve-lineage-columns/C-011, C-012, C-013, C-014, C-015, C-016, C-018, C-020
//! Spark-door lineage metadata columns on v3 reads.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use super::super::*;
use super::common::*;

use datafusion::arrow::array::{Int32Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use iceberg::spec::FormatVersion;
use iceberg::{NamespaceIdent, TableCreation, TableIdent};

const PART_DV_TABLE: &str = "/tmp/repark-v3e3-partdv/ns/v3part";
const EQ_DV_TABLE: &str = "/tmp/repark-v3e3-eqdel/ns/v3eq";

static PART_DV_LOCK: Mutex<()> = Mutex::new(());
static EQ_DV_LOCK: Mutex<()> = Mutex::new(());

struct DirLock {
    path: PathBuf,
}

impl DirLock {
    fn acquire(path: &str) -> Self {
        let path = PathBuf::from(path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("fixture lock parent");
        }
        let started = Instant::now();
        loop {
            match fs::create_dir(&path) {
                Ok(()) => return Self { path },
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                    assert!(
                        started.elapsed() <= Duration::from_mins(2),
                        "fixture lock {}: held for 2 minutes",
                        path.display()
                    );
                    std::thread::sleep(Duration::from_millis(25));
                }
                Err(err) => panic!("fixture lock {}: {err}", path.display()),
            }
        }
    }
}

impl Drop for DirLock {
    fn drop(&mut self) {
        let _ = fs::remove_dir(&self.path);
    }
}

struct SparkFixture {
    _thread: MutexGuard<'static, ()>,
    _cross_process: DirLock,
    metadata_file: String,
}

fn copy_dir_all(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("create dest");
    for entry in fs::read_dir(from).expect("read src") {
        let entry = entry.expect("dirent");
        let dest = to.join(entry.file_name());
        if entry.file_type().expect("ft").is_dir() {
            copy_dir_all(&entry.path(), &dest);
        } else {
            fs::copy(entry.path(), dest).expect("copy file");
        }
    }
}

fn materialize(
    lock: &'static Mutex<()>,
    src_name: &str,
    dest: &str,
    metadata: &str,
) -> SparkFixture {
    let held = lock.lock().expect("v3 lineage fixture lock");
    let cross_process = DirLock::acquire(&format!("{dest}.lock"));
    let dest_path = PathBuf::from(dest);
    if dest_path.exists() {
        fs::remove_dir_all(&dest_path).expect("clear previous fixture");
    }
    let src = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(src_name);
    copy_dir_all(&src, &dest_path);
    let metadata_file = dest_path.join("metadata").join(metadata);
    assert!(
        metadata_file.is_file(),
        "Spark fixture must include Hadoop-named {metadata}"
    );
    SparkFixture {
        _thread: held,
        _cross_process: cross_process,
        metadata_file: metadata_file.to_string_lossy().into_owned(),
    }
}

async fn register_adopted(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    ident: &str,
    metadata_file: &str,
) {
    execute(
        ctx,
        catalogs,
        &format!(
            "CALL ice.system.register_table(table => '{ident}', \
             metadata_file => '{metadata_file}')"
        ),
    )
    .await
    .expect("register Spark-written v3 fixture")
    .collect()
    .await
    .expect("collect register_table");
}

fn lineage_triples(batches: &[RecordBatch]) -> Vec<(i32, Option<i64>, Option<i64>)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap_or_else(|| panic!("id Int32, got {:?}", batch.schema()));
        let row_ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| panic!("_row_id Int64, got {:?}", batch.schema()));
        let seqs = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| {
                panic!(
                    "_last_updated_sequence_number Int64, got {:?}",
                    batch.schema()
                )
            });
        for index in 0..batch.num_rows() {
            rows.push((
                ids.value(index),
                (!row_ids.is_null(index)).then(|| row_ids.value(index)),
                (!seqs.is_null(index)).then(|| seqs.value(index)),
            ));
        }
    }
    rows
}

async fn select_lineage(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    table: &str,
) -> Vec<(i32, Option<i64>, Option<i64>)> {
    let batches = execute(
        ctx,
        catalogs,
        &format!("SELECT id, _row_id, _last_updated_sequence_number FROM {table} ORDER BY id"),
    )
    .await
    .unwrap_or_else(|err| panic!("lineage select: {err}"))
    .collect()
    .await
    .unwrap_or_else(|err| panic!("lineage collect: {err}"));
    let schema = batches[0].schema();
    assert_eq!(schema.field(1).name(), "_row_id");
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    assert!(schema.field(1).is_nullable());
    assert_eq!(schema.field(2).name(), "_last_updated_sequence_number");
    assert_eq!(schema.field(2).data_type(), &DataType::Int64);
    assert!(schema.field(2).is_nullable());
    lineage_triples(&batches)
}

fn find_ledger(dir: &Path, suffix: &str) -> Option<PathBuf> {
    for entry in fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = find_ledger(&path, suffix) {
                return Some(found);
            }
        } else if path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().ends_with(suffix))
        {
            return Some(path);
        }
    }
    None
}

#[tokio::test]
async fn v3_lineage_oracle_matrix_is_the_c001_record() {
    let ledgers = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/")
        .parent()
        .expect("repo")
        .join("task/ledgers");
    let ledger = find_ledger(&ledgers, "v3-4-serve-lineage-columns-ledger.md")
        .expect("the V3-4 ledger lives somewhere under task/ledgers/");
    let text = fs::read_to_string(&ledger).expect("C-001 ledger");
    assert!(
        text.contains("UNRESOLVED_COLUMN.WITH_SUGGESTION")
            && text.contains("(1,0,1),(3,2,1),(4,3,1),(6,5,1)")
            && text.contains("(2,1,1),(3,2,1)"),
        "C-001 matrix must stay in the ledger"
    );
}

#[tokio::test]
async fn partitioned_v3_dv_select_star_hides_lineage_columns() {
    let fixture = materialize(
        &PART_DV_LOCK,
        "v3-spark-part-dv",
        PART_DV_TABLE,
        "v3.metadata.json",
    );
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    register_adopted(&ctx, &catalogs, "sales.partdv", &fixture.metadata_file).await;
    let batches = execute(
        &ctx,
        &catalogs,
        "SELECT * FROM ice.sales.partdv ORDER BY id",
    )
    .await
    .expect("select *")
    .collect()
    .await
    .expect("collect *");
    let names: Vec<_> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert_eq!(names, vec!["id", "name", "part"]);
}

#[tokio::test]
async fn partitioned_v3_dv_serves_spark_equal_lineage_for_surviving_rows() {
    let fixture = materialize(
        &PART_DV_LOCK,
        "v3-spark-part-dv",
        PART_DV_TABLE,
        "v3.metadata.json",
    );
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    register_adopted(&ctx, &catalogs, "sales.partdv", &fixture.metadata_file).await;
    assert_eq!(
        select_lineage(&ctx, &catalogs, "ice.sales.partdv").await,
        vec![
            (1, Some(0), Some(1)),
            (3, Some(2), Some(1)),
            (4, Some(3), Some(1)),
            (6, Some(5), Some(1)),
        ]
    );
}

#[tokio::test]
async fn equality_delete_v3_serves_spark_equal_lineage_for_surviving_rows() {
    let fixture = materialize(
        &EQ_DV_LOCK,
        "v3-spark-eq-dv",
        EQ_DV_TABLE,
        "v4.metadata.json",
    );
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    register_adopted(&ctx, &catalogs, "sales.eqdv", &fixture.metadata_file).await;
    assert_eq!(
        select_lineage(&ctx, &catalogs, "ice.sales.eqdv").await,
        vec![(2, Some(1), Some(1)), (3, Some(2), Some(1))]
    );
}

#[tokio::test]
async fn created_v3_table_serves_derived_row_ids() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_create_format_version_3(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.lin3 (id INT, name STRING) USING iceberg \
         TBLPROPERTIES ('format-version'='3')",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.lin3 SELECT * FROM src",
    )
    .await;
    let rows = select_lineage(&ctx, &catalogs, "ice.sales.lin3").await;
    assert_eq!(
        rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    let ids: Vec<i64> = rows.iter().filter_map(|(_, row_id, _)| *row_id).collect();
    assert_eq!(ids, vec![0, 1, 2]);
    assert!(rows.iter().all(|(_, _, seq)| *seq == Some(1)));
}

#[tokio::test]
async fn v2_table_lineage_columns_are_unresolved() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.lin2 (id INT, name STRING) USING iceberg",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.lin2 SELECT * FROM src",
    )
    .await;
    let ident = TableIdent::from_strs(["sales", "lin2"]).expect("ident");
    let table = catalogs
        .get("ice")
        .expect("ice")
        .load_table(&ident)
        .await
        .expect("load");
    assert_eq!(table.metadata().format_version(), FormatVersion::V2);
    let err = execute(
        &ctx,
        &catalogs,
        "SELECT id, _row_id, _last_updated_sequence_number FROM ice.sales.lin2",
    )
    .await
    .expect_err("v2 must not plan lineage columns");
    let message = err.to_string();
    assert!(
        message.contains("[UNRESOLVED_COLUMN.WITH_SUGGESTION]")
            && message.contains("SQLSTATE: 42703")
            && message.contains("_row_id"),
        "pre-v3 must fail as UNRESOLVED_COLUMN.WITH_SUGGESTION, got: {message}"
    );
}

#[tokio::test]
async fn v1_table_lineage_columns_are_unresolved() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    let catalog = catalogs.get("ice").expect("ice").clone();
    let schema = iceberg::spec::Schema::builder()
        .with_fields(vec![
            iceberg::spec::NestedField::optional(
                1,
                "id",
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Int),
            )
            .into(),
            iceberg::spec::NestedField::optional(
                2,
                "name",
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::String),
            )
            .into(),
        ])
        .build()
        .expect("v1 schema");
    catalog
        .create_table(
            &NamespaceIdent::new("sales".into()),
            TableCreation::builder()
                .name("lin1".to_string())
                .schema(schema)
                .format_version(FormatVersion::V1)
                .build(),
        )
        .await
        .expect("create v1");
    repark_iceberg::catalog::invalidate_catalog_namespaces(&ctx, catalog, "ice", &["sales"])
        .await
        .expect("refresh");
    let err = execute(&ctx, &catalogs, "SELECT id, _row_id FROM ice.sales.lin1")
        .await
        .expect_err("v1 must not plan lineage columns");
    let message = err.to_string();
    assert!(
        message.contains("[UNRESOLVED_COLUMN.WITH_SUGGESTION]")
            && message.contains("SQLSTATE: 42703")
            && message.contains("_row_id"),
        "v1 must fail as UNRESOLVED_COLUMN.WITH_SUGGESTION, got: {message}"
    );
}

#[test]
fn v3_rowid_1_is_fixed_in_the_registry() {
    let registry = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/")
        .parent()
        .expect("repo")
        .join("docs/spark-sql-iceberg-parity.md");
    let text = fs::read_to_string(&registry).expect("registry");
    assert!(
        text.contains("**V3-ROWID-1** — **FIXED (V3-4, 2026-08-31).**"),
        "V3-ROWID-1 must close as FIXED"
    );
    assert!(
        text.contains("**V3-ROWID-2** — **DECLARED (V3-4, 2026-08-31).**")
            && text.contains("No field named _row_id"),
        "V3-ROWID-2 must document the composed refuse; v1/v2 class is the engine Schema error"
    );
}

#[test]
fn cow_keep_refusal_files_are_byte_untouched() {
    let _: &str = "pins: v3-9-mor-predicate-dml-dv/C-005";
    let _: &str = "pins: v3-11-row-id-determinism/C-004";
    let _: &str = "pins: enc-1/C-005";
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/")
        .parent()
        .expect("repo")
        .to_path_buf();
    let pinned: [(&str, u64); 4] = [
        (
            "crates/repark-spark/tests/unit/v3_subquery_dml.rs",
            0x83fa_a411_70d6_4ad3,
        ),
        (
            "crates/repark-spark/tests/unit/v3_cow.rs",
            0xdcb6_b0f3_3f62_e4a9,
        ),
        ("crates/repark-sql/src/v3/cow.rs", 0x7ebd_0d5d_c784_1b0f),
        (
            "python/repark/tests/iceberg/test_v3_cow_dml.py",
            0xce7c_19f9_d69d_4f7c,
        ),
    ];
    for (path, expected) in pinned {
        let bytes = std::fs::read(repo.join(path)).expect(path);
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in bytes {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        assert_eq!(
            hash, expected,
            "V3-COW-1 lift file {path} changed; V3-11 \
             (feat/v3-11-row-id-determinism) re-records the `v3/cow.rs` hash for the two ANSI \
             same-commit file-order twins it adds there, and again in its remediation round \
             when those two were renamed off the misleading `sparks_..._order` spelling; \
             later units re-record only for a change they themselves made;              ICE-SESSION-WRITE-CONF-1 round 3 re-records `v3_subquery_dml.rs` for the              `V3_8_UPDATE_FILES` 2 -> 1 layout close it makes;              ENC-1 round 2 re-records `v3_cow.rs` for the ruled flip (the pin now refuses the first write)"
        );
    }
}

fn assert_v3_rowid2(message: &str, kind: &str) {
    assert!(
        message.contains("[V3-ROWID-2]")
            && message.contains(kind)
            && message.contains("single-table reads are"),
        "expected V3-ROWID-2 over {kind}, got: {message}"
    );
}

async fn row_id_values(ctx: &SessionContext, catalogs: &CatalogRegistry, sql: &str) -> Vec<i64> {
    let batches = execute(ctx, catalogs, sql)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
        .collect()
        .await
        .unwrap_or_else(|err| panic!("{sql} collect: {err}"));
    let mut values = Vec::new();
    for batch in &batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| panic!("_row_id Int64, got {:?}", batch.schema()));
        for index in 0..batch.num_rows() {
            assert!(!column.is_null(index), "derived _row_id is present");
            values.push(column.value(index));
        }
    }
    values
}

async fn answer(
    ctx: &SessionContext,
    catalogs: &CatalogRegistry,
    sql: &str,
) -> (Vec<String>, Vec<String>) {
    use datafusion::arrow::util::display::array_value_to_string;

    let frame = execute(ctx, catalogs, sql)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
    let names = frame
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let mut rows = Vec::new();
    for batch in frame.collect().await.expect(sql) {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| array_value_to_string(column, row).expect("cell"))
                .collect();
            rows.push(cells.join("|"));
        }
    }
    rows.sort();
    (names, rows)
}

async fn with_two_commits(ctx: &SessionContext, catalogs: &CatalogRegistry) {
    for statement in [
        "CREATE TABLE ice.sales.lin3 (id INT, name STRING) USING iceberg \
         TBLPROPERTIES ('format-version'='3')",
        "INSERT INTO ice.sales.lin3 VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        "INSERT INTO ice.sales.lin3 VALUES (4, 'd')",
        "CREATE TABLE ice.sales.keys (r BIGINT, x STRING) USING iceberg",
        "INSERT INTO ice.sales.keys VALUES (0, 'zero'), (3, 'three'), (9, 'none')",
    ] {
        run(ctx, catalogs, statement).await;
    }
}

#[tokio::test]
async fn a_filter_on_a_lineage_column_answers() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_create_format_version_3(&warehouse).await;
    with_two_commits(&ctx, &catalogs).await;
    for (filter, expected) in [
        ("_row_id = 2", vec!["3"]),
        ("2 = _row_id", vec!["3"]),
        ("_row_id = 99", vec![]),
        ("_row_id = 2 AND id = 3", vec!["3"]),
        ("_row_id = 2 AND id = 1", vec![]),
        ("_row_id = 2 OR id = 1", vec!["1", "3"]),
        ("NOT (_row_id = 2)", vec!["1", "2", "4"]),
        ("_row_id IN (0, 3)", vec!["1", "4"]),
        ("_last_updated_sequence_number = 2", vec!["4"]),
        (
            "_last_updated_sequence_number = 1 AND _row_id = 0",
            vec!["1"],
        ),
    ] {
        let sql = format!("SELECT id FROM ice.sales.lin3 WHERE {filter}");
        assert_eq!(answer(&ctx, &catalogs, &sql).await.1, expected, "{filter}");
    }
}

#[tokio::test]
async fn a_join_on_a_lineage_column_answers_and_hides_it_from_a_wildcard() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_create_format_version_3(&warehouse).await;
    with_two_commits(&ctx, &catalogs).await;
    let two = "ice.sales.lin3 a JOIN ice.sales.keys k ON a._row_id = k.r";
    for (sql, names, rows) in [
        (
            format!("SELECT * FROM {two}"),
            vec!["id", "name", "r", "x"],
            vec!["1|a|0|zero", "4|d|3|three"],
        ),
        (
            format!("SELECT a.*, k.x, a._row_id FROM {two}"),
            vec!["id", "name", "x", "_row_id"],
            vec!["1|a|zero|0", "4|d|three|3"],
        ),
        (
            format!("SELECT k.*, a.id FROM {two} WHERE _last_updated_sequence_number = 2"),
            vec!["r", "x", "id"],
            vec!["3|three|4"],
        ),
        (
            "SELECT lin3.id, x FROM ice.sales.lin3 JOIN ice.sales.keys ON _row_id = r".to_string(),
            vec!["id", "x"],
            vec!["1|zero", "4|three"],
        ),
        (
            "SELECT * FROM ice.sales.lin3 a LEFT SEMI JOIN ice.sales.keys k ON a._row_id = k.r"
                .to_string(),
            vec!["id", "name"],
            vec!["1|a", "4|d"],
        ),
        (
            "SELECT a.id, b.id FROM ice.sales.lin3 a JOIN ice.sales.lin3 b \
             ON a._row_id = b._row_id + 1"
                .to_string(),
            vec!["id", "id"],
            vec!["2|1", "3|2", "4|3"],
        ),
        (
            "SELECT * EXCEPT (name), _row_id FROM ice.sales.lin3 WHERE _row_id > 1".to_string(),
            vec!["id", "_row_id"],
            vec!["3|2", "4|3"],
        ),
    ] {
        let (seen_names, seen_rows) = answer(&ctx, &catalogs, &sql).await;
        assert_eq!(seen_names, names, "{sql}");
        assert_eq!(seen_rows, rows, "{sql}");
    }
}

#[tokio::test]
async fn a_join_that_cannot_be_served_still_refuses() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_create_format_version_3(&warehouse).await;
    with_two_commits(&ctx, &catalogs).await;
    run(&ctx, &catalogs, "CREATE NAMESPACE ice.other").await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.other.lin3 (id INT) USING iceberg",
    )
    .await;
    for (sql, kind) in [
        (
            "SELECT a._row_id FROM ice.sales.lin3 a JOIN ice.sales.lin3 b USING (id)",
            "USING",
        ),
        (
            "SELECT a._row_id FROM ice.sales.lin3 a NATURAL JOIN ice.sales.keys",
            "NATURAL",
        ),
        (
            "SELECT * EXCEPT (x) FROM ice.sales.lin3 a JOIN ice.sales.keys k ON a._row_id = k.r",
            "EXCEPT",
        ),
        (
            "SELECT 1 FROM ice.sales.lin3 JOIN ice.other.lin3 ON _row_id = 1",
            "without an alias",
        ),
        (
            "SELECT 1 FROM ice.sales.lin3 a JOIN (SELECT 1 AS r) q ON a._row_id = q.r",
            "subqueries",
        ),
    ] {
        let error = execute(&ctx, &catalogs, sql)
            .await
            .expect_err("not served")
            .to_string();
        assert_v3_rowid2(&error, kind);
    }
    let ambiguous = execute(
        &ctx,
        &catalogs,
        "SELECT a.id FROM ice.sales.lin3 a JOIN ice.sales.lin3 b ON a.id = b.id WHERE _row_id = 2",
    )
    .await
    .expect_err("two tables serve the column");
    assert!(
        ambiguous.to_string().to_lowercase().contains("ambiguous"),
        "{ambiguous}"
    );
}

#[tokio::test]
async fn qualified_and_aliased_single_table_lineage_selects() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_create_format_version_3(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.lin3 (id INT, name STRING) USING iceberg \
         TBLPROPERTIES ('format-version'='3')",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.lin3 SELECT * FROM src",
    )
    .await;
    assert_eq!(
        row_id_values(
            &ctx,
            &catalogs,
            "SELECT t._row_id FROM ice.sales.lin3 t ORDER BY t._row_id"
        )
        .await,
        vec![0, 1, 2]
    );
    assert_eq!(
        row_id_values(
            &ctx,
            &catalogs,
            "SELECT lin3._row_id FROM ice.sales.lin3 ORDER BY lin3._row_id"
        )
        .await,
        vec![0, 1, 2]
    );
    assert_eq!(
        row_id_values(
            &ctx,
            &catalogs,
            "SELECT ice.sales.lin3._row_id FROM ice.sales.lin3 ORDER BY 1"
        )
        .await,
        vec![0, 1, 2]
    );
}

#[tokio::test]
async fn cte_and_subquery_naming_lineage_refuse_v3_rowid2() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_create_format_version_3(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.lin3 (id INT, name STRING) USING iceberg \
         TBLPROPERTIES ('format-version'='3')",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.lin3 SELECT * FROM src",
    )
    .await;
    let cte = execute(
        &ctx,
        &catalogs,
        "WITH x AS (SELECT _row_id FROM ice.sales.lin3) SELECT * FROM x",
    )
    .await
    .expect_err("CTE plus lineage must refuse");
    assert_v3_rowid2(&cte.to_string(), "CTEs");
    let subquery = execute(
        &ctx,
        &catalogs,
        "SELECT _row_id FROM (SELECT _row_id FROM ice.sales.lin3) s",
    )
    .await
    .expect_err("subquery plus lineage must refuse");
    assert_v3_rowid2(&subquery.to_string(), "subqueries");
}

#[tokio::test]
async fn time_travel_naming_lineage_reads_the_pinned_snapshot() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_create_format_version_3(&warehouse).await;
    with_two_commits(&ctx, &catalogs).await;
    let first = load_sales_table(&catalogs, "lin3")
        .await
        .metadata()
        .snapshots()
        .min_by_key(|snapshot| snapshot.sequence_number())
        .expect("snapshot")
        .snapshot_id();
    for statement in [
        "ALTER TABLE ice.sales.lin3 CREATE TAG t1",
        "ALTER TABLE ice.sales.lin3 CREATE BRANCH b",
        "UPDATE ice.sales.lin3.branch_b SET name = 'u' WHERE id = 1",
        "UPDATE ice.sales.lin3 SET name = 'm' WHERE id = 2",
    ] {
        run(&ctx, &catalogs, statement).await;
    }
    let lineage = "id, _row_id, _last_updated_sequence_number";
    for (query, expected) in [
        (
            format!("SELECT {lineage} FROM ice.sales.lin3 VERSION AS OF {first}"),
            vec!["1|0|1", "2|1|1", "3|2|1"],
        ),
        (
            format!("SELECT id FROM ice.sales.lin3 VERSION AS OF {first} WHERE _row_id >= 1"),
            vec!["2", "3"],
        ),
        (
            format!("SELECT {lineage} FROM ice.sales.lin3 VERSION AS OF 't1'"),
            vec!["1|0|1", "2|1|1", "3|2|1", "4|3|2"],
        ),
        (
            "SELECT id FROM ice.sales.lin3.tag_t1 WHERE _last_updated_sequence_number = 2"
                .to_owned(),
            vec!["4"],
        ),
        (
            format!("SELECT {lineage} FROM ice.sales.lin3.branch_b"),
            vec!["1|0|3", "2|1|1", "3|2|1", "4|3|2"],
        ),
        (
            "SELECT id FROM ice.sales.lin3 VERSION AS OF 'b' WHERE _row_id = 1".to_owned(),
            vec!["2"],
        ),
        (
            format!("SELECT {lineage} FROM ice.sales.lin3 TIMESTAMP AS OF '2999-01-01 00:00:00'"),
            vec!["1|0|1", "2|1|4", "3|2|1", "4|3|2"],
        ),
    ] {
        assert_eq!(answer(&ctx, &catalogs, &query).await.1, expected, "{query}");
    }
}

#[tokio::test]
async fn insert_select_and_ctas_reading_lineage_store_its_values_and_take_new_ids() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_create_format_version_3(&warehouse).await;
    with_two_commits(&ctx, &catalogs).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.c3 USING iceberg TBLPROPERTIES ('format-version'='3') AS \
         SELECT id, _row_id AS src_row, _last_updated_sequence_number AS src_seq \
         FROM ice.sales.lin3",
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            &catalogs,
            "SELECT id, src_row, src_seq FROM ice.sales.c3"
        )
        .await
        .1,
        vec!["1|0|1", "2|1|1", "3|2|1", "4|3|2"]
    );
    assert_eq!(
        answer(
            &ctx,
            &catalogs,
            "SELECT _row_id, _last_updated_sequence_number FROM ice.sales.c3"
        )
        .await
        .1,
        vec!["0|1", "1|1", "2|1", "3|1"]
    );
    for statement in [
        "CREATE TABLE ice.sales.k3 (id INT, src_row BIGINT) USING iceberg \
         TBLPROPERTIES ('format-version'='3')",
        "INSERT INTO ice.sales.k3 SELECT id, _row_id FROM ice.sales.lin3",
    ] {
        run(&ctx, &catalogs, statement).await;
    }
    let copy = "SELECT id, src_row FROM ice.sales.k3";
    let lineage = "SELECT _row_id, _last_updated_sequence_number FROM ice.sales.k3";
    assert_eq!(
        answer(&ctx, &catalogs, copy).await.1,
        vec!["1|0", "2|1", "3|2", "4|3"]
    );
    assert_eq!(
        answer(&ctx, &catalogs, lineage).await.1,
        vec!["0|1", "1|1", "2|1", "3|1"]
    );
    run(
        &ctx,
        &catalogs,
        "INSERT OVERWRITE ice.sales.k3 SELECT id, _row_id + 100 FROM ice.sales.lin3",
    )
    .await;
    assert_eq!(
        answer(&ctx, &catalogs, copy).await.1,
        vec!["1|100", "2|101", "3|102", "4|103"]
    );
    assert_eq!(
        answer(&ctx, &catalogs, lineage).await.1,
        vec!["4|2", "5|2", "6|2", "7|2"]
    );
}

#[tokio::test]
async fn unquoted_row_id_folds_quoted_mixed_case_stays_exact() {
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup_allow_create_format_version_3(&warehouse).await;
    run(
        &ctx,
        &catalogs,
        "CREATE TABLE ice.sales.lin3 (id INT, name STRING) USING iceberg \
         TBLPROPERTIES ('format-version'='3')",
    )
    .await;
    run(
        &ctx,
        &catalogs,
        "INSERT INTO ice.sales.lin3 SELECT * FROM src",
    )
    .await;
    assert_eq!(
        row_id_values(
            &ctx,
            &catalogs,
            "SELECT _ROW_ID FROM ice.sales.lin3 ORDER BY 1"
        )
        .await,
        vec![0, 1, 2]
    );
    let quoted = execute(&ctx, &catalogs, "SELECT `_Row_Id` FROM ice.sales.lin3")
        .await
        .expect_err("quoted mixed-case must stay exact");
    let message = quoted.to_string();
    assert!(
        message.contains("_Row_Id") || message.contains("No field named"),
        "quoted mixed-case must not fold, got: {message}"
    );
}

#[tokio::test]
async fn select_star_plus_row_id_expands_user_columns_only() {
    let fixture = materialize(
        &PART_DV_LOCK,
        "v3-spark-part-dv",
        PART_DV_TABLE,
        "v3.metadata.json",
    );
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    register_adopted(&ctx, &catalogs, "sales.partdv", &fixture.metadata_file).await;
    let batches = execute(
        &ctx,
        &catalogs,
        "SELECT *, _row_id FROM ice.sales.partdv ORDER BY id",
    )
    .await
    .expect("select *, _row_id")
    .collect()
    .await
    .expect("collect");
    let names: Vec<_> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert_eq!(
        names,
        vec!["id", "name", "part", "_row_id"],
        "star must expand to user columns only; leaking lineage into * must red"
    );
    assert!(!names.contains(&"_last_updated_sequence_number".to_string()));
}

#[tokio::test]
async fn filtered_lineage_select_returns_matching_rows() {
    let fixture = materialize(
        &PART_DV_LOCK,
        "v3-spark-part-dv",
        PART_DV_TABLE,
        "v3.metadata.json",
    );
    let warehouse = TempDir::new().unwrap();
    let (ctx, catalogs) = setup(&warehouse).await;
    register_adopted(&ctx, &catalogs, "sales.partdv", &fixture.metadata_file).await;
    assert_eq!(
        row_id_values(
            &ctx,
            &catalogs,
            "SELECT _row_id FROM ice.sales.partdv WHERE id = 1"
        )
        .await,
        vec![0]
    );
    let batches = execute(
        &ctx,
        &catalogs,
        "SELECT id FROM ice.sales.partdv WHERE id = 1",
    )
    .await
    .expect("filtered id")
    .collect()
    .await
    .expect("collect");
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("id");
    assert_eq!(ids.values(), &[1]);
}
