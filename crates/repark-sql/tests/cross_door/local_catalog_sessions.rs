use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use datafusion::arrow::util::display::array_value_to_string;
use repark_core::{ReparkSession, Result};
use repark_spark::{SparkDialect, SparkExtension};
use repark_sql::AnsiDialect;
use tempfile::TempDir;

const DOORS: [&str; 2] = ["spark", "ansi"];
const WRITER_TEST: &str = "local_catalog_sessions::a_writer_process_inserts_its_rows";
const WRITER_DOOR: &str = "REPARK_LOCAL_CATALOG_WRITER";
const WRITER_ROOT: &str = "REPARK_LOCAL_CATALOG_ROOT";
const WRITER_ROWS: i64 = 40;

async fn open(door: &str, warehouse: &Path) -> ReparkSession {
    let builder = match door {
        "spark" => ReparkSession::builder()
            .with_extension(Arc::new(SparkExtension))
            .with_sql_dialect(Arc::new(SparkDialect)),
        "ansi" => ReparkSession::builder().with_sql_dialect(Arc::new(AnsiDialect)),
        other => panic!("unknown door {other}"),
    };
    let session = builder
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config(
            "spark.sql.catalog.hc.warehouse",
            warehouse.to_str().expect("utf-8"),
        )
        .build()
        .expect("session");
    session
        .register_configured_catalogs()
        .await
        .expect("catalogs");
    session
}

async fn answer(session: &ReparkSession, sql: &str) -> Result<Vec<String>> {
    let batches = session
        .sql(sql)
        .await?
        .collect()
        .await
        .map_err(repark_core::engine_err)?;
    let mut rows = Vec::new();
    for batch in &batches {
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
    Ok(rows)
}

async fn run(session: &ReparkSession, sql: &str) -> Vec<String> {
    answer(session, sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

async fn refusal(session: &ReparkSession, sql: &str) -> String {
    match answer(session, sql).await {
        Ok(rows) => panic!("{sql} answered {rows:?}"),
        Err(error) => error.to_string(),
    }
}

async fn create(session: &ReparkSession, door: &str, namespace: &str, table: &str) {
    let (space, using) = match door {
        "spark" => ("NAMESPACE", " USING iceberg"),
        _ => ("SCHEMA", ""),
    };
    run(session, &format!("CREATE {space} hc.{namespace}")).await;
    run(
        session,
        &format!("CREATE TABLE hc.{namespace}.{table} (id BIGINT){using}"),
    )
    .await;
}

async fn create_in(session: &ReparkSession, namespace: &str, table: &str) {
    run(session, &format!("CREATE NAMESPACE {namespace}")).await;
    let create = format!("CREATE TABLE {namespace}.{table} (id BIGINT) USING iceberg");
    run(session, &create).await;
}

fn versions(warehouse: &Path, table: &str) -> usize {
    fs::read_dir(warehouse.join(table).join("metadata"))
        .expect("metadata directory")
        .filter(|entry| {
            let name = entry.as_ref().expect("entry").file_name();
            let name = name.to_string_lossy();
            name.starts_with('v') && name.ends_with(".metadata.json")
        })
        .count()
}

#[tokio::test]
async fn an_open_session_follows_another_session_through_either_door() {
    for writer_door in DOORS {
        for reader_door in DOORS {
            let label = format!("{writer_door} writes, {reader_door} reads");
            let warehouse = TempDir::new().expect("warehouse");
            let reader = open(reader_door, warehouse.path()).await;
            let writer = open(writer_door, warehouse.path()).await;
            assert!(answer(&reader, "SELECT * FROM hc.ns.t").await.is_err());
            create(&writer, writer_door, "ns", "t").await;
            assert_eq!(versions(warehouse.path(), "ns/t"), 1, "{label}");
            assert!(run(&reader, "SELECT * FROM hc.ns.t").await.is_empty());
            run(&writer, "INSERT INTO hc.ns.t VALUES (1), (2)").await;
            assert_eq!(
                run(&reader, "SELECT * FROM hc.ns.t").await,
                ["1", "2"],
                "{label}"
            );
            run(&reader, "INSERT INTO hc.ns.t VALUES (3)").await;
            run(&writer, "DELETE FROM hc.ns.t WHERE id = 1").await;
            run(&reader, "UPDATE hc.ns.t SET id = 20 WHERE id = 2").await;
            for session in [&reader, &writer] {
                assert_eq!(
                    run(session, "SELECT * FROM hc.ns.t").await,
                    ["20", "3"],
                    "{label}"
                );
            }
            run(
                &reader,
                "MERGE INTO hc.ns.t t USING (SELECT CAST(3 AS BIGINT) AS id) s ON t.id = s.id \
                 WHEN MATCHED THEN DELETE",
            )
            .await;
            assert_eq!(
                run(&writer, "SELECT * FROM hc.ns.t").await,
                ["20"],
                "{label}"
            );
            run(&writer, "DROP TABLE hc.ns.t").await;
            refusal(&reader, "SELECT * FROM hc.ns.t").await;
            run(&reader, "CREATE TABLE hc.ns.t AS SELECT 'new' AS name").await;
            assert_eq!(
                run(&writer, "SELECT * FROM hc.ns.t").await,
                ["new"],
                "{label}"
            );
        }
    }
}

#[tokio::test]
async fn either_door_replaces_the_newest_version_and_leaves_no_gap() {
    for door in DOORS {
        let warehouse = TempDir::new().expect("warehouse");
        let first = open(door, warehouse.path()).await;
        let second = open(door, warehouse.path()).await;
        create(&first, door, "ns", "t").await;
        run(&second, "INSERT INTO hc.ns.t VALUES (1)").await;
        run(
            &first,
            "CREATE OR REPLACE TABLE hc.ns.t AS SELECT CAST(7 AS BIGINT) AS id",
        )
        .await;
        run(&second, "INSERT INTO hc.ns.t VALUES (8)").await;
        assert_eq!(
            run(&first, "SELECT * FROM hc.ns.t").await,
            ["7", "8"],
            "{door}"
        );
        for version in 1..=4 {
            let file = warehouse
                .path()
                .join(format!("ns/t/metadata/v{version}.metadata.json"));
            assert!(file.exists(), "{door}: {}", file.display());
        }
        assert_eq!(versions(warehouse.path(), "ns/t"), 4, "{door}");
    }
}

#[tokio::test]
async fn a_location_outside_the_warehouse_layout_is_refused_before_any_write() {
    for (door, create) in [
        (
            "spark",
            "CREATE TABLE hc.ns.u USING iceberg LOCATION '{L}' AS SELECT 1 AS id",
        ),
        (
            "spark",
            "CREATE TABLE hc.ns.u (id INT) USING iceberg LOCATION '{L}'",
        ),
        (
            "ansi",
            "CREATE TABLE hc.ns.u WITH (location = '{L}') AS SELECT 1 AS id",
        ),
        (
            "ansi",
            "CREATE TABLE hc.ns.u (id INT) WITH (location = '{L}')",
        ),
    ] {
        let warehouse = TempDir::new().expect("warehouse");
        let session = open(door, warehouse.path()).await;
        fs::create_dir(warehouse.path().join("ns")).expect("namespace");
        let elsewhere = warehouse.path().join("elsewhere");
        let sql = create.replace("{L}", elsewhere.to_str().expect("utf-8"));
        let refused = refusal(&session, &sql).await;
        assert!(
            refused.contains("Cannot set a custom location for a path-based table"),
            "{sql}: {refused}"
        );
        assert!(!elsewhere.exists(), "{sql}");
        assert!(!warehouse.path().join("ns/u").exists(), "{sql}");
    }
}

#[tokio::test]
async fn a_dropped_and_purged_table_leaves_a_namespace_that_drops() {
    let warehouse = TempDir::new().expect("warehouse");
    let first = open("spark", warehouse.path()).await;
    let second = open("spark", warehouse.path()).await;
    create(&first, "spark", "ns", "t").await;
    run(&first, "INSERT INTO hc.ns.t VALUES (1)").await;
    let refused = refusal(&second, "DROP NAMESPACE hc.ns").await;
    assert!(refused.contains("Namespace ns is not empty."), "{refused}");
    run(&second, "DROP TABLE hc.ns.t PURGE").await;
    refusal(&first, "SELECT * FROM hc.ns.t").await;
    refusal(&second, "DROP TABLE hc.ns.t PURGE").await;
    run(&first, "DROP NAMESPACE hc.ns").await;
    assert!(!warehouse.path().join("ns").exists());
    assert!(run(&second, "SHOW NAMESPACES IN hc").await.is_empty());
}

async fn start_job(door: &str, namespace: &str, using: &str, warehouse: &Path, together: &Barrier) {
    let session = open(door, warehouse).await;
    together.wait();
    run(&session, &format!("CREATE {namespace} IF NOT EXISTS hc.ns")).await;
    let create = format!("CREATE TABLE IF NOT EXISTS hc.ns.t (id BIGINT){using}");
    together.wait();
    run(&session, &create).await;
}

#[tokio::test]
async fn sessions_that_start_together_all_pass_create_if_not_exists() {
    for (door, namespace, using) in [
        ("spark", "NAMESPACE", " USING iceberg"),
        ("ansi", "SCHEMA", ""),
    ] {
        for _ in 0..5 {
            let warehouse = TempDir::new().expect("warehouse");
            let path = warehouse.path();
            let together = &Barrier::new(6);
            std::thread::scope(|scope| {
                for _ in 0..6 {
                    scope.spawn(move || {
                        tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .expect("runtime")
                            .block_on(start_job(door, namespace, using, path, together));
                    });
                }
            });
            assert_eq!(versions(path, "ns/t"), 1, "{door}");
        }
    }
}

#[tokio::test]
async fn a_view_reads_a_catalog_that_was_registered_after_the_first_statement() {
    let warehouse = TempDir::new().expect("warehouse");
    let session = open("spark", &warehouse.path().join("hc")).await;
    create(&session, "spark", "ns", "t").await;
    let later = warehouse.path().join("later");
    session
        .register_memory_catalog("mem", later.to_str().expect("utf-8"))
        .await
        .expect("a later catalog");
    create_in(&session, "mem.ns", "src").await;
    run(&session, "INSERT INTO mem.ns.src VALUES (4)").await;
    run(&session, "CREATE VIEW hc.ns.v AS SELECT * FROM mem.ns.src").await;
    assert_eq!(run(&session, "SELECT * FROM hc.ns.v").await, ["4"]);
}

#[tokio::test]
async fn an_orphan_sweep_names_the_damaged_table_that_stops_it() {
    let warehouse = TempDir::new().expect("warehouse");
    let session = open("spark", warehouse.path()).await;
    create(&session, "spark", "ns", "t").await;
    run(&session, "CREATE TABLE hc.ns.bad (id BIGINT) USING iceberg").await;
    let sweep = "CALL hc.system.remove_orphan_files(table => 'ns.t', dry_run => true)";
    run(&session, sweep).await;
    let hint = warehouse.path().join("ns/bad/metadata/version-hint.text");
    fs::write(hint, "9").expect("damage");
    let refused = refusal(&session, sweep).await;
    assert!(refused.contains("table `hc.ns.bad`"), "{refused}");
    assert!(
        refused.contains("Metadata file for version 9 is missing"),
        "{refused}"
    );
}

fn wait_for(paths: &[std::path::PathBuf]) {
    let start = Instant::now();
    while !paths.iter().all(|path| path.exists()) {
        assert!(start.elapsed() < Duration::from_mins(2), "no {paths:?}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[tokio::test]
async fn a_writer_process_inserts_its_rows() {
    let (Ok(door), Ok(root)) = (std::env::var(WRITER_DOOR), std::env::var(WRITER_ROOT)) else {
        return;
    };
    let root = Path::new(&root);
    let session = open(&door, &root.join("warehouse")).await;
    fs::write(root.join(format!("ready-{door}")), "").expect("ready");
    wait_for(&DOORS.map(|door| root.join(format!("ready-{door}"))));
    let offset = if door == "spark" { 1_000 } else { 2_000 };
    let mut committed = Vec::new();
    for id in offset..offset + WRITER_ROWS {
        match answer(&session, &format!("INSERT INTO hc.ns.t VALUES ({id})")).await {
            Ok(_) => committed.push(id.to_string()),
            Err(error) => assert!(
                error.to_string().contains("version file already exists")
                    || error.to_string().contains("concurrently modified"),
                "{error}"
            ),
        }
    }
    fs::write(root.join(format!("committed-{door}")), committed.join("\n")).expect("report");
}

fn spawn_writer(door: &str, root: &Path) -> Child {
    let output = fs::File::create(root.join(format!("output-{door}"))).expect("output");
    Command::new(std::env::current_exe().expect("the test binary"))
        .args([WRITER_TEST, "--exact", "--nocapture"])
        .env(WRITER_DOOR, door)
        .env(WRITER_ROOT, root)
        .stdin(Stdio::null())
        .stdout(output.try_clone().expect("output"))
        .stderr(output)
        .spawn()
        .expect("spawn the writer")
}

#[tokio::test]
async fn two_processes_that_write_one_table_lose_no_committed_row() {
    let root = TempDir::new().expect("root");
    let warehouse = root.path().join("warehouse");
    fs::create_dir(&warehouse).expect("warehouse");
    let session = open("spark", &warehouse).await;
    create(&session, "spark", "ns", "t").await;
    let writers = DOORS.map(|door| (door, spawn_writer(door, root.path())));
    let mut committed = BTreeSet::new();
    for (door, mut writer) in writers {
        let status = writer.wait().expect("the writer ends");
        let output = fs::read_to_string(root.path().join(format!("output-{door}")));
        assert!(status.success(), "{door}: {output:?}");
        let report = fs::read_to_string(root.path().join(format!("committed-{door}")));
        committed.extend(report.expect("report").lines().map(str::to_string));
    }
    let kept: BTreeSet<String> = run(&session, "SELECT id FROM hc.ns.t")
        .await
        .into_iter()
        .collect();
    assert_eq!(kept, committed);
    assert_eq!(
        run(&session, "SELECT count(*) FROM hc.ns.t").await,
        [committed.len().to_string()]
    );
    assert_eq!(versions(&warehouse, "ns/t"), 1 + committed.len());
    assert!(committed.len() >= usize::try_from(WRITER_ROWS).expect("rows"));
}

#[cfg(unix)]
#[tokio::test]
async fn a_drop_deletes_the_directory_and_nothing_outside_through_either_door() {
    for door in DOORS {
        let bed = TempDir::new().expect("directory");
        let (warehouse, outside) = (bed.path().join("wh"), bed.path().join("outside"));
        let session = open(door, &warehouse).await;
        let reader = open(door, &warehouse).await;
        create(&session, door, "ns", "t").await;
        run(&session, "INSERT INTO hc.ns.t VALUES (1), (2)").await;
        fs::write(warehouse.join("ns/t/notes.txt"), "mine").expect("file");
        fs::create_dir(&outside).expect("directory");
        fs::write(outside.join("file"), "theirs").expect("file");
        std::os::unix::fs::symlink(&outside, warehouse.join("ns/t/elsewhere")).expect("link");
        run(&session, "DROP TABLE hc.ns.t").await;
        assert!(!warehouse.join("ns/t").exists(), "{door}");
        assert!(outside.join("file").exists(), "{door}");
        assert!(answer(&reader, "SELECT * FROM hc.ns.t").await.is_err());
        refusal(&session, "DROP TABLE hc.ns.t").await;
        run(&session, "DROP TABLE IF EXISTS hc.ns.t").await;

        fs::rename(&outside, bed.path().join("kept")).expect("rename");
        let using = if door == "spark" {
            " USING iceberg"
        } else {
            ""
        };
        run(
            &session,
            &format!("CREATE TABLE hc.ns.t (id BIGINT){using}"),
        )
        .await;
        assert!(run(&reader, "SELECT * FROM hc.ns.t").await.is_empty());
        fs::rename(warehouse.join("ns/t"), &outside).expect("rename");
        std::os::unix::fs::symlink(&outside, warehouse.join("ns/t")).expect("link");
        let refused = refusal(&session, "DROP TABLE hc.ns.t").await;
        let path = fs::canonicalize(&outside).expect("path");
        assert!(refused.contains(path.to_str().expect("utf-8")), "{refused}");
        assert!(refused.contains("Nothing was deleted"), "{refused}");
        assert!(run(&reader, "SELECT * FROM hc.ns.t").await.is_empty());
        fs::remove_file(warehouse.join("ns/t")).expect("remove");
        let space = if door == "spark" {
            "NAMESPACE"
        } else {
            "SCHEMA"
        };
        run(&session, &format!("DROP {space} hc.ns")).await;
        assert!(!warehouse.join("ns").exists(), "{door}");
    }
}

fn lose_partition_one(warehouse: &Path, table: &str) {
    let directory = warehouse.join("lf").join(table).join("data/p=1");
    let files: Vec<_> = fs::read_dir(&directory)
        .expect("partition directory")
        .map(|entry| entry.expect("entry").path())
        .collect();
    assert_eq!(files.len(), 1, "{table}");
    for file in files {
        fs::remove_file(file).expect("lost by hand");
    }
}

#[tokio::test]
async fn a_table_that_lost_a_data_file_takes_writes_to_its_other_partitions() {
    let warehouse = TempDir::new().expect("warehouse");
    let session = open("spark", warehouse.path()).await;
    run(&session, "CREATE NAMESPACE hc.lf").await;
    let columns = "(id BIGINT, p INT) USING iceberg PARTITIONED BY (p)";
    run(&session, &format!("CREATE TABLE hc.lf.t {columns}")).await;
    let first = "INSERT INTO hc.lf.t VALUES (1, 1), (2, 2), (3, 3), (5, 3)";
    run(&session, first).await;
    run(&session, "INSERT INTO hc.lf.t VALUES (4, 2)").await;
    lose_partition_one(warehouse.path(), "t");
    run(&session, "DELETE FROM hc.lf.t WHERE p = 3").await;
    run(&session, "INSERT INTO hc.lf.t VALUES (6, 2)").await;
    let rewritten = run(&session, "CALL hc.system.rewrite_manifests('lf.t')").await;
    assert_eq!(rewritten, ["3|1"]);
    run(
        &session,
        "MERGE INTO hc.lf.t t USING (SELECT CAST(2 AS BIGINT) AS id) s \
         ON t.p = 2 AND t.id = s.id WHEN MATCHED THEN UPDATE SET t.id = 20",
    )
    .await;
    let compacted = run(
        &session,
        "CALL hc.system.rewrite_data_files(table => 'lf.t', where => 'p = 2', \
         options => map('min-input-files', '2'))",
    )
    .await;
    assert!(
        compacted.len() == 1 && compacted[0].starts_with("3|1|"),
        "{compacted:?}"
    );
    let expired = run(
        &session,
        "CALL hc.system.expire_snapshots(table => 'lf.t', \
         older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)",
    )
    .await;
    assert_eq!(expired, ["5|0|0|7|6|0"]);
    let rows = run(&session, "SELECT id, p FROM hc.lf.t WHERE p >= 2").await;
    assert_eq!(rows, ["20|2", "4|2", "6|2"]);
    let merged = "TBLPROPERTIES ('commit.manifest.min-count-to-merge'='2')";
    run(
        &session,
        &format!("CREATE TABLE hc.lf.m {columns} {merged}"),
    )
    .await;
    run(&session, "INSERT INTO hc.lf.m VALUES (1, 1)").await;
    lose_partition_one(warehouse.path(), "m");
    run(&session, "INSERT INTO hc.lf.m VALUES (2, 2)").await;
    run(&session, "INSERT INTO hc.lf.m VALUES (3, 3)").await;
    let rows = run(&session, "SELECT id, p FROM hc.lf.m WHERE p >= 2").await;
    assert_eq!(rows, ["2|2", "3|3"]);
}
