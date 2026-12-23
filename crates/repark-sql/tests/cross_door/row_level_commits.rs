use std::sync::Arc;

use iceberg::spec::Snapshot;
use iceberg::{Catalog, TableIdent};
use repark_core::{ReparkSession, SqlDialect};
use repark_spark::{SparkDialect, SparkExtension};
use tempfile::TempDir;

const SEED: &str =
    "VALUES (1, 'a', 'x'), (2, 'b', 'x'), (3, 'c', 'y'), (4, 'd', 'y'), (5, 'e', NULL)";
const MERGE_SOURCE: &str = "USING (SELECT 99 AS id, 'n' AS data, 'w' AS cat) s ON t.id = s.id";
const COW: &str = "copy-on-write";
const MOR: &str = "merge-on-read";

struct Case {
    name: &'static str,
    version: u8,
    mode: &'static str,
    partitioned: bool,
    branch: bool,
    seeded: bool,
    before: Option<&'static str>,
    statement: String,
    chain: &'static [&'static str],
    files: (u64, u64, u64),
}

fn case(
    name: &'static str,
    layout: (u8, &'static str, bool, bool),
    statement: &str,
    chain: &'static [&'static str],
    files: (u64, u64, u64),
) -> Case {
    let (version, mode, partitioned, branch) = layout;
    Case {
        name,
        version,
        mode,
        partitioned,
        branch,
        seeded: true,
        before: None,
        statement: statement.to_owned(),
        chain,
        files,
    }
}

fn cases() -> Vec<Case> {
    [
        metadata_deletes(),
        row_level_deletes(),
        updates_and_merges(),
    ]
    .into_iter()
    .flatten()
    .collect()
}

fn metadata_deletes() -> Vec<Case> {
    let nothing = (0, 0, 0);
    vec![
        case(
            "stats_branch",
            (2, COW, false, true),
            "DELETE FROM {R} WHERE id = 999",
            &["append", "delete"],
            nothing,
        ),
        case(
            "stats_mor_branch",
            (3, MOR, true, true),
            "DELETE FROM {R} WHERE id = 999",
            &["append", "delete"],
            nothing,
        ),
        case(
            "part_branch",
            (2, MOR, false, true),
            "DELETE FROM {R} WHERE cat = 'zz'",
            &["append", "delete"],
            nothing,
        ),
        case(
            "partition_branch",
            (3, MOR, true, true),
            "DELETE FROM {R} WHERE cat = 'x'",
            &["append", "delete"],
            (0, 1, 0),
        ),
        case(
            "partition_main",
            (2, MOR, true, false),
            "DELETE FROM {R} WHERE cat = 'x'",
            &["append", "delete"],
            (0, 1, 0),
        ),
        case(
            "whole_branch",
            (2, MOR, false, true),
            "DELETE FROM {R}",
            &["append", "delete"],
            (0, 1, 0),
        ),
    ]
}

fn row_level_deletes() -> Vec<Case> {
    let nothing = (0, 0, 0);
    let deleted = "DELETE FROM {R} WHERE id % 5 = 2";
    vec![
        case(
            "rowlevel_main",
            (2, COW, false, false),
            "DELETE FROM {R} WHERE id % 100 = 77",
            &["append", "overwrite"],
            nothing,
        ),
        case(
            "rowlevel_branch",
            (3, MOR, true, true),
            "DELETE FROM {R} WHERE id % 100 = 77",
            &["append", "overwrite"],
            nothing,
        ),
        case(
            "delete_false_main",
            (2, COW, false, false),
            "DELETE FROM {R} WHERE false",
            &["append"],
            (1, 0, 0),
        ),
        case(
            "delete_false_branch",
            (3, MOR, true, true),
            "DELETE FROM {R} WHERE false",
            &["append"],
            (3, 0, 0),
        ),
        Case {
            before: Some(deleted),
            ..case(
                "same_row_main",
                (2, MOR, false, false),
                deleted,
                &["append", "delete", "overwrite"],
                nothing,
            )
        },
        Case {
            seeded: false,
            ..case(
                "empty_delete",
                (3, COW, false, false),
                "DELETE FROM {R} WHERE id % 100 = 77",
                &["overwrite"],
                nothing,
            )
        },
    ]
}

fn updates_and_merges() -> Vec<Case> {
    let nothing = (0, 0, 0);
    let deleted = "DELETE FROM {R} WHERE id % 5 = 2";
    vec![
        case(
            "update_stats_branch",
            (2, MOR, false, true),
            "UPDATE {R} SET data = 'u' WHERE id = 999",
            &["append", "overwrite"],
            nothing,
        ),
        case(
            "update_false_branch",
            (3, MOR, true, true),
            "UPDATE {R} SET data = 'u' WHERE false",
            &["append", "overwrite"],
            nothing,
        ),
        case(
            "update_false_main",
            (2, COW, false, false),
            "UPDATE {R} SET data = 'u' WHERE false",
            &["append", "overwrite"],
            nothing,
        ),
        Case {
            before: Some(deleted),
            ..case(
                "after_delete_branch",
                (3, MOR, true, true),
                "UPDATE {R} SET data = 'u' WHERE id % 5 = 2",
                &["append", "delete", "overwrite"],
                nothing,
            )
        },
        case(
            "merge_matched_branch",
            (2, MOR, false, true),
            &format!(
                "MERGE INTO {{R}} t {MERGE_SOURCE} WHEN MATCHED THEN UPDATE SET data = s.data"
            ),
            &["append", "overwrite"],
            nothing,
        ),
        case(
            "merge_adds_branch",
            (3, MOR, true, true),
            &format!(
                "MERGE INTO {{R}} t {MERGE_SOURCE} WHEN MATCHED THEN UPDATE SET data = s.data \
                 WHEN NOT MATCHED THEN INSERT *"
            ),
            &["append", "append"],
            (1, 0, 0),
        ),
        Case {
            seeded: false,
            ..case(
                "empty_update",
                (2, COW, false, false),
                "UPDATE {R} SET data = 'u'",
                &["overwrite"],
                nothing,
            )
        },
    ]
}

fn counter(snapshot: &Snapshot, key: &str) -> u64 {
    snapshot
        .summary()
        .additional_properties
        .get(key)
        .map_or(0, |value| value.parse().unwrap_or_default())
}

async fn observed(
    session: &ReparkSession,
    name: &str,
    reference: &str,
) -> (Vec<String>, (u64, u64, u64)) {
    let catalog: Arc<dyn Catalog> = session
        .catalogs_snapshot()
        .get("ice")
        .expect("ice catalog")
        .clone();
    let table = catalog
        .load_table(&TableIdent::from_strs(["ns", name]).expect("ident"))
        .await
        .expect("load");
    let metadata = table.metadata();
    let mut cursor = metadata.snapshot_for_ref(reference).cloned();
    let files = cursor.as_ref().map_or((0, 0, 0), |head| {
        (
            counter(head, "added-data-files"),
            counter(head, "deleted-data-files"),
            counter(head, "added-delete-files"),
        )
    });
    let mut chain = Vec::new();
    while let Some(snapshot) = cursor {
        chain.push(snapshot.summary().operation.as_str().to_owned());
        cursor = snapshot
            .parent_snapshot_id()
            .and_then(|parent| metadata.snapshot_by_id(parent).cloned());
    }
    chain.reverse();
    (chain, files)
}

async fn run(session: &ReparkSession, sql: &str) {
    let dialect: Arc<dyn SqlDialect> = Arc::new(SparkDialect);
    session
        .sql_with(&dialect, sql)
        .await
        .unwrap_or_else(|error| panic!("`{sql}`: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("`{sql}`: {error}"));
}

#[tokio::test]
async fn a_row_level_statement_commits_what_spark_commits_on_main_and_on_a_branch() {
    let warehouse = TempDir::new().expect("warehouse");
    let dialect: Arc<dyn SqlDialect> = Arc::new(SparkDialect);
    let session = ReparkSession::builder()
        .with_extension(Arc::new(SparkExtension))
        .with_sql_dialect(dialect)
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .build()
        .expect("spark session");
    session
        .register_memory_catalog("ice", warehouse.path().to_str().expect("utf8"))
        .await
        .expect("catalog");
    run(&session, "CREATE SCHEMA ice.ns").await;
    let mut failures = Vec::new();
    for case in cases() {
        let table = format!("ice.ns.{}", case.name);
        let target = if case.branch {
            format!("{table}.branch_b")
        } else {
            table.clone()
        };
        let partitioned = if case.partitioned {
            "PARTITIONED BY (cat) "
        } else {
            ""
        };
        let mut statements = vec![format!(
            "CREATE TABLE {table} (id BIGINT, data STRING, cat STRING) USING iceberg {partitioned}\
             TBLPROPERTIES ('format-version'='{}', 'write.delete.mode'='{mode}', \
             'write.update.mode'='{mode}', 'write.merge.mode'='{mode}')",
            case.version,
            mode = case.mode,
        )];
        if case.seeded {
            statements.push(format!("INSERT INTO {table} {SEED}"));
        }
        if case.branch {
            statements.push(format!("ALTER TABLE {table} CREATE BRANCH b"));
        }
        statements.extend(case.before.map(|before| before.replace("{R}", &target)));
        for statement in &statements {
            run(&session, statement).await;
        }
        let statement = case.statement.replace("{R}", &target);
        run(&session, &statement).await;
        let reference = if case.branch { "b" } else { "main" };
        let (chain, files) = observed(&session, case.name, reference).await;
        if chain != case.chain || files != case.files {
            failures.push(format!("{statement}: {chain:?} {files:?}"));
        }
        if case.branch && observed(&session, case.name, "main").await.0 != ["append"] {
            failures.push(format!("{statement}: main moved"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
