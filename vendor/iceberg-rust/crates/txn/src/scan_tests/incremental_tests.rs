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

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::BufReader;

use futures::TryStreamExt;
use repark_iceberg_catalog::catalog::Catalog;
use repark_iceberg_catalog::catalog::memory::fixtures::new_memory_catalog;
use repark_iceberg_error::ErrorKind;
use repark_iceberg_format::catalog::{TableCreation, TableIdent};
use repark_iceberg_format::expr::Reference;
use repark_iceberg_format::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, Literal,
    Operation, Struct, TableMetadata,
};
use repark_iceberg_read::scan::{ChangelogOperation, ChangelogScanTask, ChangelogTaskKind};
use repark_iceberg_scan::scan::IncrementalChangelogScan;
use repark_iceberg_scan::scan::incremental::fixtures::planned_paths;
use repark_iceberg_scan::table::Table;

use crate::transaction::{ApplyTransactionAction, Transaction};

/// Create a V3 table partitioned by identity(x) from `TableMetadataV3ValidMinimal`
/// (schema `x, y, z` longs, spec id 0). Copied because the `transaction/` helper is private.
async fn make_minimal_table(catalog: &impl Catalog) -> Table {
    let table_ident =
        TableIdent::from_strs([format!("ns-{}", uuid::Uuid::new_v4()), "t".to_string()]).unwrap();
    catalog
        .create_namespace(table_ident.namespace(), HashMap::new())
        .await
        .unwrap();

    let file = File::open(format!(
        "{}/testdata/table_metadata/TableMetadataV3ValidMinimal.json",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    let base_metadata = serde_json::from_reader::<_, TableMetadata>(BufReader::new(file)).unwrap();

    let table_creation = TableCreation::builder()
        .schema((**base_metadata.current_schema()).clone())
        .partition_spec((**base_metadata.default_partition_spec()).clone())
        .sort_order((**base_metadata.default_sort_order()).clone())
        .name(table_ident.name().to_string())
        .format_version(FormatVersion::V3)
        .build();

    catalog
        .create_table(table_ident.namespace(), table_creation)
        .await
        .unwrap()
}

/// Build a data file routed to partition `x = part_value`, spec id 0.
fn data_file(path: &str, part_value: i64) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(100)
        .record_count(1)
        .partition_spec_id(0)
        .partition(Struct::from_iter([Some(Literal::long(part_value))]))
        .build()
        .unwrap()
}

/// Append the given files in a single fast-append commit and return the updated table.
async fn append_files(catalog: &impl Catalog, table: &Table, files: Vec<DataFile>) -> Table {
    let tx = Transaction::new(table);
    let action = tx.fast_append().add_data_files(files);
    let tx = action.apply(tx).unwrap();
    tx.commit(catalog).await.unwrap()
}

/// CORE: from=S0(exclusive) to=S2 returns the S1 and S2 files only, never S0's.
#[tokio::test]
async fn test_incremental_append_returns_appends_in_range_excluding_from() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("s2.parquet", 1)]).await;
    let s2 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s2)
        .build()
        .unwrap();

    let paths = planned_paths(&scan).await;
    assert_eq!(
        paths,
        HashSet::from(["s1.parquet".to_string(), "s2.parquet".to_string()]),
        "should return only S1 + S2 appended files, not S0's"
    );
}

/// EXCLUSIVE-FROM BOUNDARY: from=S1(exclusive) to=S2 returns S2's file only.
/// Mutation: an inclusive walk adds S1's file.
#[tokio::test]
async fn test_incremental_append_from_is_exclusive() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("s2.parquet", 1)]).await;
    let s2 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s1)
        .to_snapshot_id(s2)
        .build()
        .unwrap();

    let paths = planned_paths(&scan).await;
    assert_eq!(
        paths,
        HashSet::from(["s2.parquet".to_string()]),
        "exclusive from=S1 must exclude S1's own file"
    );
}

/// INCLUSIVE-FROM: from=S1(inclusive) to=S2 returns both, so the bound resolved to S0.
#[tokio::test]
async fn test_incremental_append_from_inclusive_includes_from_snapshot() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("s2.parquet", 1)]).await;
    let s2 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_append_scan()
        .from_snapshot_id_inclusive(s1)
        .to_snapshot_id(s2)
        .build()
        .unwrap();

    let paths = planned_paths(&scan).await;
    assert_eq!(
        paths,
        HashSet::from(["s1.parquet".to_string(), "s2.parquet".to_string()]),
        "inclusive from=S1 must include S1's own file"
    );
}

/// FROM == TO (exclusive): `isParentAncestorOf` rejects it, as Java does.
#[tokio::test]
async fn test_incremental_append_from_equals_to_exclusive_is_rejected() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let result = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s1)
        .to_snapshot_id(s1)
        .build();
    assert!(
        result.is_err(),
        "from == to (exclusive) must be rejected: a snapshot is not its own parent ancestor"
    );
}

/// EMPTY RANGE: the only snapshot in `(from, to]` is an OVERWRITE, so zero tasks plan.
#[tokio::test]
async fn test_incremental_append_range_with_no_append_snapshots_is_empty() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![
        data_file("a.parquet", 1),
        data_file("b.parquet", 1),
    ])
    .await;
    let s0 = table.metadata().current_snapshot_id().unwrap();

    let tx = Transaction::new(&table);
    let action = tx
        .overwrite_files()
        .delete_file("a.parquet")
        .add_file(data_file("c.parquet", 1));
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .build()
        .unwrap();

    let paths = planned_paths(&scan).await;
    assert!(
        paths.is_empty(),
        "a range whose only snapshot is an overwrite plans zero tasks"
    );
}

/// APPEND-ONLY: the scan excludes an OVERWRITE snapshot in the range.
/// Mutation: dropping the `Operation::Append` filter returns the overwrite's added file.
#[tokio::test]
async fn test_incremental_append_excludes_overwrite_snapshot() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("a.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("b.parquet", 1)]).await;

    let tx = Transaction::new(&table);
    let action = tx
        .overwrite_files()
        .delete_file("b.parquet")
        .add_file(data_file("c.parquet", 1));
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s2 = table.metadata().current_snapshot_id().unwrap();

    // The S2 snapshot must be an OVERWRITE (delete + add).
    assert_eq!(
        table
            .metadata()
            .snapshot_by_id(s2)
            .unwrap()
            .summary()
            .operation,
        repark_iceberg_format::spec::Operation::Overwrite,
        "S2 must be an overwrite for this test to be meaningful"
    );

    let scan = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s2)
        .build()
        .unwrap();

    let paths = planned_paths(&scan).await;
    assert_eq!(
        paths,
        HashSet::from(["b.parquet".to_string()]),
        "only the APPEND (S1) file b is returned; the OVERWRITE (S2) file c is excluded"
    );
}

/// FILTER PRUNES BY PARTITION: `with_filter(x == 10)` prunes the x = 20 file.
#[tokio::test]
async fn test_incremental_append_with_filter_prunes_by_partition() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("base.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![
        data_file("x10.parquet", 10),
        data_file("x20.parquet", 20),
    ])
    .await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .with_filter(Reference::new("x").equal_to(Datum::long(10)))
        .build()
        .unwrap();

    let paths = planned_paths(&scan).await;
    assert_eq!(
        paths,
        HashSet::from(["x10.parquet".to_string()]),
        "filter x == 10 must prune the x = 20 appended file"
    );
}

/// DEFAULT to=current: with `to_snapshot_id` unset, from=S0(excl) returns S1 and S2.
#[tokio::test]
async fn test_incremental_append_to_defaults_to_current_snapshot() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("s2.parquet", 1)]).await;

    let scan = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s0)
        .build()
        .unwrap();

    assert_eq!(
        scan.to_snapshot_id(),
        table.metadata().current_snapshot_id(),
        "unset to_snapshot_id must default to the current snapshot"
    );

    let paths = planned_paths(&scan).await;
    assert_eq!(
        paths,
        HashSet::from(["s1.parquet".to_string(), "s2.parquet".to_string()]),
        "default to=current returns the appends after S0"
    );
}

/// WHOLE LINEAGE: with no `from`, the scan walks to the root of the current lineage.
#[tokio::test]
async fn test_incremental_append_no_from_scans_whole_lineage() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("s2.parquet", 1)]).await;

    let scan = table.incremental_append_scan().build().unwrap();

    let paths = planned_paths(&scan).await;
    assert_eq!(
        paths,
        HashSet::from([
            "s0.parquet".to_string(),
            "s1.parquet".to_string(),
            "s2.parquet".to_string(),
        ]),
        "no from bound returns every appended file in the lineage"
    );
}

/// EMPTY TABLE: a table with no snapshots plans zero tasks.
#[tokio::test]
async fn test_incremental_append_empty_table_is_empty() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let scan = table.incremental_append_scan().build().unwrap();
    let paths = planned_paths(&scan).await;
    assert!(paths.is_empty(), "an empty table plans zero tasks");
}

/// VALIDATION: a non-ancestor exclusive `from` is rejected.
#[tokio::test]
async fn test_incremental_append_rejects_non_ancestor_from() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let result = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s1)
        .to_snapshot_id(s0)
        .build();
    assert!(
        result.is_err(),
        "a from that is not a parent ancestor of to must be rejected"
    );
}

/// ADDED-MANIFEST FILTER: S0 appends a, S1 appends b, and (S0, S1] holds b only, though
/// S1 carries S0's manifest forward.
/// Mutation: dropping the `added_snapshot_id == snapshot_id` filter returns a too.
#[tokio::test]
async fn test_incremental_append_only_counts_snapshots_own_added_manifests() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("a.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("b.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .build()
        .unwrap();

    let paths = planned_paths(&scan).await;
    assert_eq!(
        paths,
        HashSet::from(["b.parquet".to_string()]),
        "only S1's own added manifest (b) counts; S0's carried-forward manifest (a) does not"
    );
}

// ===== IncrementalChangelogScan tests =====

/// A position-delete file for partition `x = part_value`, shaped as a deletion vector to
/// pass the V3 format gate. It is manifest-only: no puffin file exists.
fn synthetic_position_delete_file(path: &str, referenced_path: &str, part_value: i64) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Puffin)
        .file_size_in_bytes(100)
        .record_count(1)
        .partition_spec_id(0)
        .partition(Struct::from_iter([Some(Literal::long(part_value))]))
        .referenced_data_file(Some(referenced_path.to_string()))
        .content_offset(Some(4))
        .content_size_in_bytes(Some(40))
        .build()
        .unwrap()
}

/// An equality-delete file for partition `x = part_value`, equality field `x`. An eq
/// delete is PARTITION-scoped, so two on different snapshots both apply to one data file.
fn synthetic_equality_delete_file(path: &str, part_value: i64) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::EqualityDeletes)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(100)
        .record_count(1)
        .partition_spec_id(0)
        .partition(Struct::from_iter([Some(Literal::long(part_value))]))
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap()
}

/// Collect the changelog tasks a scan plans (path, operation, ordinal, commit id).
async fn changelog_tasks(scan: &IncrementalChangelogScan) -> Vec<ChangelogScanTask> {
    scan.plan_files()
        .await
        .expect("plan_files should succeed")
        .try_collect()
        .await
        .expect("collecting changelog tasks should succeed")
}

/// Index the changelog tasks by data-file path for per-file assertions.
fn by_path(tasks: &[ChangelogScanTask]) -> HashMap<String, &ChangelogScanTask> {
    tasks
        .iter()
        .map(|task| (task.data_file_path().to_string(), task))
        .collect()
}

/// CORE: two APPEND snapshots give INSERT tasks at ordinal 0 and 1, oldest first, each
/// stamped with the adding snapshot. Mutation: newest = 0 flips both ordinals.
#[tokio::test]
async fn test_changelog_two_appends_assigns_ordinals_oldest_first() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("base.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("a.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("b.parquet", 1)]).await;
    let s2 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s2)
        .build()
        .unwrap();

    let tasks = changelog_tasks(&scan).await;
    let by_path = by_path(&tasks);
    assert_eq!(
        by_path.keys().cloned().collect::<HashSet<_>>(),
        HashSet::from(["a.parquet".to_string(), "b.parquet".to_string()]),
        "only the two appends after S0 are in the changelog"
    );

    let task_a = by_path["a.parquet"];
    assert_eq!(task_a.operation(), ChangelogOperation::Insert);
    assert_eq!(
        task_a.change_ordinal(),
        0,
        "S1 is the oldest in range → ordinal 0"
    );
    assert_eq!(task_a.commit_snapshot_id(), s1);

    let task_b = by_path["b.parquet"];
    assert_eq!(task_b.operation(), ChangelogOperation::Insert);
    assert_eq!(task_b.change_ordinal(), 1, "S2 follows S1 → ordinal 1");
    assert_eq!(task_b.commit_snapshot_id(), s2);
}

/// DELETE OPERATION: a snapshot that removes a live file, by a `Deleted` manifest entry
/// rather than a delete-FILE manifest, gives a DELETE task and an INSERT for its new file.
/// Mutation: mapping Deleted to Insert fails the operation assert.
#[tokio::test]
async fn test_changelog_overwrite_emits_delete_for_removed_file() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![
        data_file("a.parquet", 1),
        data_file("b.parquet", 1),
    ])
    .await;
    let s0 = table.metadata().current_snapshot_id().unwrap();

    let tx = Transaction::new(&table);
    let action = tx
        .overwrite_files()
        .delete_file("a.parquet")
        .add_file(data_file("c.parquet", 1));
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .build()
        .unwrap();

    let tasks = changelog_tasks(&scan).await;
    let by_path = by_path(&tasks);

    assert_eq!(
        by_path.keys().cloned().collect::<HashSet<_>>(),
        HashSet::from(["a.parquet".to_string(), "c.parquet".to_string()]),
        "the overwrite's removed (a) + added (c) files are the changelog; b is untouched"
    );

    let deleted = by_path["a.parquet"];
    assert_eq!(
        deleted.operation(),
        ChangelogOperation::Delete,
        "the removed file a is a DELETE change"
    );
    assert_eq!(
        deleted.kind(),
        ChangelogTaskKind::DeletedDataFile,
        "a whole-file removal is Java's DeletedDataFileScanTask"
    );
    assert_eq!(deleted.commit_snapshot_id(), s1);
    assert_eq!(deleted.change_ordinal(), 0);

    let added = by_path["c.parquet"];
    assert_eq!(
        added.operation(),
        ChangelogOperation::Insert,
        "the added file c is an INSERT change"
    );
    assert_eq!(
        added.kind(),
        ChangelogTaskKind::AddedRows,
        "a whole-file addition is Java's AddedRowsScanTask"
    );
    assert_eq!(added.commit_snapshot_id(), s1);
}

/// REPLACE EXCLUSION: S0 appends a and b, S1 rewrites them to c, and (S0, S1] is EMPTY.
/// Mutation: including Replace snapshots surfaces c, plus a and b as deletes.
#[tokio::test]
async fn test_changelog_excludes_replace_snapshot() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let file_a = data_file("a.parquet", 1);
    let file_b = data_file("b.parquet", 1);
    let table = append_files(&catalog, &table, vec![file_a.clone(), file_b.clone()]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();

    let tx = Transaction::new(&table);
    let action = tx.rewrite_files(vec![file_a, file_b], vec![data_file("c.parquet", 1)]);
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s1 = table.metadata().current_snapshot_id().unwrap();

    assert_eq!(
        table
            .metadata()
            .snapshot_by_id(s1)
            .unwrap()
            .summary()
            .operation,
        Operation::Replace,
        "the rewrite must be a Replace for this test to be meaningful"
    );

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .build()
        .unwrap();

    let tasks = changelog_tasks(&scan).await;
    assert!(
        tasks.is_empty(),
        "a Replace (compaction) snapshot contributes no changelog tasks, got: {:?}",
        tasks.iter().map(|t| t.data_file_path()).collect::<Vec<_>>()
    );
}

/// DELETE-MANIFEST GUARD: a range referencing a row-level DELETE manifest is rejected
/// with `FeatureUnsupported`, as Java rejects it.
/// Mutation: dropping the check lets `plan_files` return Ok.
#[tokio::test]
async fn test_changelog_rejects_range_with_delete_manifest() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("a.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();

    // S1 adds a position-delete file → its manifest list carries a DELETE manifest.
    let tx = Transaction::new(&table);
    let action = tx
        .row_delta()
        .add_deletes(vec![synthetic_position_delete_file(
            "a-pos-del.puffin",
            "a.parquet",
            1,
        )]);
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .build()
        .unwrap();

    let result = scan.plan_files().await;
    let error = result
        .err()
        .expect("a range with a delete manifest must error");
    assert_eq!(
        error.kind(),
        ErrorKind::FeatureUnsupported,
        "a delete-manifest range is FeatureUnsupported, got: {error}"
    );
}

/// FILTER PRUNES BY PARTITION: `with_filter(x == 10)` drops the x = 20 file from the
/// changelog and keeps x = 10.
#[tokio::test]
async fn test_changelog_with_filter_prunes_by_partition() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("base.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![
        data_file("x10.parquet", 10),
        data_file("x20.parquet", 20),
    ])
    .await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .with_filter(Reference::new("x").equal_to(Datum::long(10)))
        .build()
        .unwrap();

    let tasks = changelog_tasks(&scan).await;
    let paths: HashSet<String> = tasks
        .iter()
        .map(|task| task.data_file_path().to_string())
        .collect();
    assert_eq!(
        paths,
        HashSet::from(["x10.parquet".to_string()]),
        "filter x == 10 must prune the x = 20 appended file from the changelog"
    );
}

/// FROM == TO (inclusive): the range resolves to `(to's parent, to]`, so the changelog
/// holds `to`'s own changes.
#[tokio::test]
async fn test_changelog_from_equals_to_inclusive_is_only_to_change() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_inclusive(s1)
        .to_snapshot_id(s1)
        .build()
        .unwrap();

    let tasks = changelog_tasks(&scan).await;
    let paths: HashSet<String> = tasks
        .iter()
        .map(|task| task.data_file_path().to_string())
        .collect();
    assert_eq!(
        paths,
        HashSet::from(["s1.parquet".to_string()]),
        "inclusive from == to returns only that snapshot's own change"
    );
    assert_eq!(
        tasks[0].change_ordinal(),
        0,
        "the single snapshot is ordinal 0"
    );
}

/// EMPTY RANGE: `from == to` EXCLUSIVE fails `isParentAncestorOf`, so the builder errors,
/// as Java does. The Replace-only range above is the runtime-empty case.
#[tokio::test]
async fn test_changelog_from_equals_to_exclusive_is_rejected() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let result = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s1)
        .to_snapshot_id(s1)
        .build();
    assert!(
        result.is_err(),
        "from == to (exclusive) must be rejected: a snapshot is not its own parent ancestor"
    );
}

/// CARRIED-FORWARD ENTRY: S0 appends a, S1 appends b, and (S0, S1] holds b at ordinal 0
/// only. It pins that the scan reads a snapshot's OWN added manifests.
#[tokio::test]
async fn test_changelog_only_reads_snapshots_own_added_manifests() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("a.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("b.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .build()
        .unwrap();

    let tasks = changelog_tasks(&scan).await;
    assert_eq!(
        tasks.len(),
        1,
        "only S1's own added file b is in the (S0, S1] changelog"
    );
    assert_eq!(tasks[0].data_file_path(), "b.parquet");
    assert_eq!(tasks[0].operation(), ChangelogOperation::Insert);
    assert_eq!(tasks[0].change_ordinal(), 0);
    assert_eq!(tasks[0].commit_snapshot_id(), s1);
}

// ===== ENGINE-FIRST row-level changelog tests (`with_row_level_deletes(true)`) =====

/// One sortable row per task, so whole plans compare as sets: `(path, kind, operation,
/// ordinal, commit snapshot, added deletes, existing deletes, embedded task deletes)`.
type TaskTuple = (
    String,
    &'static str,
    &'static str,
    i32,
    i64,
    Vec<String>,
    Vec<String>,
    Vec<String>,
);

fn task_tuple(task: &ChangelogScanTask) -> TaskTuple {
    let kind_token = match task.kind() {
        ChangelogTaskKind::AddedRows => "ADDED_ROWS",
        ChangelogTaskKind::DeletedDataFile => "DELETED_DATA_FILE",
        ChangelogTaskKind::DeletedRows => "DELETED_ROWS",
    };
    let op_token = match task.operation() {
        ChangelogOperation::Insert => "INSERT",
        ChangelogOperation::Delete => "DELETE",
        ChangelogOperation::UpdateBefore => "UPDATE_BEFORE",
        ChangelogOperation::UpdateAfter => "UPDATE_AFTER",
    };
    (
        task.data_file_path().to_string(),
        kind_token,
        op_token,
        task.change_ordinal(),
        task.commit_snapshot_id(),
        task.added_deletes()
            .iter()
            .map(|d| d.file_path.clone())
            .collect(),
        task.existing_deletes()
            .iter()
            .map(|d| d.file_path.clone())
            .collect(),
        task.file_scan_task()
            .deletes
            .iter()
            .map(|d| d.file_path.clone())
            .collect(),
    )
}

fn sorted_task_tuples(tasks: &[ChangelogScanTask]) -> Vec<TaskTuple> {
    let mut tuples: Vec<TaskTuple> = tasks.iter().map(task_tuple).collect();
    tuples.sort();
    tuples
}

/// The Java `DeletedDataFileScanTask` javadoc chain, end to end. S0 appends a+b, S1
/// appends c, S2 adds a DV referencing a, S3 removes a and adds d, so (S0, S3] emits:
///
/// | File | Task | Ordinal | Commit | Deletes |
/// |---|---|---|---|---|
/// | c | AddedRows | 0 | S1 | none |
/// | a | DeletedRows | 1 | S2 | added = the S2 DV |
/// | a | DeletedDataFile | 2 | S3 | existing = the S2 DV |
/// | d | AddedRows | 2 | S3 | none |
/// | b | none | | | the DV is path-scoped to a |
///
/// Pins that a MoR-delete snapshot plans under the flag, that a DeletedRows task carries
/// the ADDED deletes only, and that the DEFAULT mode still rejects this range.
#[tokio::test]
async fn test_changelog_row_level_merge_on_read_chain_emits_java_taxonomy_tasks() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![
        data_file("a.parquet", 1),
        data_file("b.parquet", 1),
    ])
    .await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("c.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let tx = Transaction::new(&table);
    let action = tx
        .row_delta()
        .add_deletes(vec![synthetic_position_delete_file(
            "a-dv.puffin",
            "a.parquet",
            1,
        )]);
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s2 = table.metadata().current_snapshot_id().unwrap();

    let tx = Transaction::new(&table);
    let action = tx
        .overwrite_files()
        .delete_file("a.parquet")
        .add_file(data_file("d.parquet", 1));
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s3 = table.metadata().current_snapshot_id().unwrap();

    // The opt-in must not remove the Java 1.10.0 rejection surface.
    let default_scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s3)
        .build()
        .unwrap();
    let default_error = default_scan
        .plan_files()
        .await
        .err()
        .expect("the default data-file changelog must reject a MoR-delete range");
    assert_eq!(
        default_error.kind(),
        ErrorKind::FeatureUnsupported,
        "default-mode rejection classification must stay FeatureUnsupported"
    );

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s3)
        .with_row_level_deletes(true)
        .build()
        .unwrap();
    let tasks = changelog_tasks(&scan).await;

    let dv = vec!["a-dv.puffin".to_string()];
    let expected: Vec<TaskTuple> = {
        let mut expected = vec![
            (
                "c.parquet".to_string(),
                "ADDED_ROWS",
                "INSERT",
                0,
                s1,
                vec![],
                vec![],
                vec![],
            ),
            (
                "a.parquet".to_string(),
                "DELETED_ROWS",
                "DELETE",
                1,
                s2,
                dv.clone(),
                vec![],
                vec![],
            ),
            (
                "a.parquet".to_string(),
                "DELETED_DATA_FILE",
                "DELETE",
                2,
                s3,
                vec![],
                dv.clone(),
                dv.clone(),
            ),
            (
                "d.parquet".to_string(),
                "ADDED_ROWS",
                "INSERT",
                2,
                s3,
                vec![],
                vec![],
                vec![],
            ),
        ];
        expected.sort();
        expected
    };

    assert_eq!(
        sorted_task_tuples(&tasks),
        expected,
        "the row-level changelog must emit exactly the Java taxonomy task split"
    );
}

/// ADDED-vs-PREEXISTING SPLIT: a DeletedRows task carries the deletes its commit snapshot
/// ADDED; an earlier snapshot's delete lands in `existing_deletes`, whose records must not
/// appear in the changelog. S0 appends a, S1 adds eq-delete E1, S2 adds E2, and (S1, S2]
/// holds one task with added = [E2] and existing = [E1].
/// Mutation: routing pre-existing deletes into `added_deletes` fails the exact lists.
#[tokio::test]
async fn test_changelog_row_level_deleted_rows_splits_added_vs_preexisting_deletes() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("a.parquet", 1)]).await;

    let tx = Transaction::new(&table);
    let action = tx
        .row_delta()
        .add_deletes(vec![synthetic_equality_delete_file("e1-eq-del.parquet", 1)]);
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let tx = Transaction::new(&table);
    let action = tx
        .row_delta()
        .add_deletes(vec![synthetic_equality_delete_file("e2-eq-del.parquet", 1)]);
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s2 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s1)
        .to_snapshot_id(s2)
        .with_row_level_deletes(true)
        .build()
        .unwrap();
    let tasks = changelog_tasks(&scan).await;

    assert_eq!(
        sorted_task_tuples(&tasks),
        vec![(
            "a.parquet".to_string(),
            "DELETED_ROWS",
            "DELETE",
            0,
            s2,
            vec!["e2-eq-del.parquet".to_string()],
            vec!["e1-eq-del.parquet".to_string()],
            // The embedded task applies the EXISTING deletes, so rows deleted before S2
            // do not re-surface. The added deletes are the engine's selector.
            vec!["e1-eq-del.parquet".to_string()],
        )],
        "added_deletes must carry ONLY the S2-added delete; the S1 delete is existing"
    );
}

/// SAME-SNAPSHOT FOLD: deletes committed in the same snapshot as the file they match fold
/// into that file's AddedRows task, and must not also produce a DeletedRows task.
/// Mutation: dropping the added-by-this-snapshot exclusion emits a second task for f.
#[tokio::test]
async fn test_changelog_row_level_same_snapshot_deletes_fold_into_added_rows_task() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("base.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();

    let tx = Transaction::new(&table);
    let action = tx
        .row_delta()
        .add_data_files(vec![data_file("f.parquet", 1)])
        .add_deletes(vec![synthetic_position_delete_file(
            "f-dv.puffin",
            "f.parquet",
            1,
        )]);
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .with_row_level_deletes(true)
        .build()
        .unwrap();
    let tasks = changelog_tasks(&scan).await;

    assert_eq!(
        sorted_task_tuples(&tasks),
        vec![(
            "f.parquet".to_string(),
            "ADDED_ROWS",
            "INSERT",
            0,
            s1,
            vec!["f-dv.puffin".to_string()],
            vec![],
            // Reading the AddedRows task applies the folded deletes, giving net rows.
            vec!["f-dv.puffin".to_string()],
        )],
        "the same-snapshot DV folds into f's AddedRows task; no DeletedRows task, \
         and base.parquet (untouched by the path-scoped DV) contributes nothing"
    );
}

/// CONTROL: pure-append output is IDENTICAL with the row-level flag on or off.
/// Mutation: any change to ordinals, commit ids, task kinds or delete attachments in the
/// append path breaks the tuple-for-tuple equality.
#[tokio::test]
async fn test_changelog_row_level_flag_on_pure_append_range_matches_default_output() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let table = append_files(&catalog, &table, vec![data_file("base.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("a.parquet", 1)]).await;
    let table = append_files(&catalog, &table, vec![data_file("b.parquet", 1)]).await;
    let s2 = table.metadata().current_snapshot_id().unwrap();

    let default_scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s2)
        .build()
        .unwrap();
    let row_level_scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s2)
        .with_row_level_deletes(true)
        .build()
        .unwrap();

    let default_tuples = sorted_task_tuples(&changelog_tasks(&default_scan).await);
    let row_level_tuples = sorted_task_tuples(&changelog_tasks(&row_level_scan).await);

    assert_eq!(
        default_tuples.len(),
        2,
        "the control range must actually plan the two appended files"
    );
    assert_eq!(
        default_tuples, row_level_tuples,
        "a pure-append range must plan identically with the row-level flag on"
    );
    assert!(
        row_level_tuples
            .iter()
            .all(|(_, kind, op, _, _, added, existing, task_deletes)| {
                *kind == "ADDED_ROWS"
                    && *op == "INSERT"
                    && added.is_empty()
                    && existing.is_empty()
                    && task_deletes.is_empty()
            }),
        "pure appends are AddedRows/INSERT tasks with no delete attachments"
    );
}

/// ORDINALS SKIP EXCLUDED SNAPSHOTS: Java assigns ordinals over the FILTERED snapshots,
/// so the compaction in S1 consumes none and e lands at ordinal 0.
/// Mutation: assigning ordinals before the Replace exclusion gives e ordinal 1.
#[tokio::test]
async fn test_changelog_replace_snapshot_consumes_no_ordinal() {
    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;

    let file_a = data_file("a.parquet", 1);
    let table = append_files(&catalog, &table, vec![file_a.clone()]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();

    let tx = Transaction::new(&table);
    let action = tx.rewrite_files(vec![file_a], vec![data_file("c.parquet", 1)]);
    let tx = action.apply(tx).unwrap();
    let table = tx.commit(&catalog).await.unwrap();
    assert_eq!(
        table
            .metadata()
            .current_snapshot()
            .unwrap()
            .summary()
            .operation,
        Operation::Replace,
        "the rewrite must be a Replace for this test to be meaningful"
    );

    let table = append_files(&catalog, &table, vec![data_file("e.parquet", 1)]).await;
    let s2 = table.metadata().current_snapshot_id().unwrap();

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s2)
        .build()
        .unwrap();
    let tasks = changelog_tasks(&scan).await;

    assert_eq!(tasks.len(), 1, "only the S2 append is in the changelog");
    assert_eq!(tasks[0].data_file_path(), "e.parquet");
    assert_eq!(
        tasks[0].change_ordinal(),
        0,
        "ordinals are assigned over the FILTERED snapshots — the excluded Replace \
         consumes no ordinal"
    );
    assert_eq!(tasks[0].commit_snapshot_id(), s2);
}

// ===== Event listeners: a REAL incremental scan genuinely fires an `IncrementalScanEvent` =====

struct IncEventRecorder {
    sink: std::sync::Arc<std::sync::Mutex<Vec<repark_iceberg_scan::events::IncrementalScanEvent>>>,
}
impl repark_iceberg_scan::events::Listener<repark_iceberg_scan::events::IncrementalScanEvent>
    for IncEventRecorder
{
    fn notify(&self, event: &repark_iceberg_scan::events::IncrementalScanEvent) {
        self.sink.lock().unwrap().push(event.clone());
    }
}

/// Risk: the emit is wired but never fires, or resolves `from` wrong. Pins one
/// `IncrementalScanEvent` with that id, `inclusive = false`, the `to`, and the name.
#[tokio::test]
async fn test_real_incremental_append_from_present_fires_exclusive_event() {
    let _guard = repark_iceberg_scan::events::test_support::lock();

    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;
    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let sink = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    repark_iceberg_scan::events::register::<repark_iceberg_scan::events::IncrementalScanEvent>(
        std::sync::Arc::new(IncEventRecorder { sink: sink.clone() }),
    );

    let scan = table
        .incremental_append_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .build()
        .unwrap();
    let _paths = planned_paths(&scan).await;

    let events = sink.lock().unwrap();
    assert_eq!(events.len(), 1, "one IncrementalScanEvent per plan");
    let event = &events[0];
    assert_eq!(event.from_snapshot_id(), s0);
    assert_eq!(event.to_snapshot_id(), s1);
    assert!(
        !event.is_from_snapshot_inclusive(),
        "an explicit exclusive `from` is NOT inclusive"
    );
    assert_eq!(event.table_name(), &table.identifier().to_string());
}

/// Risk: an absent `from` resolves to the wrong lower bound or inclusive flag. Java
/// gives `(oldestAncestorOf(to), inclusive = true)`. Pins the history root S0 and `true`.
#[tokio::test]
async fn test_real_incremental_append_from_absent_fires_oldest_ancestor_inclusive() {
    let _guard = repark_iceberg_scan::events::test_support::lock();

    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;
    let table = append_files(&catalog, &table, vec![data_file("s0.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("s1.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let sink = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    repark_iceberg_scan::events::register::<repark_iceberg_scan::events::IncrementalScanEvent>(
        std::sync::Arc::new(IncEventRecorder { sink: sink.clone() }),
    );

    let scan = table
        .incremental_append_scan()
        .to_snapshot_id(s1)
        .build()
        .unwrap();
    let _paths = planned_paths(&scan).await;

    let events = sink.lock().unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(
        event.from_snapshot_id(),
        s0,
        "absent `from` resolves to the oldest ancestor (history root)"
    );
    assert_eq!(event.to_snapshot_id(), s1);
    assert!(
        event.is_from_snapshot_inclusive(),
        "absent `from` is inclusive of the oldest ancestor"
    );
}

/// Risk: the changelog scan does not fire the `IncrementalScanEvent`, though Java fires
/// it from the shared `BaseIncrementalScan.planFiles`. Pins that it fires.
#[tokio::test]
async fn test_real_changelog_scan_fires_incremental_event() {
    let _guard = repark_iceberg_scan::events::test_support::lock();

    let catalog = new_memory_catalog().await;
    let table = make_minimal_table(&catalog).await;
    let table = append_files(&catalog, &table, vec![data_file("a.parquet", 1)]).await;
    let s0 = table.metadata().current_snapshot_id().unwrap();
    let table = append_files(&catalog, &table, vec![data_file("b.parquet", 1)]).await;
    let s1 = table.metadata().current_snapshot_id().unwrap();

    let sink = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    repark_iceberg_scan::events::register::<repark_iceberg_scan::events::IncrementalScanEvent>(
        std::sync::Arc::new(IncEventRecorder { sink: sink.clone() }),
    );

    let scan = table
        .incremental_changelog_scan()
        .from_snapshot_id_exclusive(s0)
        .to_snapshot_id(s1)
        .build()
        .unwrap();
    let _tasks = changelog_tasks(&scan).await;

    let events = sink.lock().unwrap();
    assert_eq!(
        events.len(),
        1,
        "the changelog scan fires the shared IncrementalScanEvent too"
    );
    assert_eq!(events[0].from_snapshot_id(), s0);
    assert_eq!(events[0].to_snapshot_id(), s1);
    assert!(!events[0].is_from_snapshot_inclusive());
}
