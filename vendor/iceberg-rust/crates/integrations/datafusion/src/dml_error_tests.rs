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
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch, RunArray, StringArray, UInt64Array,
};
use datafusion::arrow::compute::filter;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema as ArrowSchema};
use datafusion::arrow::error::ArrowError;
use datafusion::error::DataFusionError;
use iceberg::dml::{
    DmlError, InsertCommit, InsertMode, IsolationLevel, MatchedFiles, MergeOnReadDeleteKind,
    WRITE_OVERWRITE_ISOLATION_LEVEL, WrittenFiles, attach_lineage, commit_error, decode_file_path,
    decode_file_paths_batch, decode_position, dv_partitions_for, filter_lineage_columns,
    group_pairs_by_partition, matched_rows_per_file, merge_on_read_delete_kind,
    null_last_updated_where_true, overwrite_isolation_level, position_delete_batch_rows,
    push_deleted_pairs, push_updated_pairs, refuse_marked_operation_id, reordered_data_files,
    resolve_affected_data_files, table_prefix_batch, write_deletion_vectors,
    write_position_deletes,
};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, NestedField,
    PartitionSpec, PrimitiveType, Schema, Struct, TableProperties, Type,
    deserialize_data_file_from_json,
};
use iceberg::table::Table;
use iceberg::{Catalog, CatalogBuilder, Error, ErrorKind, NamespaceIdent, TableCreation};
use tempfile::TempDir;

use super::{dml_error, to_datafusion_error};

struct Case {
    site: &'static str,
    error: DmlError,
    expected: DataFusionError,
}

fn case(site: &'static str, error: DmlError, expected: DataFusionError) -> Case {
    Case {
        site,
        error,
        expected,
    }
}

fn failure<T>(site: &str, result: Result<T, DmlError>) -> DmlError {
    match result {
        Ok(_) => panic!("{site} succeeded"),
        Err(error) => error,
    }
}

fn variant(error: &DataFusionError) -> &'static str {
    match error {
        DataFusionError::Internal(_) => "Internal",
        DataFusionError::ArrowError(..) => "ArrowError",
        DataFusionError::Plan(_) => "Plan",
        DataFusionError::NotImplemented(_) => "NotImplemented",
        DataFusionError::Execution(_) => "Execution",
        DataFusionError::External(_) => "External",
        _ => "another variant",
    }
}

fn check(cases: Vec<Case>) -> usize {
    let count = cases.len();
    let mut mismatches = Vec::new();
    for Case {
        site,
        error,
        expected,
    } in cases
    {
        let actual = dml_error(error);
        if variant(&actual) != variant(&expected) || actual.to_string() != expected.to_string() {
            mismatches.push(format!(
                "{site}: expected {} `{expected}`, got {} `{actual}`",
                variant(&expected),
                variant(&actual)
            ));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    count
}

fn internal(text: &str) -> DataFusionError {
    DataFusionError::Internal(text.to_string())
}

fn plan(text: &str) -> DataFusionError {
    DataFusionError::Plan(text.to_string())
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter(columns).expect("batch")
}

fn strings(values: Vec<Option<&str>>) -> ArrayRef {
    Arc::new(StringArray::from(values))
}

fn ints(values: Vec<i32>) -> ArrayRef {
    Arc::new(Int32Array::from(values))
}

fn ree(run_ends: Vec<i32>, values: ArrayRef) -> ArrayRef {
    Arc::new(RunArray::<Int32Type>::try_new(&Int32Array::from(run_ends), &values).expect("ree"))
}

fn data_file(path: &str) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(1)
        .record_count(1)
        .partition_spec_id(0)
        .partition(Struct::empty())
        .build()
        .expect("data file")
}

fn table_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .expect("schema")
}

fn mask(values: Vec<bool>) -> BooleanArray {
    BooleanArray::from(values)
}

#[test]
fn every_dml_error_variant_maps_to_one_datafusion_variant() {
    let checked = check(vec![
        case(
            "Invariant",
            DmlError::Invariant("invariant-text".to_string()),
            internal("invariant-text"),
        ),
        case(
            "Arrow without context",
            DmlError::Arrow(ArrowError::ComputeError("arrow-text".to_string()), None),
            DataFusionError::ArrowError(
                Box::new(ArrowError::ComputeError("arrow-text".to_string())),
                None,
            ),
        ),
        case(
            "Arrow with context",
            DmlError::Arrow(
                ArrowError::ComputeError("arrow-text".to_string()),
                Some("context-text".to_string()),
            ),
            DataFusionError::ArrowError(
                Box::new(ArrowError::ComputeError("arrow-text".to_string())),
                Some("context-text".to_string()),
            ),
        ),
        case(
            "InvalidProperty",
            DmlError::InvalidProperty("property-text".to_string()),
            plan("property-text"),
        ),
        case(
            "Unsupported",
            DmlError::Unsupported("unsupported-text".to_string()),
            DataFusionError::NotImplemented("unsupported-text".to_string()),
        ),
        case(
            "Aborted",
            DmlError::Aborted("aborted-text".to_string()),
            DataFusionError::Execution("aborted-text".to_string()),
        ),
        case(
            "Iceberg",
            DmlError::Iceberg(Error::new(ErrorKind::DataInvalid, "iceberg-text")),
            to_datafusion_error(Error::new(ErrorKind::DataInvalid, "iceberg-text")),
        ),
    ]);
    assert_eq!(checked, 7);
}

#[test]
fn moved_delete_decode_sites_keep_variant_and_text() {
    let null_path = strings(vec![Some("a"), None]);
    let null_ree = ree(vec![1, 3], strings(vec![Some("a"), None]));
    let int_ree = ree(vec![2], ints(vec![7]));
    let sliced_null_ree = ree(vec![1, 3], strings(vec![Some("a"), None])).slice(1, 2);
    let int_column = ints(vec![1]);
    let null_position = Int64Array::from(vec![Some(4), None]);
    let checked = check(vec![
        case(
            "decode_file_path plain NULL",
            failure("decode", decode_file_path(&null_path, 1)),
            internal(
                "reserved _file column is NULL at row 1; a position delete cannot be keyed by an \
                 unknown data file",
            ),
        ),
        case(
            "decode_file_path REE NULL value",
            failure("decode", decode_file_path(&null_ree, 2)),
            internal(
                "reserved _file column is NULL at row 2; a position delete cannot be keyed by an \
                 unknown data file",
            ),
        ),
        case(
            "decode_file_path REE values not Utf8",
            failure("decode", decode_file_path(&int_ree, 0)),
            internal("_file REE values are not Utf8"),
        ),
        case(
            "decode_file_path column type",
            failure("decode", decode_file_path(&int_column, 0)),
            internal("unexpected _file column type: Int32"),
        ),
        case(
            "decode_position NULL",
            failure("decode", decode_position(&null_position, 1)),
            internal(
                "reserved _pos column is NULL at row 1; a position delete cannot be keyed by an \
                 unknown row position",
            ),
        ),
        case(
            "decode_file_paths_batch plain NULL",
            failure("decode", decode_file_paths_batch(&null_path)),
            internal(
                "reserved _file column is NULL at row 1; a position delete cannot be keyed by an \
                 unknown data file",
            ),
        ),
        case(
            "decode_file_paths_batch REE values not Utf8",
            failure("decode", decode_file_paths_batch(&int_ree)),
            internal("_file REE values are not Utf8"),
        ),
        case(
            "decode_file_paths_batch REE NULL run",
            failure("decode", decode_file_paths_batch(&null_ree)),
            internal(
                "reserved _file column is NULL at row 1; a position delete cannot be keyed by an \
                 unknown data file",
            ),
        ),
        case(
            "decode_file_paths_batch sliced REE NULL",
            failure("decode", decode_file_paths_batch(&sliced_null_ree)),
            internal(
                "reserved _file column is NULL at row 0; a position delete cannot be keyed by an \
                 unknown data file",
            ),
        ),
        case(
            "decode_file_paths_batch column type",
            failure("decode", decode_file_paths_batch(&int_column)),
            internal("unexpected _file column type: Int32"),
        ),
    ]);
    assert_eq!(checked, 10);
}

#[test]
fn moved_lineage_sites_keep_variant_and_text() {
    let row_ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let only_row_id = batch(vec![("_row_id", Arc::clone(&row_ids))]);
    let lineage = batch(vec![
        ("_row_id", Arc::clone(&row_ids)),
        (
            "_last_updated_sequence_number",
            Arc::new(Int64Array::from(vec![3, 4])),
        ),
    ]);
    let long_mask = mask(vec![true, false, true]);
    let filter_error = filter(&row_ids, &long_mask).expect_err("mask longer than column");
    let table_batch = batch(vec![("id", ints(vec![1, 2]))]);
    let three_ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let length_error = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("_row_id", DataType::Int64, true),
            Field::new("_last_updated_sequence_number", DataType::Int64, true),
        ])),
        vec![
            ints(vec![1, 2]),
            Arc::clone(&three_ids),
            Arc::clone(&three_ids),
        ],
    )
    .expect_err("columns of two lengths");
    let checked = check(vec![
        case(
            "filter_lineage_columns missing sequence number",
            failure(
                "filter_lineage_columns",
                filter_lineage_columns(&only_row_id, &mask(vec![true, true])),
            ),
            internal("scan projected _row_id without _last_updated_sequence_number"),
        ),
        case(
            "filter_lineage_columns row id filter",
            failure(
                "filter_lineage_columns",
                filter_lineage_columns(&lineage, &long_mask),
            ),
            DataFusionError::ArrowError(Box::new(filter_error), None),
        ),
        case(
            "null_last_updated_where_true type",
            failure(
                "null_last_updated_where_true",
                null_last_updated_where_true(strings(vec![Some("a")]), &mask(vec![true])),
            ),
            internal("_last_updated_sequence_number is not Int64"),
        ),
        case(
            "table_prefix_batch column count",
            failure("table_prefix_batch", table_prefix_batch(&table_batch, 2)),
            internal("write batch has 1 columns, expected at least 2 table columns"),
        ),
        case(
            "attach_lineage batch",
            failure(
                "attach_lineage",
                attach_lineage(table_batch.clone(), Arc::clone(&three_ids), three_ids),
            ),
            DataFusionError::ArrowError(Box::new(length_error), None),
        ),
    ]);
    assert_eq!(checked, 5);
}

#[test]
fn moved_written_file_sites_keep_variant_and_text() {
    let schema = Arc::new(table_schema());
    let spec = Arc::new(PartitionSpec::unpartition_spec());
    let partition_type = spec.partition_type(&schema).expect("partition type");
    let deserialize_error =
        deserialize_data_file_from_json("not-json", spec.spec_id(), &partition_type, &schema)
            .expect_err("not a data file");
    let add = |columns: Vec<(&str, ArrayRef)>| {
        let mut written = WrittenFiles::try_new(&spec, Arc::clone(&schema)).expect("written files");
        failure("add_batch", written.add_batch(&batch(columns)))
    };
    let index: ArrayRef = Arc::new(UInt64Array::from(vec![0]));
    let files = vec![data_file("file-a"), data_file("file-b")];
    let checked = check(vec![
        case(
            "add_batch missing data files",
            add(vec![("write_partition_index", Arc::clone(&index))]),
            internal("Expected 'data_files' column in input batch"),
        ),
        case(
            "add_batch data files type",
            add(vec![
                ("data_files", ints(vec![1])),
                ("write_partition_index", Arc::clone(&index)),
            ]),
            internal("Expected 'data_files' column to be StringArray"),
        ),
        case(
            "add_batch missing partition index",
            add(vec![("data_files", strings(vec![Some("a")]))]),
            internal("Expected 'write_partition_index' column in input batch"),
        ),
        case(
            "add_batch partition index type",
            add(vec![
                ("data_files", strings(vec![Some("a")])),
                ("write_partition_index", ints(vec![1])),
            ]),
            internal("Expected 'write_partition_index' column to be UInt64Array"),
        ),
        case(
            "add_batch NULL partition index",
            add(vec![
                ("data_files", strings(vec![Some("a")])),
                (
                    "write_partition_index",
                    Arc::new(UInt64Array::from(vec![None::<u64>])),
                ),
            ]),
            internal("Expected non-null 'write_partition_index' value"),
        ),
        case(
            "add_batch deserialize",
            add(vec![
                ("data_files", strings(vec![Some("not-json")])),
                ("write_partition_index", Arc::clone(&index)),
            ]),
            to_datafusion_error(deserialize_error),
        ),
        case(
            "reordered_data_files length",
            failure(
                "reordered_data_files",
                reordered_data_files(files.clone(), |mut files| {
                    files.pop();
                    files
                }),
            ),
            internal("data file commit order hook must return a permutation of its input files"),
        ),
        case(
            "reordered_data_files member",
            failure(
                "reordered_data_files",
                reordered_data_files(files, |_| vec![data_file("file-a"), data_file("file-c")]),
            ),
            internal("data file commit order hook must return a permutation of its input files"),
        ),
    ]);
    assert_eq!(checked, 8);
}

#[test]
fn moved_copy_on_write_and_position_sites_keep_variant_and_text() {
    let ids = batch(vec![("id", ints(vec![1]))]);
    let matched = |columns: Vec<(&str, ArrayRef)>| {
        failure(
            "MatchedFiles::add_batch",
            MatchedFiles::default().add_batch(&batch(columns)),
        )
    };
    let pairs = vec![("file-x".to_string(), 0_i64)];
    let pos: ArrayRef = Arc::new(Int64Array::from(vec![0]));
    let file = strings(vec![Some("file-x")]);
    let pushed = |columns: Vec<(&str, ArrayRef)>, deleted: bool| {
        let mut out = Vec::new();
        let batch = batch(columns);
        let result = if deleted {
            push_deleted_pairs(&batch, None, &mut out)
        } else {
            push_updated_pairs(&batch, &mask(vec![true]), &mut out)
        };
        failure("push pairs", result)
    };
    let checked = check(vec![
        case(
            "matched_rows_per_file missing file",
            failure(
                "matched_rows_per_file",
                matched_rows_per_file(&ids, &mask(vec![true])),
            ),
            internal("copy-on-write scan missing _file column"),
        ),
        case(
            "MatchedFiles file column type",
            matched(vec![("file", ints(vec![1])), ("matched", ints(vec![1]))]),
            internal("copy-on-write result column `file` has another type"),
        ),
        case(
            "MatchedFiles matched column type",
            matched(vec![
                ("file", strings(vec![Some("file-x")])),
                ("matched", ints(vec![1])),
            ]),
            internal("copy-on-write result column `matched` has another type"),
        ),
        case(
            "group_pairs_by_partition unmatched file",
            failure(
                "group_pairs_by_partition",
                group_pairs_by_partition(&pairs, &HashMap::new()),
            ),
            internal(
                "position-delete: data file `file-x` is not a live file of the current snapshot, \
                 so its partition cannot be resolved",
            ),
        ),
        case(
            "position_delete_batch_rows value",
            failure(
                "position_delete_batch_rows",
                position_delete_batch_rows(&HashMap::from([(
                    TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS.to_string(),
                    "0".to_string(),
                )])),
            ),
            plan(&format!(
                "Invalid value '0' for table property '{}'",
                TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS
            )),
        ),
        case(
            "push_deleted_pairs missing file",
            pushed(vec![("_pos", Arc::clone(&pos))], true),
            internal("delete scan missing _file column"),
        ),
        case(
            "push_deleted_pairs missing pos",
            pushed(vec![("_file", Arc::clone(&file))], true),
            internal("delete scan missing _pos column"),
        ),
        case(
            "push_deleted_pairs pos type",
            pushed(
                vec![("_file", Arc::clone(&file)), ("_pos", ints(vec![0]))],
                true,
            ),
            internal("_pos column is not Int64"),
        ),
        case(
            "push_updated_pairs missing file",
            pushed(vec![("_pos", Arc::clone(&pos))], false),
            internal("update scan missing _file column"),
        ),
        case(
            "push_updated_pairs missing pos",
            pushed(vec![("_file", Arc::clone(&file))], false),
            internal("update scan missing _pos column"),
        ),
        case(
            "push_updated_pairs pos type",
            pushed(vec![("_file", file), ("_pos", ints(vec![0]))], false),
            internal("_pos column is not Int64"),
        ),
    ]);
    assert_eq!(checked, 11);
}

async fn table_with(
    version: FormatVersion,
    properties: Vec<(&str, &str)>,
) -> (MemoryCatalog, Table, TempDir) {
    let warehouse = TempDir::new().expect("warehouse");
    let catalog = MemoryCatalogBuilder::default()
        .load(
            "dml-errors",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                warehouse.path().to_str().expect("utf8").to_string(),
            )]),
        )
        .await
        .expect("catalog");
    let namespace = NamespaceIdent::new("dml-errors".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let creation = TableCreation::builder()
        .name("table-under-test".to_string())
        .location(format!(
            "{}/table-under-test",
            warehouse.path().to_str().expect("utf8")
        ))
        .schema(table_schema())
        .format_version(version)
        .properties(
            properties
                .into_iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect::<HashMap<String, String>>(),
        )
        .build();
    let table = catalog
        .create_table(&namespace, creation)
        .await
        .expect("table");
    (catalog, table, warehouse)
}

fn insert<'a>(
    table: &'a Table,
    catalog: &'a dyn Catalog,
    insert_op: InsertMode,
    supplied_operation_id: Option<&'a str>,
    caller_properties: &'a HashMap<String, String>,
) -> InsertCommit<'a> {
    InsertCommit {
        table,
        catalog,
        insert_op,
        data_files: Vec::new(),
        supplied_operation_id,
        caller_properties,
        commit_branch: None,
        stage_only: false,
    }
}

fn operation_id_reused(snapshot_id: i64) -> DataFusionError {
    to_datafusion_error(
        Error::new(
            ErrorKind::PreconditionFailed,
            "the supplied operation id already marks a snapshot; nothing was committed",
        )
        .with_source(anyhow::anyhow!(
            "operation id op-one already marks snapshot {snapshot_id} in the engine.operation-id \
             snapshot summary property; supply a new operation id for every statement execution"
        )),
    )
}

#[tokio::test]
async fn moved_table_sites_keep_variant_and_text() {
    let (_v1_catalog, v1, _v1_warehouse) = table_with(FormatVersion::V1, vec![]).await;
    let (catalog, table, _warehouse) = table_with(FormatVersion::V2, vec![
        (WRITE_OVERWRITE_ISOLATION_LEVEL, "bogus"),
        (TableProperties::PROPERTY_DELETE_GRANULARITY, "bogus"),
    ])
    .await;
    let (stamped_catalog, stamped, _stamped_warehouse) =
        table_with(FormatVersion::V2, vec![]).await;
    let no_properties = HashMap::new();
    insert(
        &stamped,
        &stamped_catalog,
        InsertMode::Append,
        Some("op-one"),
        &no_properties,
    )
    .commit()
    .await
    .expect("stamping append");
    let stamped = stamped_catalog
        .load_table(stamped.identifier())
        .await
        .expect("reload");
    let stamped_snapshot = stamped
        .metadata()
        .current_snapshot()
        .expect("stamped snapshot")
        .snapshot_id();
    let poisoned = Arc::new(Mutex::new(HashMap::new()));
    let holder = Arc::clone(&poisoned);
    let _ = std::thread::spawn(move || {
        let _guard = holder.lock();
        panic!("poison-the-partition-map");
    })
    .join();
    let lock_error = poisoned.lock().expect_err("poisoned").to_string();
    let pairs = vec![("file-x".to_string(), -1_i64)];
    let checked = check(vec![
        case(
            "IsolationLevel::parse",
            failure("parse", IsolationLevel::parse("bogus")),
            plan("Invalid isolation level: bogus"),
        ),
        case(
            "overwrite_isolation_level",
            failure(
                "overwrite_isolation_level",
                overwrite_isolation_level(&table),
            ),
            plan("Invalid isolation level: bogus"),
        ),
        case(
            "merge_on_read_delete_kind",
            failure("merge_on_read_delete_kind", merge_on_read_delete_kind(&v1)),
            DataFusionError::NotImplemented(
                "merge-on-read DELETE/UPDATE needs delete files, which a V1 table does not have \
                 — use copy-on-write instead"
                    .to_string(),
            ),
        ),
        case(
            "dv_partitions_for lock",
            failure(
                "dv_partitions_for",
                dv_partitions_for(MergeOnReadDeleteKind::DeletionVectors, &pairs, &poisoned),
            ),
            internal(&format!("partition map lock failed: {lock_error}")),
        ),
        case(
            "write_deletion_vectors negative position",
            failure(
                "write_deletion_vectors",
                write_deletion_vectors(&table, &pairs, &HashMap::new(), None).await,
            ),
            internal("deletion-vector: negative row position -1 for data file `file-x`"),
        ),
        case(
            "resolve_affected_data_files missing file",
            failure(
                "resolve_affected_data_files",
                resolve_affected_data_files(&table, &HashSet::from(["file-x".to_string()]), None)
                    .await,
            ),
            internal(
                "copy-on-write: scanned data file(s) not live in the scanned snapshot: file-x",
            ),
        ),
        case(
            "write_position_deletes granularity",
            failure(
                "write_position_deletes",
                write_position_deletes(&table, &pairs, None).await,
            ),
            plan(&format!(
                "Invalid value 'bogus' for table property '{}'",
                TableProperties::PROPERTY_DELETE_GRANULARITY
            )),
        ),
        case(
            "InsertCommit replace",
            failure(
                "InsertCommit",
                insert(&table, &catalog, InsertMode::Replace, None, &no_properties)
                    .commit()
                    .await,
            ),
            DataFusionError::NotImplemented(
                "INSERT ... Replace (upsert) is not supported for Iceberg tables".to_string(),
            ),
        ),
        case(
            "refuse_marked_operation_id",
            failure(
                "refuse_marked_operation_id",
                refuse_marked_operation_id(&stamped, "op-one"),
            ),
            operation_id_reused(stamped_snapshot),
        ),
        case(
            "refuse_reused_operation_id",
            failure(
                "InsertCommit reused operation id",
                insert(
                    &stamped,
                    &stamped_catalog,
                    InsertMode::Append,
                    Some("op-one"),
                    &no_properties,
                )
                .commit()
                .await,
            ),
            operation_id_reused(stamped_snapshot),
        ),
        case(
            "commit_error stamps the operation id",
            commit_error(Error::new(ErrorKind::Unexpected, "commit-text"), "op-two"),
            to_datafusion_error(
                Error::new(ErrorKind::Unexpected, "commit-text")
                    .with_context("engine.operation-id", "op-two"),
            ),
        ),
        case(
            "commit_error keeps an id already stamped",
            commit_error(
                Error::new(ErrorKind::Unexpected, "commit-text")
                    .with_context("engine.operation-id", "op-two"),
                "op-two",
            ),
            to_datafusion_error(
                Error::new(ErrorKind::Unexpected, "commit-text")
                    .with_context("engine.operation-id", "op-two"),
            ),
        ),
    ]);
    assert_eq!(checked, 12);
}
