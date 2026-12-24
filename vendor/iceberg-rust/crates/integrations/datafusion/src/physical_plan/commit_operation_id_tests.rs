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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::execution::config::SessionConfig;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::common::collect;
use datafusion::prelude::SessionContext;
use iceberg::dml::OPERATION_ID_PROP;
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
};

use super::IcebergCommitExec;
use super::tests::{
    BoxResult, MockWriteExec, TestResult, append_files_direct, data_file_json, live_paths_in,
    make_data_file, setup_table,
};
use crate::physical_plan::DATA_FILES_COL_NAME;
use crate::{IcebergCatalogProvider, IcebergOperationId, OperationIdReused, commit_operation_id};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitScript {
    LandThenLoseReply,
    LoseRequest,
    LoseRequestTagged,
    RejectFirstRetryable,
    RejectAlwaysRetryable,
}

#[derive(Debug)]
struct ScriptedCommitCatalog {
    inner: Arc<dyn Catalog>,
    script: CommitScript,
    blind_after_update: bool,
    update_calls: AtomicUsize,
    unreachable: AtomicBool,
}

impl ScriptedCommitCatalog {
    fn new(inner: Arc<dyn Catalog>, script: CommitScript, blind_after_update: bool) -> Arc<Self> {
        Arc::new(Self {
            inner,
            script,
            blind_after_update,
            update_calls: AtomicUsize::new(0),
            unreachable: AtomicBool::new(false),
        })
    }

    fn blind(&self) {
        self.unreachable.store(true, Ordering::SeqCst);
    }

    fn update_calls(&self) -> usize {
        self.update_calls.load(Ordering::SeqCst)
    }

    fn lose_reply(&self) -> Error {
        if self.blind_after_update {
            self.unreachable.store(true, Ordering::SeqCst);
        }
        Error::new(
            ErrorKind::CommitStateUnknown,
            "connection reset after the update request was sent",
        )
    }
}

#[async_trait]
impl Catalog for ScriptedCommitCatalog {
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
        if self.unreachable.load(Ordering::SeqCst) {
            return Err(Error::new(ErrorKind::Unexpected, "catalog unreachable"));
        }
        self.inner.load_table(table).await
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
        let call = self.update_calls.fetch_add(1, Ordering::SeqCst);
        match self.script {
            CommitScript::LandThenLoseReply => {
                self.inner.update_table(commit).await?;
                Err(self.lose_reply())
            }
            CommitScript::LoseRequest => Err(self.lose_reply()),
            CommitScript::LoseRequestTagged => Err(self
                .lose_reply()
                .with_context(OPERATION_ID_PROP, "tagged-op")),
            CommitScript::RejectAlwaysRetryable => Err(Error::new(
                ErrorKind::CatalogCommitConflicts,
                "requirement failed: the table changed",
            )
            .with_retryable(true)),
            CommitScript::RejectFirstRetryable if call == 0 => Err(Error::new(
                ErrorKind::CatalogCommitConflicts,
                "requirement failed: the table changed",
            )
            .with_retryable(true)),
            CommitScript::RejectFirstRetryable => self.inner.update_table(commit).await,
        }
    }
}

fn fast_commit_properties() -> HashMap<String, String> {
    HashMap::from([
        (
            "commit.status-check.num-retries".to_string(),
            "0".to_string(),
        ),
        (
            "commit.status-check.min-wait-ms".to_string(),
            "1".to_string(),
        ),
        (
            "commit.status-check.max-wait-ms".to_string(),
            "1".to_string(),
        ),
        ("commit.retry.num-retries".to_string(), "3".to_string()),
        ("commit.retry.min-wait-ms".to_string(), "1".to_string()),
        ("commit.retry.max-wait-ms".to_string(), "5".to_string()),
    ])
}

fn ident() -> TableIdent {
    TableIdent::new(NamespaceIdent::new("ns".to_string()), "t".to_string())
}

fn supplied(operation_id: &str) -> Arc<TaskContext> {
    let operation_id = IcebergOperationId::try_new(operation_id).expect("valid operation id");
    Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_extension(Arc::new(operation_id))),
    )
}

fn commit_exec(
    table: &Table,
    catalog: Arc<dyn Catalog>,
    files_json: Vec<String>,
    insert_op: InsertOp,
) -> IcebergCommitExec {
    commit_exec_counted(table, catalog, files_json, insert_op).0
}

fn commit_exec_counted(
    table: &Table,
    catalog: Arc<dyn Catalog>,
    files_json: Vec<String>,
    insert_op: InsertOp,
) -> (IcebergCommitExec, Arc<AtomicUsize>) {
    let input = MockWriteExec::new(files_json);
    let executions = input.executions();
    let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
        DATA_FILES_COL_NAME,
        DataType::Utf8,
        false,
    )]));
    let exec = IcebergCommitExec::new(
        table.clone(),
        catalog,
        Arc::new(input),
        arrow_schema,
        insert_op,
        table.metadata().default_partition_spec().clone(),
    );
    (exec, executions)
}

fn top_level_iceberg_error(error: &DataFusionError) -> &Error {
    match error {
        DataFusionError::External(inner) => inner
            .downcast_ref::<Error>()
            .expect("the External wrapper holds the iceberg::Error itself"),
        other => panic!("commit errors stay DataFusionError::External, got {other:?}"),
    }
}

async fn run(exec: &IcebergCommitExec, context: Arc<TaskContext>) -> DFResult<Vec<RecordBatch>> {
    collect(exec.execute(0, context)?).await
}

fn file_json(table: &Table, path: &str) -> BoxResult<Vec<String>> {
    Ok(vec![data_file_json(
        table,
        make_data_file(table, path, 7)?,
    )?])
}

fn iceberg_kind(error: &DataFusionError) -> Option<ErrorKind> {
    let mut node: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = node {
        if let Some(iceberg_error) = current.downcast_ref::<Error>() {
            return Some(iceberg_error.kind());
        }
        node = current.source();
    }
    None
}

fn reused(error: &DataFusionError) -> Option<&OperationIdReused> {
    let mut node: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = node {
        if let Some(reused) = current.downcast_ref::<OperationIdReused>() {
            return Some(reused);
        }
        node = current.source();
    }
    None
}

fn stamped_ids(table: &Table) -> Vec<(i64, Option<String>)> {
    let mut ids: Vec<(i64, Option<String>)> = table
        .metadata()
        .snapshots()
        .map(|snapshot| {
            (
                snapshot.snapshot_id(),
                snapshot
                    .summary()
                    .additional_properties
                    .get(OPERATION_ID_PROP)
                    .cloned(),
            )
        })
        .collect();
    ids.sort();
    ids
}

fn snapshots_marked(table: &Table, operation_id: &str) -> usize {
    stamped_ids(table)
        .iter()
        .filter(|(_, stamped)| stamped.as_deref() == Some(operation_id))
        .count()
}

async fn lost_reply_unknown_outcome(insert_op: InsertOp) -> TestResult {
    let (memory, table) = setup_table(fast_commit_properties()).await?;
    let scripted =
        ScriptedCommitCatalog::new(Arc::clone(&memory), CommitScript::LandThenLoseReply, true);
    let exec = commit_exec(
        &table,
        scripted.clone(),
        file_json(&table, "landed.parquet")?,
        insert_op,
    );

    let error = run(&exec, Arc::new(TaskContext::default()))
        .await
        .expect_err("a lost reply with an unreadable catalog stays unknown");

    assert_eq!(iceberg_kind(&error), Some(ErrorKind::CommitStateUnknown));
    let operation_id = commit_operation_id(&error).expect("the unknown outcome carries the id");
    assert_eq!(error.to_string().matches(OPERATION_ID_PROP).count(), 1);
    assert!(matches!(error, DataFusionError::External(_)));
    let top = top_level_iceberg_error(&error);
    assert_eq!(top.kind(), ErrorKind::CommitStateUnknown);
    assert!(!top.retryable());
    assert!(uuid::Uuid::parse_str(operation_id).is_ok());
    assert_eq!(scripted.update_calls(), 1);
    let landed = memory.load_table(&ident()).await?;
    assert_eq!(landed.metadata().snapshots().len(), 1);
    let head = landed.metadata().current_snapshot().expect("landed head");
    assert_eq!(
        head.summary()
            .additional_properties
            .get(OPERATION_ID_PROP)
            .map(String::as_str),
        Some(operation_id)
    );
    assert_eq!(live_paths_in(&landed, head).await?, vec![
        "landed.parquet".to_string()
    ]);
    Ok(())
}

#[tokio::test]
async fn test_append_lost_reply_unknown_error_carries_id_found_in_summary() -> TestResult {
    lost_reply_unknown_outcome(InsertOp::Append).await
}

#[tokio::test]
async fn test_overwrite_lost_reply_unknown_error_carries_id_found_in_summary() -> TestResult {
    lost_reply_unknown_outcome(InsertOp::Overwrite).await
}

#[tokio::test]
async fn test_append_still_unknown_outcome_error_carries_id() -> TestResult {
    let (memory, table) = setup_table(fast_commit_properties()).await?;
    let scripted =
        ScriptedCommitCatalog::new(Arc::clone(&memory), CommitScript::LoseRequest, false);
    let exec = commit_exec(
        &table,
        scripted.clone(),
        file_json(&table, "lost.parquet")?,
        InsertOp::Append,
    );

    let error = run(&exec, supplied("still-unknown-1"))
        .await
        .expect_err("an absent commit after the refresh stays unknown");

    assert_eq!(iceberg_kind(&error), Some(ErrorKind::CommitStateUnknown));
    assert_eq!(commit_operation_id(&error), Some("still-unknown-1"));
    assert!(matches!(error, DataFusionError::External(_)));
    let top = top_level_iceberg_error(&error);
    assert_eq!(top.kind(), ErrorKind::CommitStateUnknown);
    assert!(!top.retryable());
    assert_eq!(scripted.update_calls(), 1);
    let unchanged = memory.load_table(&ident()).await?;
    assert_eq!(unchanged.metadata().snapshots().len(), 0);
    assert_eq!(unchanged.metadata_location(), table.metadata_location());
    Ok(())
}

#[tokio::test]
async fn test_catalog_tagged_id_is_not_added_twice() -> TestResult {
    let (memory, table) = setup_table(fast_commit_properties()).await?;
    let scripted =
        ScriptedCommitCatalog::new(Arc::clone(&memory), CommitScript::LoseRequestTagged, false);
    let exec = commit_exec(
        &table,
        scripted.clone(),
        file_json(&table, "tagged.parquet")?,
        InsertOp::Append,
    );

    let error = run(&exec, supplied("tagged-op"))
        .await
        .expect_err("the catalog-tagged unknown outcome surfaces");

    assert_eq!(iceberg_kind(&error), Some(ErrorKind::CommitStateUnknown));
    assert_eq!(commit_operation_id(&error), Some("tagged-op"));
    assert_eq!(error.to_string().matches(OPERATION_ID_PROP).count(), 1);
    Ok(())
}

#[tokio::test]
async fn test_supplied_id_is_stamped_and_carried_on_unknown_error() -> TestResult {
    let (memory, table) = setup_table(fast_commit_properties()).await?;
    let scripted =
        ScriptedCommitCatalog::new(Arc::clone(&memory), CommitScript::LandThenLoseReply, true);
    let exec = commit_exec(
        &table,
        scripted.clone(),
        file_json(&table, "supplied.parquet")?,
        InsertOp::Append,
    )
    .with_snapshot_properties(HashMap::from([(
        OPERATION_ID_PROP.to_string(),
        "forged".to_string(),
    )]));

    let error = run(&exec, supplied("caller-op-1"))
        .await
        .expect_err("the lost reply stays unknown");

    assert_eq!(iceberg_kind(&error), Some(ErrorKind::CommitStateUnknown));
    assert_eq!(commit_operation_id(&error), Some("caller-op-1"));
    let landed = memory.load_table(&ident()).await?;
    assert_eq!(snapshots_marked(&landed, "caller-op-1"), 1);
    assert_eq!(snapshots_marked(&landed, "forged"), 0);
    assert_eq!(landed.metadata().snapshots().len(), 1);
    Ok(())
}

#[tokio::test]
async fn test_supplied_id_is_stamped_on_success() -> TestResult {
    let (memory, table) = setup_table(HashMap::new()).await?;
    let exec = commit_exec(
        &table,
        Arc::clone(&memory),
        file_json(&table, "ok.parquet")?,
        InsertOp::Overwrite,
    );

    run(&exec, supplied("caller-op-ok")).await?;

    let committed = memory.load_table(&ident()).await?;
    let head = committed.metadata().current_snapshot().expect("head");
    assert_eq!(
        head.summary()
            .additional_properties
            .get(OPERATION_ID_PROP)
            .map(String::as_str),
        Some("caller-op-ok")
    );
    Ok(())
}

#[tokio::test]
async fn test_supplied_id_already_in_history_is_refused() -> TestResult {
    let (memory, table) = setup_table(HashMap::new()).await?;
    let first = commit_exec(
        &table,
        Arc::clone(&memory),
        file_json(&table, "first.parquet")?,
        InsertOp::Append,
    );
    run(&first, supplied("reused-op")).await?;
    let after_first = memory.load_table(&ident()).await?;
    let first_snapshot = after_first
        .metadata()
        .current_snapshot_id()
        .expect("first head");

    let (second, second_input_runs) = commit_exec_counted(
        &after_first,
        Arc::clone(&memory),
        file_json(&after_first, "second.parquet")?,
        InsertOp::Append,
    );
    let error = run(&second, supplied("reused-op"))
        .await
        .expect_err("a reused operation id is refused");

    let top = top_level_iceberg_error(&error);
    assert_eq!(top.kind(), ErrorKind::PreconditionFailed);
    assert!(!top.retryable());
    assert_eq!(commit_operation_id(&error), None);
    let refusal = reused(&error).expect("the refusal source is OperationIdReused");
    assert_eq!(refusal.operation_id(), "reused-op");
    assert_eq!(refusal.snapshot_id(), first_snapshot);
    assert_eq!(second_input_runs.load(Ordering::SeqCst), 0);
    let unchanged = memory.load_table(&ident()).await?;
    assert_eq!(
        unchanged.metadata_location(),
        after_first.metadata_location()
    );
    assert_eq!(unchanged.metadata().snapshots().len(), 1);

    let fresh = commit_exec(
        &unchanged,
        Arc::clone(&memory),
        file_json(&unchanged, "third.parquet")?,
        InsertOp::Append,
    );
    run(&fresh, supplied("fresh-op")).await?;
    let after_fresh = memory.load_table(&ident()).await?;
    assert_eq!(after_fresh.metadata().snapshots().len(), 2);
    assert_eq!(snapshots_marked(&after_fresh, "fresh-op"), 1);
    Ok(())
}

#[tokio::test]
async fn test_supplied_id_landed_after_planning_is_refused() -> TestResult {
    let (memory, table) = setup_table(HashMap::new()).await?;
    let (frozen, frozen_input_runs) = commit_exec_counted(
        &table,
        Arc::clone(&memory),
        file_json(&table, "frozen.parquet")?,
        InsertOp::Append,
    );
    let first = commit_exec(
        &table,
        Arc::clone(&memory),
        file_json(&table, "first.parquet")?,
        InsertOp::Append,
    );
    run(&first, supplied("replayed-op")).await?;
    let after_first = memory.load_table(&ident()).await?;

    let error = run(&frozen, supplied("replayed-op"))
        .await
        .expect_err("an id that landed after planning is refused");

    assert_eq!(frozen_input_runs.load(Ordering::SeqCst), 1);
    assert_eq!(
        top_level_iceberg_error(&error).kind(),
        ErrorKind::PreconditionFailed
    );
    assert!(!top_level_iceberg_error(&error).retryable());
    assert_eq!(commit_operation_id(&error), None);
    let refusal = reused(&error).expect("the refusal source is OperationIdReused");
    assert_eq!(
        Some(refusal.snapshot_id()),
        after_first.metadata().current_snapshot_id()
    );
    let unchanged = memory.load_table(&ident()).await?;
    assert_eq!(
        unchanged.metadata_location(),
        after_first.metadata_location()
    );
    Ok(())
}

#[tokio::test]
async fn test_retryable_commit_error_keeps_its_flag_and_carries_id() -> TestResult {
    let (memory, table) = setup_table(fast_commit_properties()).await?;
    let scripted = ScriptedCommitCatalog::new(
        Arc::clone(&memory),
        CommitScript::RejectAlwaysRetryable,
        false,
    );
    let exec = commit_exec(
        &table,
        scripted.clone(),
        file_json(&table, "rejected.parquet")?,
        InsertOp::Append,
    );

    let error = run(&exec, supplied("rejected-op"))
        .await
        .expect_err("a rejection that outlasts the retry budget surfaces");

    assert!(matches!(error, DataFusionError::External(_)));
    let top = top_level_iceberg_error(&error);
    assert_eq!(top.kind(), ErrorKind::CatalogCommitConflicts);
    assert!(top.retryable());
    assert_eq!(commit_operation_id(&error), Some("rejected-op"));
    assert_eq!(scripted.update_calls(), 4);
    let unchanged = memory.load_table(&ident()).await?;
    assert_eq!(unchanged.metadata().snapshots().len(), 0);
    Ok(())
}

#[tokio::test]
async fn test_reuse_check_load_failure_carries_id_and_sends_nothing() -> TestResult {
    let (memory, table) = setup_table(HashMap::new()).await?;
    let scripted =
        ScriptedCommitCatalog::new(Arc::clone(&memory), CommitScript::LandThenLoseReply, false);
    scripted.blind();
    let exec = commit_exec(
        &table,
        scripted.clone(),
        file_json(&table, "unchecked.parquet")?,
        InsertOp::Append,
    );

    let error = run(&exec, supplied("unchecked-op"))
        .await
        .expect_err("the reuse check cannot load the table");

    let top = top_level_iceberg_error(&error);
    assert_eq!(top.kind(), ErrorKind::Unexpected);
    assert!(!top.retryable());
    assert_eq!(commit_operation_id(&error), Some("unchecked-op"));
    assert_eq!(scripted.update_calls(), 0);
    let unchanged = memory.load_table(&ident()).await?;
    assert_eq!(unchanged.metadata().snapshots().len(), 0);
    Ok(())
}

#[tokio::test]
async fn test_supplied_id_on_staged_snapshot_is_refused() -> TestResult {
    let (memory, table) = setup_table(HashMap::new()).await?;
    let staged = commit_exec(
        &table,
        Arc::clone(&memory),
        file_json(&table, "staged.parquet")?,
        InsertOp::Append,
    )
    .with_stage_only(true);
    run(&staged, supplied("staged-op")).await?;
    let after_staged = memory.load_table(&ident()).await?;
    assert_eq!(after_staged.metadata().current_snapshot_id(), None);
    let (staged_id, _) = stamped_ids(&after_staged)
        .into_iter()
        .next()
        .expect("one staged snapshot");

    let second = commit_exec(
        &after_staged,
        Arc::clone(&memory),
        file_json(&after_staged, "second.parquet")?,
        InsertOp::Append,
    );
    let error = run(&second, supplied("staged-op"))
        .await
        .expect_err("an id on a staged snapshot is refused");

    assert_eq!(
        reused(&error).map(OperationIdReused::snapshot_id),
        Some(staged_id)
    );
    let unchanged = memory.load_table(&ident()).await?;
    assert_eq!(unchanged.metadata().snapshots().len(), 1);
    Ok(())
}

#[tokio::test]
async fn test_no_supplied_id_mints_distinct_uuid_per_execution() -> TestResult {
    let (memory, table) = setup_table(HashMap::new()).await?;
    let exec = commit_exec(
        &table,
        Arc::clone(&memory),
        file_json(&table, "a.parquet")?,
        InsertOp::Append,
    );
    run(&exec, Arc::new(TaskContext::default())).await?;
    let after_first = memory.load_table(&ident()).await?;
    let exec = commit_exec(
        &after_first,
        Arc::clone(&memory),
        file_json(&after_first, "b.parquet")?,
        InsertOp::Append,
    );
    run(&exec, Arc::new(TaskContext::default())).await?;

    let committed = memory.load_table(&ident()).await?;
    let ids: Vec<String> = stamped_ids(&committed)
        .into_iter()
        .map(|(_, stamped)| stamped.expect("every INSERT snapshot is stamped"))
        .collect();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    for id in &ids {
        assert!(uuid::Uuid::parse_str(id).is_ok(), "minted id {id}");
    }
    Ok(())
}

#[tokio::test]
async fn test_supplied_id_survives_retryable_rejection_once() -> TestResult {
    let (memory, table) = setup_table(fast_commit_properties()).await?;
    let scripted = ScriptedCommitCatalog::new(
        Arc::clone(&memory),
        CommitScript::RejectFirstRetryable,
        false,
    );
    let exec = commit_exec(
        &table,
        scripted.clone(),
        file_json(&table, "retried.parquet")?,
        InsertOp::Append,
    );

    run(&exec, supplied("retried-op")).await?;

    assert_eq!(scripted.update_calls(), 2);
    let committed = memory.load_table(&ident()).await?;
    assert_eq!(committed.metadata().snapshots().len(), 1);
    assert_eq!(snapshots_marked(&committed, "retried-op"), 1);
    let head = committed.metadata().current_snapshot().expect("head");
    assert_eq!(live_paths_in(&committed, head).await?, vec![
        "retried.parquet".to_string()
    ]);
    Ok(())
}

#[tokio::test]
async fn test_supplied_id_survives_concurrent_rebase_once() -> TestResult {
    let (memory, table) = setup_table(HashMap::new()).await?;
    let frozen = commit_exec(
        &table,
        Arc::clone(&memory),
        file_json(&table, "frozen.parquet")?,
        InsertOp::Append,
    );
    append_files_direct(&memory, &table, vec![make_data_file(
        &table,
        "concurrent.parquet",
        3,
    )?])
    .await?;

    run(&frozen, supplied("rebased-op")).await?;

    let committed = memory.load_table(&ident()).await?;
    assert_eq!(committed.metadata().snapshots().len(), 2);
    assert_eq!(snapshots_marked(&committed, "rebased-op"), 1);
    let head = committed.metadata().current_snapshot().expect("head");
    assert_eq!(
        head.summary()
            .additional_properties
            .get(OPERATION_ID_PROP)
            .map(String::as_str),
        Some("rebased-op")
    );
    assert_eq!(live_paths_in(&committed, head).await?, vec![
        "concurrent.parquet".to_string(),
        "frozen.parquet".to_string()
    ]);
    Ok(())
}

async fn sql_insert(
    catalog: Arc<dyn Catalog>,
    context: Option<&str>,
    values: &str,
) -> DFResult<Vec<RecordBatch>> {
    let provider = IcebergCatalogProvider::try_new(catalog)
        .await
        .map_err(crate::to_datafusion_error)?;
    let ctx = SessionContext::new();
    ctx.register_catalog("catalog", Arc::new(provider));
    let plan = ctx
        .sql(&format!("INSERT INTO catalog.ns.t VALUES {values}"))
        .await?
        .create_physical_plan()
        .await?;
    let task = match context {
        Some(operation_id) => {
            let operation_id =
                IcebergOperationId::try_new(operation_id).map_err(crate::to_datafusion_error)?;
            TaskContext::from(&ctx.state())
                .with_session_config(ctx.copied_config().with_extension(Arc::new(operation_id)))
        }
        None => TaskContext::from(&ctx.state()),
    };
    collect(plan.execute(0, Arc::new(task))?).await
}

#[tokio::test]
async fn test_sql_insert_per_statement_id_is_stamped() -> TestResult {
    let (memory, _) = setup_table(HashMap::new()).await?;

    sql_insert(Arc::clone(&memory), Some("sql-op-1"), "(1, 'a')").await?;
    sql_insert(Arc::clone(&memory), None, "(2, 'b')").await?;

    let committed = memory.load_table(&ident()).await?;
    assert_eq!(committed.metadata().snapshots().len(), 2);
    assert_eq!(snapshots_marked(&committed, "sql-op-1"), 1);
    let minted: Vec<String> = stamped_ids(&committed)
        .into_iter()
        .filter_map(|(_, stamped)| stamped)
        .filter(|stamped| stamped != "sql-op-1")
        .collect();
    assert_eq!(minted.len(), 1);
    assert!(uuid::Uuid::parse_str(&minted[0]).is_ok());
    Ok(())
}

#[tokio::test]
async fn test_sql_insert_unknown_outcome_error_carries_supplied_id() -> TestResult {
    let (memory, _) = setup_table(fast_commit_properties()).await?;
    let scripted =
        ScriptedCommitCatalog::new(Arc::clone(&memory), CommitScript::LandThenLoseReply, true);

    let error = sql_insert(scripted.clone(), Some("sql-unknown-1"), "(1, 'a')")
        .await
        .expect_err("the lost reply stays unknown through SQL");

    assert_eq!(iceberg_kind(&error), Some(ErrorKind::CommitStateUnknown));
    assert_eq!(commit_operation_id(&error), Some("sql-unknown-1"));
    assert_eq!(scripted.update_calls(), 1);
    let landed = memory.load_table(&ident()).await?;
    assert_eq!(snapshots_marked(&landed, "sql-unknown-1"), 1);
    Ok(())
}

#[test]
fn test_operation_id_refuses_empty_and_whitespace() {
    for blank in ["", "   ", "\t\n"] {
        let error = IcebergOperationId::try_new(blank).expect_err("blank id refused");
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
    }
    let accepted = IcebergOperationId::try_new(" op ").expect("non-blank id accepted");
    assert_eq!(accepted.as_str(), " op ");
}

#[test]
fn test_commit_operation_id_reads_through_wrappers() {
    let stamped = || {
        DataFusionError::External(Box::new(
            Error::new(ErrorKind::CommitStateUnknown, "unknown")
                .with_context(OPERATION_ID_PROP, "wrapped-op"),
        ))
    };
    assert_eq!(commit_operation_id(&stamped()), Some("wrapped-op"));
    let in_context = DataFusionError::Context("outer".to_string(), Box::new(stamped()));
    assert_eq!(commit_operation_id(&in_context), Some("wrapped-op"));
    let shared = DataFusionError::Shared(Arc::new(DataFusionError::Context(
        "outer".to_string(),
        Box::new(stamped()),
    )));
    assert_eq!(commit_operation_id(&shared), Some("wrapped-op"));

    let unstamped = DataFusionError::External(Box::new(
        Error::new(ErrorKind::CommitStateUnknown, "unknown").with_context("table", "ns.t"),
    ));
    assert_eq!(commit_operation_id(&unstamped), None);
    assert_eq!(
        commit_operation_id(&DataFusionError::Plan("no id".to_string())),
        None
    );
}
