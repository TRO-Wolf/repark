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

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use futures::channel::mpsc::Sender;
use futures::future::{AbortHandle, Abortable, Aborted, BoxFuture};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, SinkExt, StreamExt};
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_read::runtime::spawn;
use repark_iceberg_read::scan::{DeleteFileContext, FileScanTask, FileScanTaskStream};

use crate::delete_file_index::DeleteFileIndex;
use crate::scan::TableScan;
use crate::scan::context::ManifestScope;

enum ManifestOutcome {
    Deletes(Vec<DeleteFileContext>),
    Tasks(Vec<FileScanTask>),
}

struct ManifestJob {
    join: BoxFuture<'static, Result<std::result::Result<Result<ManifestOutcome>, Aborted>>>,
    abort: AbortHandle,
}

impl ManifestJob {
    fn start(scope: ManifestScope, failed: Arc<AtomicBool>) -> Self {
        let (abort, registration) = AbortHandle::new_pair();
        let work = Abortable::new(plan_manifest(scope, failed), registration);
        Self {
            join: spawn(work).try_join().boxed(),
            abort,
        }
    }
}

impl Future for ManifestJob {
    type Output = Result<ManifestOutcome>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.join.poll_unpin(cx).map(|joined| match joined {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(Aborted)) => Err(Error::new(
                ErrorKind::Unexpected,
                "a manifest planning task was aborted while its scan still waited for it",
            )),
            Err(error) => Err(error),
        })
    }
}

impl Drop for ManifestJob {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

async fn plan_manifest(scope: ManifestScope, failed: Arc<AtomicBool>) -> Result<ManifestOutcome> {
    let outcome = plan_manifest_entries(&scope).await;
    if outcome.is_err() {
        failed.store(true, Ordering::Release);
    }
    outcome
}

async fn plan_manifest_entries(scope: &ManifestScope) -> Result<ManifestOutcome> {
    let manifest = scope.load_manifest().await?;
    if scope.is_delete_manifest() {
        let mut deletes = Vec::new();
        for manifest_entry_context in scope.entry_contexts(&manifest) {
            if let Some(delete) = TableScan::process_delete_manifest_entry(manifest_entry_context)?
            {
                deletes.push(delete);
            }
        }
        return Ok(ManifestOutcome::Deletes(deletes));
    }
    let mut tasks = Vec::new();
    for manifest_entry_context in scope.entry_contexts(&manifest) {
        if let Some(task) = TableScan::process_data_manifest_entry(manifest_entry_context).await? {
            tasks.push(task);
        }
    }
    Ok(ManifestOutcome::Tasks(tasks))
}

struct DeleteFeed {
    index: DeleteFileIndex,
    sender: Option<Sender<DeleteFileContext>>,
    manifests_left: usize,
}

impl DeleteFeed {
    fn new(index: DeleteFileIndex, sender: Sender<DeleteFileContext>, manifests: usize) -> Self {
        let mut feed = Self {
            index,
            sender: Some(sender),
            manifests_left: manifests,
        };
        if manifests == 0 {
            feed.sender = None;
        }
        feed
    }

    async fn feed(&mut self, deletes: Vec<DeleteFileContext>) -> Result<()> {
        let Some(sender) = self.sender.as_mut() else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "a delete manifest finished after the delete file index was closed",
            ));
        };
        for delete in deletes {
            sender.send(delete).await.map_err(|error| {
                Error::new(
                    ErrorKind::Unexpected,
                    "the delete file index stopped before planning gave it every delete file",
                )
                .with_source(error)
            })?;
        }
        self.manifests_left = self.manifests_left.saturating_sub(1);
        if self.manifests_left == 0 {
            self.sender = None;
        }
        Ok(())
    }

    fn fail(&mut self, reason: &str) {
        if let Some(sender) = self.sender.take() {
            self.index.mark_failed(reason);
            drop(sender);
        }
    }
}

impl Drop for DeleteFeed {
    fn drop(&mut self) {
        self.fail("planning stopped before every delete manifest was read");
    }
}

struct PlanState {
    jobs: Option<BoxStream<'static, Result<ManifestOutcome>>>,
    deletes: DeleteFeed,
}

impl PlanState {
    fn stop(&mut self, error: &Error) {
        self.jobs = None;
        self.deletes.fail(&format!(
            "planning failed before the delete file index was complete: {error}"
        ));
    }
}

async fn next_batch(mut state: PlanState) -> Option<(Result<Vec<FileScanTask>>, PlanState)> {
    loop {
        let outcome = state.jobs.as_mut()?.next().await;
        match outcome {
            None => {
                state.jobs = None;
                return None;
            }
            Some(Ok(ManifestOutcome::Deletes(deletes))) => {
                if let Err(error) = state.deletes.feed(deletes).await {
                    state.stop(&error);
                    return Some((Err(error), state));
                }
            }
            Some(Ok(ManifestOutcome::Tasks(tasks))) => {
                if !tasks.is_empty() {
                    return Some((Ok(tasks), state));
                }
            }
            Some(Err(error)) => {
                state.stop(&error);
                return Some((Err(error), state));
            }
        }
    }
}

pub(crate) fn plan_file_tasks(
    scopes: Vec<ManifestScope>,
    limit: usize,
    delete_file_index: DeleteFileIndex,
    delete_file_tx: Sender<DeleteFileContext>,
) -> FileScanTaskStream {
    let delete_manifests = scopes
        .iter()
        .filter(|scope| scope.is_delete_manifest())
        .count();
    let failed = Arc::new(AtomicBool::new(false));
    let jobs = stream::iter(scopes.into_iter().map_while(move |scope| {
        (!failed.load(Ordering::Acquire)).then(|| ManifestJob::start(scope, failed.clone()))
    }))
    .buffered(limit.max(1))
    .boxed();
    let state = PlanState {
        jobs: Some(jobs),
        deletes: DeleteFeed::new(delete_file_index, delete_file_tx, delete_manifests),
    };
    stream::unfold(state, next_batch)
        .flat_map(|batch| match batch {
            Ok(tasks) => stream::iter(tasks.into_iter().map(Ok)).left_stream(),
            Err(error) => stream::once(async move { Err(error) }).right_stream(),
        })
        .fuse()
        .boxed()
}

#[cfg(test)]
#[path = "plan_stream_fixture.rs"]
mod fixture;

#[cfg(test)]
#[path = "plan_stream_tests.rs"]
mod tests;
