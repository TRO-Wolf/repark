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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures::channel::mpsc::Sender;
use futures::future::{AbortHandle, Abortable, Aborted, BoxFuture};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, SinkExt, StreamExt};
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_read::runtime::spawn;
use repark_iceberg_read::scan::{DeleteFileContext, FileScanTask, FileScanTaskStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::delete_file_index::DeleteFileIndex;
use crate::scan::TableScan;
use crate::scan::context::ManifestScope;

pub(crate) const WINDOW_PER_RUNNING_MANIFEST: usize = 4;

enum ManifestOutcome {
    Deletes(Vec<DeleteFileContext>),
    Tasks(Vec<FileScanTask>),
}

#[derive(Clone)]
struct Gate {
    running: Arc<Semaphore>,
    first_failure: Arc<AtomicUsize>,
    deletes_fed: watch::Receiver<bool>,
}

impl Gate {
    fn new(limit: usize, deletes_fed: watch::Receiver<bool>) -> Self {
        Self {
            running: Arc::new(Semaphore::new(limit.clamp(1, Semaphore::MAX_PERMITS))),
            first_failure: Arc::new(AtomicUsize::new(usize::MAX)),
            deletes_fed,
        }
    }

    fn stopped(&self) -> bool {
        self.first_failure.load(Ordering::Acquire) != usize::MAX
    }

    fn fail(&self, position: usize) {
        self.first_failure.fetch_min(position, Ordering::AcqRel);
    }

    async fn enter(
        &mut self,
        position: usize,
        waits_for_deletes: bool,
    ) -> Result<OwnedSemaphorePermit> {
        if waits_for_deletes {
            self.deletes_fed
                .wait_for(|fed| *fed)
                .await
                .map(|_| ())
                .map_err(|error| {
                    Error::new(
                        ErrorKind::Unexpected,
                        "planning stopped before every delete manifest was read",
                    )
                    .with_source(error)
                })?;
        }
        let permit = self
            .running
            .clone()
            .acquire_owned()
            .await
            .map_err(|error| {
                Error::new(
                    ErrorKind::Unexpected,
                    "the manifest planning limit closed while a manifest waited for it",
                )
                .with_source(error)
            })?;
        if self.first_failure.load(Ordering::Acquire) < position {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "an earlier manifest failed, so planning skipped this one",
            ));
        }
        Ok(permit)
    }
}

struct ManifestJob {
    join: BoxFuture<'static, Result<std::result::Result<Result<ManifestOutcome>, Aborted>>>,
    abort: AbortHandle,
}

impl ManifestJob {
    fn start(scope: ManifestScope, position: usize, gate: Gate) -> Self {
        let (abort, registration) = AbortHandle::new_pair();
        let work = Abortable::new(plan_manifest(scope, position, gate), registration);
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

async fn plan_manifest(
    scope: ManifestScope,
    position: usize,
    mut gate: Gate,
) -> Result<ManifestOutcome> {
    let outcome = plan_manifest_entries(&scope, position, &mut gate).await;
    if outcome.is_err() {
        gate.fail(position);
    }
    outcome
}

async fn plan_manifest_entries(
    scope: &ManifestScope,
    position: usize,
    gate: &mut Gate,
) -> Result<ManifestOutcome> {
    let delete_manifest = scope.is_delete_manifest();
    let _running = gate.enter(position, !delete_manifest).await?;
    let manifest = scope.load_manifest().await?;
    if delete_manifest {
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
    fed: watch::Sender<bool>,
    manifests_left: usize,
}

impl DeleteFeed {
    fn new(
        index: DeleteFileIndex,
        sender: Sender<DeleteFileContext>,
        manifests: usize,
    ) -> (Self, watch::Receiver<bool>) {
        let (fed, deletes_fed) = watch::channel(false);
        let mut feed = Self {
            index,
            sender: Some(sender),
            fed,
            manifests_left: manifests,
        };
        if manifests == 0 {
            feed.close();
        }
        (feed, deletes_fed)
    }

    fn close(&mut self) {
        self.sender = None;
        self.fed.send_modify(|fed| *fed = true);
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
            self.close();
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
    let (deletes, deletes_fed) =
        DeleteFeed::new(delete_file_index, delete_file_tx, delete_manifests);
    let gate = Gate::new(limit, deletes_fed);
    let jobs = stream::iter(
        scopes
            .into_iter()
            .enumerate()
            .map_while(move |(position, scope)| {
                (!gate.stopped()).then(|| ManifestJob::start(scope, position, gate.clone()))
            }),
    )
    .buffered(limit.max(1).saturating_mul(WINDOW_PER_RUNNING_MANIFEST))
    .boxed();
    let state = PlanState {
        jobs: Some(jobs),
        deletes,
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
