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

use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use datafusion::arrow::array::RecordBatch;
use datafusion::error::Result as DFResult;
use datafusion::execution::TaskContext;
use futures::Stream;
use iceberg::arrow::{ReadCounter, ReadMetrics};

pub(crate) const ROWS_BEFORE_OPENING: u64 = 65_536;

pub(crate) const ROWS_FOR_EACH_ROW_OWED: u64 = 1_048_576;

pub(crate) fn rows_before_opening(cap: usize) -> u64 {
    let cap = u64::try_from(cap.max(1)).unwrap_or(u64::MAX);
    (ROWS_FOR_EACH_ROW_OWED / cap).max(ROWS_BEFORE_OPENING)
}

const ROWS_LOOKED_AT: [ReadCounter; 7] = [
    ReadCounter::RowsRemovedRowFilter,
    ReadCounter::RowsRemovedResidual,
    ReadCounter::RowsSkippedStatistics,
    ReadCounter::RowsSkippedPageIndex,
    ReadCounter::RowsRemovedPositionDeletes,
    ReadCounter::RowsRemovedDeletionVectors,
    ReadCounter::RowsRemovedEqualityDeletes,
];

#[derive(Debug, Default)]
pub(crate) struct LeadSlot {
    runs: Mutex<Vec<(Weak<TaskContext>, Weak<LeadGate>)>>,
}

impl LeadSlot {
    pub(crate) fn join(&self, run: &Arc<TaskContext>) -> Arc<LeadGate> {
        let mut runs = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        runs.retain(|(context, gate)| context.strong_count() > 0 && gate.strong_count() > 0);
        let joined = runs.iter().find_map(|(context, gate)| {
            context
                .upgrade()
                .filter(|context| Arc::ptr_eq(context, run))
                .and_then(|_| gate.upgrade())
        });
        if let Some(gate) = joined {
            return gate;
        }
        let gate = Arc::new(LeadGate::default());
        runs.push((Arc::downgrade(run), Arc::downgrade(&gate)));
        gate
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    #[default]
    Waiting,
    Open,
    Filled,
}

#[derive(Debug, Default)]
struct GateState {
    lead_taken: bool,
    phase: Phase,
    waiters: Vec<Waker>,
}

#[derive(Debug, Default)]
pub(crate) struct LeadGate {
    state: Mutex<GateState>,
}

impl LeadGate {
    fn state(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take_lead(&self) -> bool {
        let mut state = self.state();
        !std::mem::replace(&mut state.lead_taken, true)
    }

    fn wait(&self, waker: &Waker) -> Phase {
        let mut state = self.state();
        if state.phase == Phase::Waiting && !state.waiters.iter().any(|w| w.will_wake(waker)) {
            state.waiters.push(waker.clone());
        }
        state.phase
    }

    fn settle(&self, phase: Phase) {
        let waiters = {
            let mut state = self.state();
            if state.phase != Phase::Waiting {
                return;
            }
            state.phase = phase;
            std::mem::take(&mut state.waiters)
        };
        for waker in waiters {
            waker.wake();
        }
    }

    #[cfg(test)]
    pub(crate) fn phase(&self) -> Phase {
        self.state().phase
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Unknown,
    Lead,
    Follower,
    Free,
    Done,
}

pub(crate) struct GatedStream<S> {
    inner: S,
    gate: Arc<LeadGate>,
    metrics: Arc<ReadMetrics>,
    cap: usize,
    emitted: usize,
    role: Role,
}

impl<S> GatedStream<S> {
    pub(crate) fn new(
        inner: S,
        gate: Arc<LeadGate>,
        metrics: Arc<ReadMetrics>,
        cap: usize,
    ) -> Self {
        Self {
            inner,
            gate,
            metrics,
            cap,
            emitted: 0,
            role: Role::Unknown,
        }
    }

    fn looked_at(&self) -> u64 {
        self.metrics.sum(&ROWS_LOOKED_AT)
    }

    fn open_once_looked_at(&self) {
        let gate = Arc::downgrade(&self.gate);
        self.metrics
            .watch(&ROWS_LOOKED_AT, rows_before_opening(self.cap), move || {
                if let Some(gate) = gate.upgrade() {
                    gate.settle(Phase::Open);
                }
            });
    }
}

impl<S> Stream for GatedStream<S>
where
    S: Stream<Item = DFResult<RecordBatch>> + Unpin,
{
    type Item = DFResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.role == Role::Unknown {
            this.role = if this.gate.take_lead() {
                this.open_once_looked_at();
                Role::Lead
            } else {
                Role::Follower
            };
        }
        match this.role {
            Role::Done => return Poll::Ready(None),
            Role::Follower => match this.gate.wait(cx.waker()) {
                Phase::Waiting => return Poll::Pending,
                Phase::Filled => {
                    this.role = Role::Done;
                    return Poll::Ready(None);
                }
                Phase::Open => this.role = Role::Free,
            },
            Role::Unknown | Role::Lead | Role::Free => {}
        }
        let polled = Pin::new(&mut this.inner).poll_next(cx);
        if this.role == Role::Lead {
            let settled = match &polled {
                Poll::Ready(Some(Ok(batch))) => {
                    this.emitted = this.emitted.saturating_add(batch.num_rows());
                    if this.emitted >= this.cap {
                        Some(Phase::Filled)
                    } else {
                        (batch.num_rows() > 0).then_some(Phase::Open)
                    }
                }
                Poll::Ready(_) => Some(Phase::Open),
                Poll::Pending => {
                    (this.looked_at() >= rows_before_opening(this.cap)).then_some(Phase::Open)
                }
            };
            if let Some(phase) = settled {
                this.gate.settle(phase);
                this.role = Role::Free;
            }
        }
        polled
    }
}

impl<S> Drop for GatedStream<S> {
    fn drop(&mut self) {
        if self.role == Role::Lead {
            self.gate.settle(Phase::Open);
        }
    }
}

#[cfg(test)]
#[path = "lead_gate_tests.rs"]
mod tests;
