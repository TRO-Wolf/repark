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

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};

use datafusion::arrow::array::{Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::error::Result as DFResult;
use datafusion::execution::TaskContext;
use futures::Stream;
use futures::task::{ArcWake, noop_waker_ref, waker};
use iceberg::arrow::{ReadCounter, ReadMetrics};

use super::{
    GatedStream, LeadSlot, Phase, ROWS_BEFORE_OPENING, ROWS_FOR_EACH_ROW_OWED, rows_before_opening,
};

enum Step {
    Rows(usize),
    Pending(u64),
    LookedAt(ReadCounter, u64),
}

struct Scripted {
    steps: VecDeque<Step>,
    polls: Arc<AtomicUsize>,
    metrics: Arc<ReadMetrics>,
}

impl Stream for Scripted {
    type Item = DFResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.polls.fetch_add(1, Ordering::SeqCst);
        match this.steps.pop_front() {
            Some(Step::Rows(rows)) => Poll::Ready(Some(Ok(batch(rows)))),
            Some(Step::Pending(looked_at)) => {
                this.metrics
                    .add(ReadCounter::RowsRemovedRowFilter, looked_at);
                Poll::Pending
            }
            Some(Step::LookedAt(counter, rows)) => {
                this.metrics.add(counter, rows);
                Poll::Ready(Some(Ok(batch(0))))
            }
            None => Poll::Ready(None),
        }
    }
}

struct Flag(AtomicBool);

impl ArcWake for Flag {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.0.store(true, Ordering::SeqCst);
    }
}

fn batch(rows: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let values = Int32Array::from((0..rows as i32).collect::<Vec<_>>());
    RecordBatch::try_new(schema, vec![Arc::new(values)]).expect("batch")
}

static RUN: LazyLock<Arc<TaskContext>> = LazyLock::new(Arc::default);

fn gated(
    slot: &LeadSlot,
    steps: Vec<Step>,
    cap: usize,
) -> (GatedStream<Scripted>, Arc<AtomicUsize>) {
    gated_in(slot, &RUN, steps, cap)
}

fn gated_in(
    slot: &LeadSlot,
    run: &Arc<TaskContext>,
    steps: Vec<Step>,
    cap: usize,
) -> (GatedStream<Scripted>, Arc<AtomicUsize>) {
    let polls = Arc::new(AtomicUsize::new(0));
    let metrics = ReadMetrics::new();
    let inner = Scripted {
        steps: steps.into(),
        polls: Arc::clone(&polls),
        metrics: Arc::clone(&metrics),
    };
    (GatedStream::new(inner, slot.join(run), metrics, cap), polls)
}

fn poll(stream: &mut GatedStream<Scripted>) -> Poll<Option<usize>> {
    poll_with(stream, &mut Context::from_waker(noop_waker_ref()))
}

fn poll_with(stream: &mut GatedStream<Scripted>, cx: &mut Context<'_>) -> Poll<Option<usize>> {
    match Pin::new(stream).poll_next(cx) {
        Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(batch.num_rows())),
        Poll::Ready(Some(Err(error))) => panic!("scripted stream failed: {error}"),
        Poll::Ready(None) => Poll::Ready(None),
        Poll::Pending => Poll::Pending,
    }
}

#[test]
fn a_lead_that_fills_the_cap_ends_every_follower_before_it_reads() {
    let slot = LeadSlot::default();
    let (mut lead, _) = gated(&slot, vec![Step::Rows(10)], 10);
    let (mut follower, follower_polls) = gated(&slot, vec![Step::Rows(10)], 10);
    assert_eq!(poll(&mut lead), Poll::Ready(Some(10)));
    assert_eq!(poll(&mut follower), Poll::Ready(None));
    assert_eq!(poll(&mut follower), Poll::Ready(None));
    assert_eq!(follower_polls.load(Ordering::SeqCst), 0);
}

#[test]
fn a_follower_waits_until_the_lead_returns_fewer_rows_than_the_cap() {
    let slot = LeadSlot::default();
    let (mut lead, _) = gated(&slot, vec![Step::Pending(0), Step::Rows(3)], 10);
    let (mut follower, follower_polls) = gated(&slot, vec![Step::Rows(4)], 10);
    assert_eq!(poll(&mut lead), Poll::Pending);
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let follower_waker = waker(Arc::clone(&flag));
    let mut cx = Context::from_waker(&follower_waker);
    assert_eq!(poll_with(&mut follower, &mut cx), Poll::Pending);
    assert_eq!(follower_polls.load(Ordering::SeqCst), 0);
    assert!(!flag.0.load(Ordering::SeqCst));
    assert_eq!(poll(&mut lead), Poll::Ready(Some(3)));
    assert!(
        flag.0.load(Ordering::SeqCst),
        "the lead must wake its follower"
    );
    assert_eq!(poll_with(&mut follower, &mut cx), Poll::Ready(Some(4)));
    assert_eq!(poll(&mut lead), Poll::Ready(None));
}

#[test]
fn a_lead_that_looks_at_many_rows_without_filling_the_cap_opens_the_gate() {
    let slot = LeadSlot::default();
    let (mut lead, _) = gated(
        &slot,
        vec![
            Step::Pending(rows_before_opening(10) - 1),
            Step::Pending(1),
            Step::Rows(1),
        ],
        10,
    );
    let (mut follower, follower_polls) = gated(&slot, vec![Step::Rows(2)], 10);
    assert_eq!(poll(&mut lead), Poll::Pending);
    assert_eq!(poll(&mut follower), Poll::Pending);
    assert_eq!(follower_polls.load(Ordering::SeqCst), 0);
    assert_eq!(poll(&mut lead), Poll::Pending);
    assert_eq!(poll(&mut follower), Poll::Ready(Some(2)));
    assert_eq!(poll(&mut lead), Poll::Ready(Some(1)));
}

#[test]
fn a_lead_that_looks_at_many_rows_within_one_poll_wakes_its_followers_before_it_returns() {
    let slot = LeadSlot::default();
    let (mut lead, _) = gated(
        &slot,
        vec![
            Step::Pending(0),
            Step::LookedAt(ReadCounter::RowsRemovedResidual, rows_before_opening(10)),
            Step::Rows(1),
        ],
        10,
    );
    let (mut follower, follower_polls) = gated(&slot, vec![Step::Rows(2)], 10);
    assert_eq!(poll(&mut lead), Poll::Pending);
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let follower_waker = waker(Arc::clone(&flag));
    let mut cx = Context::from_waker(&follower_waker);
    assert_eq!(poll_with(&mut follower, &mut cx), Poll::Pending);
    assert_eq!(poll(&mut lead), Poll::Ready(Some(0)));
    assert!(
        flag.0.load(Ordering::SeqCst),
        "a lead that has looked at enough rows must wake its follower without returning first"
    );
    assert_eq!(poll_with(&mut follower, &mut cx), Poll::Ready(Some(2)));
    assert_eq!(follower_polls.load(Ordering::SeqCst), 1);
    assert_eq!(poll(&mut lead), Poll::Ready(Some(1)));
}

#[test]
fn rows_a_delete_removes_count_as_rows_the_lead_has_looked_at() {
    for counter in [
        ReadCounter::RowsRemovedPositionDeletes,
        ReadCounter::RowsRemovedDeletionVectors,
        ReadCounter::RowsRemovedEqualityDeletes,
    ] {
        let slot = LeadSlot::default();
        let (mut lead, _) = gated(
            &slot,
            vec![
                Step::LookedAt(counter, rows_before_opening(10) - 1),
                Step::LookedAt(counter, 1),
                Step::Rows(10),
            ],
            10,
        );
        let (mut follower, follower_polls) = gated(&slot, vec![Step::Rows(2)], 10);
        assert_eq!(poll(&mut lead), Poll::Ready(Some(0)));
        assert_eq!(poll(&mut follower), Poll::Pending, "{counter:?}");
        assert_eq!(follower_polls.load(Ordering::SeqCst), 0);
        assert_eq!(poll(&mut lead), Poll::Ready(Some(0)));
        assert_eq!(poll(&mut follower), Poll::Ready(Some(2)), "{counter:?}");
        assert_eq!(poll(&mut lead), Poll::Ready(Some(10)));
    }
}

#[test]
fn a_lead_looks_at_one_row_group_of_rows_for_each_row_it_owes_before_the_others_start() {
    assert_eq!(rows_before_opening(0), ROWS_FOR_EACH_ROW_OWED);
    assert_eq!(rows_before_opening(1), 1_048_576);
    assert_eq!(rows_before_opening(3), 349_525);
    assert_eq!(rows_before_opening(10), 104_857);
    assert_eq!(rows_before_opening(16), ROWS_BEFORE_OPENING);
    assert_eq!(rows_before_opening(100), ROWS_BEFORE_OPENING);
    assert_eq!(rows_before_opening(usize::MAX), ROWS_BEFORE_OPENING);
    for (cap, owed) in [(1, 1_048_576), (100, ROWS_BEFORE_OPENING)] {
        let slot = LeadSlot::default();
        let (mut lead, _) = gated(
            &slot,
            vec![
                Step::LookedAt(ReadCounter::RowsRemovedResidual, owed - 1),
                Step::LookedAt(ReadCounter::RowsRemovedResidual, 1),
                Step::Rows(cap),
            ],
            cap,
        );
        let (mut follower, follower_polls) = gated(&slot, vec![Step::Rows(1)], cap);
        assert_eq!(poll(&mut lead), Poll::Ready(Some(0)));
        assert_eq!(poll(&mut follower), Poll::Pending, "cap {cap}");
        assert_eq!(follower_polls.load(Ordering::SeqCst), 0);
        assert_eq!(poll(&mut lead), Poll::Ready(Some(0)));
        assert_eq!(poll(&mut follower), Poll::Ready(Some(1)), "cap {cap}");
        assert_eq!(poll(&mut lead), Poll::Ready(Some(cap)));
    }
}

#[test]
fn a_lead_that_ends_or_is_dropped_before_the_cap_frees_its_followers() {
    let slot = LeadSlot::default();
    let (mut lead, _) = gated(&slot, vec![Step::Pending(0)], 10);
    let (mut follower, _) = gated(&slot, vec![Step::Rows(1)], 10);
    assert_eq!(poll(&mut lead), Poll::Pending);
    assert_eq!(poll(&mut follower), Poll::Pending);
    drop(lead);
    assert_eq!(poll(&mut follower), Poll::Ready(Some(1)));

    let slot = LeadSlot::default();
    let (mut lead, _) = gated(&slot, vec![Step::Rows(2)], 10);
    let (mut follower, _) = gated(&slot, vec![Step::Rows(5)], 10);
    assert_eq!(poll(&mut lead), Poll::Ready(Some(2)));
    assert_eq!(poll(&mut lead), Poll::Ready(None));
    assert_eq!(poll(&mut follower), Poll::Ready(Some(5)));
}

#[test]
fn the_slot_starts_a_new_gate_once_every_stream_of_the_last_is_gone() {
    let slot = LeadSlot::default();
    let (mut lead, _) = gated(&slot, vec![Step::Rows(3)], 3);
    let held = slot.join(&RUN);
    assert_eq!(poll(&mut lead), Poll::Ready(Some(3)));
    assert_eq!(held.phase(), Phase::Filled);
    assert!(Arc::ptr_eq(&held, &slot.join(&RUN)));
    drop(lead);
    drop(held);
    assert_eq!(slot.join(&RUN).phase(), Phase::Waiting);
    let (mut again, polls) = gated(&slot, vec![Step::Rows(3)], 3);
    assert_eq!(poll(&mut again), Poll::Ready(Some(3)));
    assert_eq!(polls.load(Ordering::SeqCst), 1);
}

#[test]
fn two_runs_of_one_plan_each_have_a_gate_of_their_own() {
    let slot = LeadSlot::default();
    let first: Arc<TaskContext> = Arc::default();
    let second: Arc<TaskContext> = Arc::default();
    let (mut first_lead, _) = gated_in(&slot, &first, vec![Step::Rows(10)], 10);
    let (mut first_follower, first_polls) = gated_in(&slot, &first, vec![Step::Rows(10)], 10);
    let (mut second_lead, second_polls) = gated_in(&slot, &second, vec![Step::Rows(10)], 10);
    let (mut second_follower, _) = gated_in(&slot, &second, vec![Step::Rows(10)], 10);
    assert_eq!(poll(&mut first_lead), Poll::Ready(Some(10)));
    assert_eq!(poll(&mut first_follower), Poll::Ready(None));
    assert_eq!(first_polls.load(Ordering::SeqCst), 0);
    assert_eq!(
        poll(&mut second_lead),
        Poll::Ready(Some(10)),
        "the first run filling its cap must not end the second run"
    );
    assert_eq!(second_polls.load(Ordering::SeqCst), 1);
    assert_eq!(poll(&mut second_follower), Poll::Ready(None));
    assert!(!Arc::ptr_eq(&slot.join(&first), &slot.join(&second)));
}
