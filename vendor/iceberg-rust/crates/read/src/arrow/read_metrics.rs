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

use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use futures::Stream;
use futures::stream::BoxStream;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::SchemaDescriptor;
use repark_iceberg_error::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReadCounter {
    FilesOpened,
    RowGroupsConsidered,
    RowGroupsSkippedStatistics,
    RowGroupsSkippedPageIndex,
    PagesConsidered,
    PagesSkippedPageIndex,
    RowsConsidered,
    RowsSkippedStatistics,
    RowsSkippedPageIndex,
    RowsDecoded,
    RowsRemovedRowFilter,
    RowsRemovedResidual,
    RowsRemovedPositionDeletes,
    RowsRemovedDeletionVectors,
    RowsRemovedEqualityDeletes,
    RowsEmitted,
    BatchesEmitted,
    BytesRead,
    Requests,
    OpenNanos,
    DecodeNanos,
    FilterNanos,
    BusyNanos,
    WaitNanos,
    DownstreamNanos,
}

impl ReadCounter {
    pub const ALL: [ReadCounter; 25] = [
        ReadCounter::FilesOpened,
        ReadCounter::RowGroupsConsidered,
        ReadCounter::RowGroupsSkippedStatistics,
        ReadCounter::RowGroupsSkippedPageIndex,
        ReadCounter::PagesConsidered,
        ReadCounter::PagesSkippedPageIndex,
        ReadCounter::RowsConsidered,
        ReadCounter::RowsSkippedStatistics,
        ReadCounter::RowsSkippedPageIndex,
        ReadCounter::RowsDecoded,
        ReadCounter::RowsRemovedRowFilter,
        ReadCounter::RowsRemovedResidual,
        ReadCounter::RowsRemovedPositionDeletes,
        ReadCounter::RowsRemovedDeletionVectors,
        ReadCounter::RowsRemovedEqualityDeletes,
        ReadCounter::RowsEmitted,
        ReadCounter::BatchesEmitted,
        ReadCounter::BytesRead,
        ReadCounter::Requests,
        ReadCounter::OpenNanos,
        ReadCounter::DecodeNanos,
        ReadCounter::FilterNanos,
        ReadCounter::BusyNanos,
        ReadCounter::WaitNanos,
        ReadCounter::DownstreamNanos,
    ];

    pub fn name(self) -> &'static str {
        match self {
            ReadCounter::FilesOpened => "files_opened",
            ReadCounter::RowGroupsConsidered => "row_groups_considered",
            ReadCounter::RowGroupsSkippedStatistics => "row_groups_skipped_statistics",
            ReadCounter::RowGroupsSkippedPageIndex => "row_groups_skipped_page_index",
            ReadCounter::PagesConsidered => "pages_considered",
            ReadCounter::PagesSkippedPageIndex => "pages_skipped_page_index",
            ReadCounter::RowsConsidered => "rows_considered",
            ReadCounter::RowsSkippedStatistics => "rows_skipped_statistics",
            ReadCounter::RowsSkippedPageIndex => "rows_skipped_page_index",
            ReadCounter::RowsDecoded => "rows_decoded",
            ReadCounter::RowsRemovedRowFilter => "rows_removed_row_filter",
            ReadCounter::RowsRemovedResidual => "rows_removed_residual",
            ReadCounter::RowsRemovedPositionDeletes => "rows_removed_position_deletes",
            ReadCounter::RowsRemovedDeletionVectors => "rows_removed_deletion_vectors",
            ReadCounter::RowsRemovedEqualityDeletes => "rows_removed_equality_deletes",
            ReadCounter::RowsEmitted => "rows_emitted",
            ReadCounter::BatchesEmitted => "batches_emitted",
            ReadCounter::BytesRead => "bytes_read",
            ReadCounter::Requests => "requests",
            ReadCounter::OpenNanos => "time_opening",
            ReadCounter::DecodeNanos => "time_decoding",
            ReadCounter::FilterNanos => "time_filtering",
            ReadCounter::BusyNanos => "time_busy",
            ReadCounter::WaitNanos => "time_waiting",
            ReadCounter::DownstreamNanos => "time_downstream",
        }
    }

    pub fn is_time(self) -> bool {
        matches!(
            self,
            ReadCounter::OpenNanos
                | ReadCounter::DecodeNanos
                | ReadCounter::FilterNanos
                | ReadCounter::BusyNanos
                | ReadCounter::WaitNanos
                | ReadCounter::DownstreamNanos
        )
    }

    fn index(self) -> usize {
        self as usize
    }
}

#[derive(Debug, Default)]
pub struct ReadMetrics {
    values: [AtomicU64; ReadCounter::ALL.len()],
    watch: OnceLock<CounterWatch>,
}

struct CounterWatch {
    counters: Vec<ReadCounter>,
    threshold: u64,
    reached: AtomicBool,
    on_reach: Box<dyn Fn() + Send + Sync>,
}

impl fmt::Debug for CounterWatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CounterWatch")
            .field("counters", &self.counters)
            .field("threshold", &self.threshold)
            .field("reached", &self.reached)
            .finish_non_exhaustive()
    }
}

impl CounterWatch {
    fn check(&self, metrics: &ReadMetrics) {
        if !self.reached.load(Ordering::Acquire)
            && metrics.sum(&self.counters) >= self.threshold
            && !self.reached.swap(true, Ordering::AcqRel)
        {
            (self.on_reach)();
        }
    }
}

impl ReadMetrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn add(&self, counter: ReadCounter, value: u64) {
        if value != 0 {
            self.values[counter.index()].fetch_add(value, Ordering::Relaxed);
            if let Some(watch) = self.watch.get()
                && watch.counters.contains(&counter)
            {
                watch.check(self);
            }
        }
    }

    pub fn sum(&self, counters: &[ReadCounter]) -> u64 {
        counters
            .iter()
            .map(|counter| self.get(*counter))
            .fold(0, u64::saturating_add)
    }

    pub fn watch(
        &self,
        counters: &[ReadCounter],
        threshold: u64,
        on_reach: impl Fn() + Send + Sync + 'static,
    ) {
        let _ = self.watch.set(CounterWatch {
            counters: counters.to_vec(),
            threshold,
            reached: AtomicBool::new(false),
            on_reach: Box::new(on_reach),
        });
        if let Some(watch) = self.watch.get() {
            watch.check(self);
        }
    }

    pub fn add_usize(&self, counter: ReadCounter, value: usize) {
        self.add(counter, u64::try_from(value).unwrap_or(u64::MAX));
    }

    pub fn add_duration(&self, counter: ReadCounter, elapsed: Duration) {
        self.add(
            counter,
            u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
        );
    }

    pub fn add_since(&self, counter: ReadCounter, start: Instant) {
        self.add_duration(counter, start.elapsed());
    }

    pub fn get(&self, counter: ReadCounter) -> u64 {
        self.values[counter.index()].load(Ordering::Relaxed)
    }

    pub fn take(&self, counter: ReadCounter) -> u64 {
        self.values[counter.index()].swap(0, Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> Vec<(ReadCounter, u64)> {
        ReadCounter::ALL
            .iter()
            .map(|counter| (*counter, self.get(*counter)))
            .collect()
    }

    pub fn merge_from(&self, other: &ReadMetrics) {
        for counter in ReadCounter::ALL {
            self.add(counter, other.get(counter));
        }
    }
}

pub(crate) fn row_group_rows(metadata: &ParquetMetaData, indices: &[usize]) -> u64 {
    indices
        .iter()
        .filter_map(|index| metadata.row_groups().get(*index))
        .map(|group| u64::try_from(group.num_rows()).unwrap_or(0))
        .sum()
}

pub(crate) fn selection_rows(selection: &RowSelection) -> u64 {
    u64::try_from(selection.row_count()).unwrap_or(u64::MAX)
}

pub(crate) fn count_pages(
    metadata: &ParquetMetaData,
    row_groups: &[usize],
    selection: Option<&RowSelection>,
    leaf_columns: &[usize],
) -> (u64, u64) {
    let Some(offset_index) = metadata.offset_index() else {
        return (0, 0);
    };
    let selected = selection.map(selected_ranges);
    let mut considered = 0u64;
    let mut skipped = 0u64;
    let mut base = 0u64;
    for group_index in row_groups {
        let Some(group) = metadata.row_groups().get(*group_index) else {
            continue;
        };
        let group_rows = u64::try_from(group.num_rows()).unwrap_or(0);
        let Some(columns) = offset_index.get(*group_index) else {
            base += group_rows;
            continue;
        };
        for leaf in leaf_columns {
            let Some(column) = columns.get(*leaf) else {
                continue;
            };
            let locations = column.page_locations();
            for (page, location) in locations.iter().enumerate() {
                considered += 1;
                let Some(ranges) = selected.as_ref() else {
                    continue;
                };
                let first = u64::try_from(location.first_row_index).unwrap_or(0);
                let end = locations.get(page + 1).map_or(group_rows, |next| {
                    u64::try_from(next.first_row_index).unwrap_or(group_rows)
                });
                if !overlaps(ranges, base + first, base + end) {
                    skipped += 1;
                }
            }
        }
        base += group_rows;
    }
    (considered, skipped)
}

pub(crate) fn projected_leaf_columns(
    mask: &ProjectionMask,
    schema: &SchemaDescriptor,
) -> Vec<usize> {
    (0..schema.num_columns())
        .filter(|leaf| mask.leaf_included(*leaf))
        .collect()
}

pub(crate) fn groups_without_rows(
    metadata: &ParquetMetaData,
    row_groups: &[usize],
    selection: &RowSelection,
) -> u64 {
    let ranges = selected_ranges(selection);
    let mut base = 0u64;
    let mut empty = 0u64;
    for group_index in row_groups {
        let rows = metadata
            .row_groups()
            .get(*group_index)
            .map_or(0, |group| u64::try_from(group.num_rows()).unwrap_or(0));
        if rows > 0 && !overlaps(&ranges, base, base + rows) {
            empty += 1;
        }
        base += rows;
    }
    empty
}

pub(crate) struct TimedFileStream {
    inner: BoxStream<'static, Result<RecordBatch>>,
    metrics: Arc<ReadMetrics>,
}

impl TimedFileStream {
    pub(crate) fn new(
        inner: BoxStream<'static, Result<RecordBatch>>,
        metrics: Arc<ReadMetrics>,
    ) -> Self {
        Self { inner, metrics }
    }
}

impl Stream for TimedFileStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let started = Instant::now();
        let polled = self.inner.as_mut().poll_next(cx);
        self.metrics.add_since(ReadCounter::DecodeNanos, started);
        if let Poll::Ready(Some(Ok(batch))) = &polled {
            self.metrics
                .add_usize(ReadCounter::RowsEmitted, batch.num_rows());
            self.metrics.add(ReadCounter::BatchesEmitted, 1);
        }
        polled
    }
}

pub struct ClockedStream<S> {
    inner: S,
    metrics: Arc<ReadMetrics>,
    returned: Option<(Instant, bool)>,
}

impl<S> ClockedStream<S> {
    pub fn new(inner: S, metrics: Arc<ReadMetrics>) -> Self {
        Self {
            inner,
            metrics,
            returned: None,
        }
    }

    pub fn metrics(&self) -> &Arc<ReadMetrics> {
        &self.metrics
    }
}

impl<S: Stream + Unpin> Stream for ClockedStream<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let started = Instant::now();
        if let Some((at, pending)) = self.returned.take() {
            let counter = if pending {
                ReadCounter::WaitNanos
            } else {
                ReadCounter::DownstreamNanos
            };
            self.metrics
                .add_duration(counter, started.saturating_duration_since(at));
        }
        let polled = Pin::new(&mut self.inner).poll_next(cx);
        let ended = Instant::now();
        self.metrics.add_duration(
            ReadCounter::BusyNanos,
            ended.saturating_duration_since(started),
        );
        self.returned = match &polled {
            Poll::Pending => Some((ended, true)),
            Poll::Ready(Some(_)) => Some((ended, false)),
            Poll::Ready(None) => None,
        };
        polled
    }
}

fn selected_ranges(selection: &RowSelection) -> Vec<(u64, u64)> {
    let mut ranges = Vec::new();
    let mut offset = 0u64;
    for selector in selection.iter() {
        let rows = u64::try_from(selector.row_count).unwrap_or(u64::MAX);
        if !selector.skip && rows > 0 {
            ranges.push((offset, offset + rows));
        }
        offset = offset.saturating_add(rows);
    }
    ranges
}

fn overlaps(ranges: &[(u64, u64)], start: u64, end: u64) -> bool {
    let index = ranges.partition_point(|(_, range_end)| *range_end <= start);
    ranges
        .get(index)
        .is_some_and(|(range_start, _)| *range_start < end)
}

#[cfg(test)]
mod tests {
    use parquet::arrow::arrow_reader::RowSelector;

    use super::*;

    #[test]
    fn every_counter_has_a_distinct_name_and_slot() {
        let names: std::collections::HashSet<&str> = ReadCounter::ALL
            .iter()
            .map(|counter| counter.name())
            .collect();
        assert_eq!(names.len(), ReadCounter::ALL.len());
        for (index, counter) in ReadCounter::ALL.iter().enumerate() {
            assert_eq!(counter.index(), index);
        }
    }

    #[test]
    fn add_take_and_merge_keep_totals() {
        let metrics = ReadMetrics::new();
        metrics.add(ReadCounter::RowsEmitted, 5);
        metrics.add_usize(ReadCounter::RowsEmitted, 7);
        let other = ReadMetrics::new();
        other.merge_from(&metrics);
        assert_eq!(other.get(ReadCounter::RowsEmitted), 12);
        assert_eq!(metrics.take(ReadCounter::RowsEmitted), 12);
        assert_eq!(metrics.get(ReadCounter::RowsEmitted), 0);
    }

    #[test]
    fn a_watch_calls_once_when_its_counters_together_reach_the_threshold() {
        use std::sync::atomic::AtomicUsize;

        let metrics = ReadMetrics::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&calls);
        metrics.watch(
            &[
                ReadCounter::RowsRemovedResidual,
                ReadCounter::RowsRemovedRowFilter,
            ],
            10,
            move || {
                seen.fetch_add(1, Ordering::SeqCst);
            },
        );
        metrics.add(ReadCounter::RowsEmitted, 100);
        metrics.add(ReadCounter::RowsRemovedResidual, 6);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        metrics.add(ReadCounter::RowsRemovedRowFilter, 4);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        metrics.add(ReadCounter::RowsRemovedResidual, 50);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let late = ReadMetrics::new();
        late.add(ReadCounter::RowsRemovedResidual, 11);
        let seen = Arc::clone(&calls);
        late.watch(&[ReadCounter::RowsRemovedResidual], 10, move || {
            seen.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn overlap_finds_selected_rows_inside_a_page() {
        let selection = RowSelection::from(vec![
            RowSelector::skip(10),
            RowSelector::select(5),
            RowSelector::skip(85),
        ]);
        let ranges = selected_ranges(&selection);
        assert_eq!(ranges, vec![(10, 15)]);
        assert!(!overlaps(&ranges, 0, 10));
        assert!(overlaps(&ranges, 0, 11));
        assert!(overlaps(&ranges, 14, 20));
        assert!(!overlaps(&ranges, 15, 100));
    }
}
