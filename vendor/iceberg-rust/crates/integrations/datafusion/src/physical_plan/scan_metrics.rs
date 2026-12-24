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
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use datafusion::error::Result as DFResult;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder};
use futures::Stream;
use iceberg::arrow::{ClockedStream, ReadCounter, ReadMetrics};
use iceberg::scan::PruneCounter;

type BatchStream = Pin<Box<dyn Stream<Item = DFResult<RecordBatch>> + Send>>;

pub(crate) fn record_plan_counts(
    metrics: &ExecutionPlanMetricsSet,
    counts: &[(PruneCounter, u64)],
) {
    for (counter, value) in counts {
        MetricBuilder::new(metrics)
            .global_counter(counter.name())
            .add(usize::try_from(*value).unwrap_or(usize::MAX));
    }
}

pub(crate) struct FlushOnEnd {
    inner: ClockedStream<BatchStream>,
    metrics: ExecutionPlanMetricsSet,
    partition: usize,
    output_rows: usize,
    flushed: bool,
}

impl FlushOnEnd {
    pub(crate) fn new(
        inner: ClockedStream<BatchStream>,
        metrics: &ExecutionPlanMetricsSet,
        partition: usize,
    ) -> Self {
        Self {
            inner,
            metrics: metrics.clone(),
            partition,
            output_rows: 0,
            flushed: false,
        }
    }

    fn flush(&mut self) {
        if self.flushed {
            return;
        }
        self.flushed = true;
        flush_read_metrics(&self.metrics, self.partition, self.inner.metrics());
        MetricBuilder::new(&self.metrics)
            .output_rows(self.partition)
            .add(self.output_rows);
    }
}

pub(crate) fn flush_read_metrics(
    metrics: &ExecutionPlanMetricsSet,
    partition: usize,
    read_metrics: &Arc<ReadMetrics>,
) {
    for counter in ReadCounter::ALL {
        let value = read_metrics.take(counter);
        if counter == ReadCounter::BusyNanos {
            MetricBuilder::new(metrics)
                .elapsed_compute(partition)
                .add_duration(Duration::from_nanos(value));
            continue;
        }
        if value == 0 {
            continue;
        }
        if counter.is_time() {
            MetricBuilder::new(metrics)
                .subset_time(counter.name(), partition)
                .add_duration(Duration::from_nanos(value));
        } else {
            MetricBuilder::new(metrics)
                .counter(counter.name(), partition)
                .add(usize::try_from(value).unwrap_or(usize::MAX));
        }
    }
}

impl Stream for FlushOnEnd {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = Pin::new(&mut self.inner).poll_next(cx);
        match &polled {
            Poll::Ready(Some(Ok(batch))) => self.output_rows += batch.num_rows(),
            Poll::Ready(None) => self.flush(),
            _ => {}
        }
        polled
    }
}

impl Drop for FlushOnEnd {
    fn drop(&mut self) {
        self.flush();
    }
}
