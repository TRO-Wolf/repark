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
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_schema::ArrowError;
use arrow_select::coalesce::BatchCoalescer;
use futures::{Stream, StreamExt};
use repark_iceberg_error::{Error, ErrorKind, Result};

pub(crate) struct CoalescedStream<S> {
    inner: S,
    target: usize,
    coalescer: Option<BatchCoalescer>,
    ended: bool,
}

impl<S> CoalescedStream<S> {
    pub(crate) fn new(inner: S, target: usize) -> Self {
        Self {
            inner,
            target: target.max(1),
            coalescer: None,
            ended: false,
        }
    }
}

fn coalesce_error(error: ArrowError) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        "Failed to coalesce filtered Parquet batches",
    )
    .with_source(error)
}

impl<S: Stream<Item = Result<RecordBatch>> + Unpin> Stream for CoalescedStream<S> {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(batch) = this
                .coalescer
                .as_mut()
                .and_then(BatchCoalescer::next_completed_batch)
            {
                return Poll::Ready(Some(Ok(batch)));
            }
            if this.ended {
                return Poll::Ready(None);
            }
            match this.inner.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(batch))) => {
                    let target = this.target;
                    let coalescer = this.coalescer.get_or_insert_with(|| {
                        BatchCoalescer::new(batch.schema(), target)
                            .with_biggest_coalesce_batch_size(Some(target / 2))
                    });
                    if let Err(error) = coalescer.push_batch(batch) {
                        return Poll::Ready(Some(Err(coalesce_error(error))));
                    }
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => {
                    this.ended = true;
                    if let Some(coalescer) = this.coalescer.as_mut()
                        && let Err(error) = coalescer.finish_buffered_batch()
                    {
                        return Poll::Ready(Some(Err(coalesce_error(error))));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "coalesce_stream_tests.rs"]
mod tests;
