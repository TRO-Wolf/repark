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
use futures::{Stream, StreamExt};
use repark_iceberg_error::Result;

use crate::scan::ArrowRecordBatchStream;

pub(crate) struct RowCapStream {
    inner: Option<ArrowRecordBatchStream>,
    remaining: usize,
}

impl RowCapStream {
    pub(crate) fn new(inner: ArrowRecordBatchStream, cap: usize) -> Self {
        Self {
            inner: (cap > 0).then_some(inner),
            remaining: cap,
        }
    }
}

impl Stream for RowCapStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(None);
        };
        match inner.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(batch))) if batch.num_rows() < this.remaining => {
                this.remaining -= batch.num_rows();
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(Some(Ok(batch))) => {
                let kept = this.remaining;
                this.remaining = 0;
                this.inner = None;
                Poll::Ready(Some(Ok(batch.slice(0, kept))))
            }
            Poll::Ready(None) => {
                this.inner = None;
                Poll::Ready(None)
            }
            other => other,
        }
    }
}

#[cfg(test)]
#[path = "row_cap_tests.rs"]
mod tests;
