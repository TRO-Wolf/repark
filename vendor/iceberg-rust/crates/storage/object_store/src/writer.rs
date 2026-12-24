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

use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{MultipartId, ObjectStoreExt, PutPayload};
use repark_iceberg_error::Result;
use repark_iceberg_io::FileWrite;

use crate::failure::{Failure, storage_failure};
use crate::storage::Bucket;

const CHUNK_SIZE: usize = 5 * 1024 * 1024;

pub(crate) struct S3Writer {
    bucket: Arc<Bucket>,
    object: Path,
    key: String,
    buffer: Vec<Bytes>,
    buffered: usize,
    cache: Option<Bytes>,
    upload: Option<MultipartId>,
    parts: Vec<PartId>,
    written: u64,
    closed: bool,
}

fn joined(parts: Vec<Bytes>) -> Bytes {
    match parts.len() {
        1 => parts.into_iter().next().unwrap_or_default(),
        _ => {
            let mut joined = BytesMut::with_capacity(parts.iter().map(Bytes::len).sum());
            for part in parts {
                joined.extend_from_slice(&part);
            }
            joined.freeze()
        }
    }
}

impl S3Writer {
    pub(crate) fn new(bucket: Arc<Bucket>, object: Path, key: String) -> Self {
        Self {
            bucket,
            object,
            key,
            buffer: Vec::new(),
            buffered: 0,
            cache: None,
            upload: None,
            parts: Vec::new(),
            written: 0,
            closed: false,
        }
    }

    fn context(&self, size: Option<usize>) -> Vec<(&'static str, String)> {
        let mut context = vec![("path", self.key.clone())];
        if let Some(size) = size {
            context.push(("size", size.to_string()));
        }
        context.push(("written", self.written.to_string()));
        context
    }

    fn failure(
        &self,
        error: &object_store::Error,
        size: Option<usize>,
    ) -> repark_iceberg_error::Error {
        let url = self.bucket.url(&self.key);
        storage_failure(error, "write", &url, &self.context(size))
    }

    async fn upload_part(&mut self, part: Bytes, size: Option<usize>) -> Result<()> {
        let Some(upload) = self.upload.as_ref() else {
            return Ok(());
        };
        let payload = PutPayload::from(part);
        let index = self.parts.len();
        let bucket = &self.bucket;
        let object = &self.object;
        let sent = bucket
            .retried("write", || {
                bucket
                    .store
                    .put_part(object, upload, index, payload.clone())
            })
            .await;
        match sent {
            Ok(part) => {
                self.parts.push(part);
                Ok(())
            }
            Err(error) => Err(self.failure(&error, size)),
        }
    }

    async fn push(&mut self, chunk: Bytes, size: Option<usize>) -> Result<()> {
        let Some(previous) = self.cache.take() else {
            self.cache = Some(chunk);
            return Ok(());
        };
        if self.upload.is_none() {
            let bucket = &self.bucket;
            let object = &self.object;
            let started = bucket
                .retried("write", || bucket.store.create_multipart(object))
                .await;
            match started {
                Ok(upload) => self.upload = Some(upload),
                Err(error) => {
                    self.cache = Some(previous);
                    return Err(self.failure(&error, size));
                }
            }
        }
        self.upload_part(previous, size).await?;
        self.cache = Some(chunk);
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        if self.upload.is_none() {
            let payload = PutPayload::from(self.cache.take().unwrap_or_default());
            let bucket = &self.bucket;
            let object = &self.object;
            let sent = bucket
                .retried("write", || bucket.store.put(object, payload.clone()))
                .await;
            return sent.map(|_| ()).map_err(|error| self.failure(&error, None));
        }
        if let Some(last) = self.cache.take() {
            self.upload_part(last, None).await?;
        }
        let completed = match self.upload.as_ref() {
            Some(upload) => {
                let _permit = self.bucket.permit().await;
                let parts = std::mem::take(&mut self.parts);
                self.bucket
                    .store
                    .complete_multipart(&self.object, upload, parts)
                    .await
                    .map(|_| ())
            }
            None => Ok(()),
        };
        completed.map_err(|error| self.failure(&error, None))
    }
}

#[async_trait]
impl FileWrite for S3Writer {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        let size = bs.len();
        if self.buffered + size < CHUNK_SIZE {
            self.buffered += size;
            self.buffer.push(bs);
            self.written += size as u64;
            return Ok(());
        }
        let mut parts = std::mem::take(&mut self.buffer);
        parts.push(bs);
        self.buffered = 0;
        self.push(joined(parts), Some(size)).await?;
        self.written += size as u64;
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        if self.closed {
            return Err(Failure::new(
                "Unexpected",
                "Writer::close",
                "writer has been closed or aborted",
            )
            .with("service", "s3")
            .with("path", self.key.clone())
            .into_error());
        }
        self.closed = true;
        if !self.buffer.is_empty() {
            let parts = std::mem::take(&mut self.buffer);
            self.buffered = 0;
            self.push(joined(parts), None).await?;
        }
        self.finish().await
    }
}
