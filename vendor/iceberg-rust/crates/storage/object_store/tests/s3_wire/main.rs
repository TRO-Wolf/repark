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

mod credentials;
mod failures;
mod fake_s3;
mod operations;
mod properties;
mod secrets;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use iceberg_storage_object_store::S3StorageFactory;
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_io::{FileIO, FileIOBuilder};

use crate::fake_s3::FakeS3;

pub const BUCKET: &str = "bucket";

pub struct Outcome<T> {
    pub result: Result<T>,
    pub lines: Vec<String>,
    pub elapsed: Duration,
}

impl<T> Outcome<T> {
    pub fn error_text(&self) -> String {
        match &self.result {
            Ok(_) => panic!("the operation succeeded"),
            Err(error) => error.to_string(),
        }
    }

    pub fn error(&self) -> &Error {
        match &self.result {
            Ok(_) => panic!("the operation succeeded"),
            Err(error) => error,
        }
    }

    pub fn value(self) -> T {
        match self.result {
            Ok(value) => value,
            Err(error) => panic!("the operation failed: {error}"),
        }
    }
}

pub fn base_props(server: &FakeS3) -> HashMap<String, String> {
    [
        ("s3.endpoint", server.endpoint()),
        ("s3.region", "us-east-1".to_string()),
        ("s3.access-key-id", "probe-key".to_string()),
        ("s3.secret-access-key", "probe-secret".to_string()),
        ("s3.path-style-access", "true".to_string()),
        ("s3.disable-config-load", "true".to_string()),
        ("s3.disable-ec2-metadata", "true".to_string()),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect()
}

pub fn file_io(props: HashMap<String, String>) -> FileIO {
    FileIOBuilder::new(Arc::new(S3StorageFactory::new("s3")))
        .with_props(props)
        .build()
}

pub fn location(key: &str) -> String {
    format!("s3://{BUCKET}/{key}")
}

pub fn shown(server: &FakeS3, text: &str) -> String {
    text.replace(&server.address.to_string(), "HOST")
}

pub async fn run<T>(server: &FakeS3, future: impl Future<Output = Result<T>>) -> Outcome<T> {
    server.take_seen();
    let started = Instant::now();
    let result = match tokio::time::timeout(Duration::from_secs(30), future).await {
        Ok(result) => result,
        Err(_) => Err(Error::new(ErrorKind::Unexpected, "no answer within 30 s")),
    };
    let elapsed = started.elapsed();
    let lines = server
        .take_seen()
        .iter()
        .map(|seen| {
            let mut line = seen.line();
            match &seen.signed_with {
                Some(key) => {
                    let _ = write!(line, " [signed by {key}]");
                }
                None => line.push_str(" [unsigned]"),
            }
            if seen.token {
                line.push_str(" [token]");
            }
            if seen.method == "PUT" || seen.method == "POST" {
                let _ = write!(line, " [body {} bytes]", seen.body_len);
            }
            line
        })
        .collect();
    Outcome {
        result,
        lines,
        elapsed,
    }
}

pub async fn write_with(io: &FileIO, path: &str, chunks: &[usize]) -> Result<()> {
    let mut writer = io.new_output(path)?.writer().await?;
    for (index, size) in chunks.iter().enumerate() {
        let fill = u8::try_from(index % 256).unwrap_or_default();
        writer.write(Bytes::from(vec![fill; *size])).await?;
    }
    writer.close().await
}
