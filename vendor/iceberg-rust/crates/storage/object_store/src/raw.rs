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

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http::{Method, StatusCode};
use md5::{Digest, Md5};
use object_store::CredentialProvider;
use object_store::aws::AwsAuthorizer;
use object_store::client::{HttpError, HttpErrorKind, HttpRequestBody};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use repark_iceberg_error::{Error, Result};
use serde::Deserialize;

use crate::client::{STORAGE_MAX_RETRIES, shared_http};
use crate::failure::{Failure, response_failure, storage_failure};
use crate::storage::Bucket;

const QUERY_VALUE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

const PATH_SEGMENT: &AsciiSet = &QUERY_VALUE.remove(b'/');

pub(crate) const DELETE_BATCH: usize = 1000;

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct ListBucketResult {
    contents: Vec<ListedObject>,
    is_truncated: Option<bool>,
    next_continuation_token: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub(crate) struct ListedObject {
    pub(crate) key: String,
    pub(crate) size: u64,
    pub(crate) last_modified: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct DeleteResult {
    error: Vec<DeleteError>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct DeleteError {
    key: String,
    code: String,
    message: String,
}

pub(crate) struct ListPage {
    pub(crate) objects: Vec<ListedObject>,
    pub(crate) next: Option<String>,
}

pub(crate) fn encoded_key(key: &str) -> String {
    utf8_percent_encode(key, PATH_SEGMENT).to_string()
}

pub(crate) fn object_url(endpoint: &str, key: &str) -> String {
    format!("{endpoint}/{}", encoded_key(key))
}

fn query_value(value: &str) -> String {
    utf8_percent_encode(value, QUERY_VALUE).to_string()
}

struct Answer {
    status: StatusCode,
    body: Bytes,
}

enum Attempt {
    Answered(Answer),
    Transport(HttpError),
}

fn retryable_status(status: StatusCode) -> bool {
    status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::CONFLICT
        || status.as_u16() == 499
}

fn retryable_transport(error: &HttpError) -> bool {
    !matches!(error.kind(), HttpErrorKind::Decode)
}

impl Bucket {
    async fn send_raw(
        &self,
        method: Method,
        url: &str,
        body: Bytes,
        headers: &[(&'static str, String)],
    ) -> std::result::Result<Attempt, object_store::Error> {
        let mut request = http::Request::builder().method(method).uri(url);
        for (name, value) in headers {
            request = request.header(*name, value.as_str());
        }
        let mut request = request
            .body(HttpRequestBody::from(body))
            .map_err(|source| object_store::Error::Generic {
                store: "S3",
                source: Box::new(source),
            })?;
        if let Some(signer) = &self.signer {
            let credential = signer.get_credential().await?;
            AwsAuthorizer::new(&credential, "s3", &self.region)
                .with_sign_payload(false)
                .authorize(&mut request, None);
        }
        match shared_http().execute(request).await {
            Ok(response) => {
                let status = response.status();
                match response.into_body().bytes().await {
                    Ok(body) => Ok(Attempt::Answered(Answer { status, body })),
                    Err(error) => Ok(Attempt::Transport(error)),
                }
            }
            Err(error) => Ok(Attempt::Transport(error)),
        }
    }

    async fn request(
        &self,
        method: Method,
        url: &str,
        body: Bytes,
        headers: &[(&'static str, String)],
        operation: &'static str,
        context: &[(&'static str, String)],
    ) -> Result<Bytes> {
        let mut delay = Duration::from_secs(1);
        let mut retries = 0;
        loop {
            let permit = self.permit().await;
            let attempt = self
                .send_raw(method.clone(), url, body.clone(), headers)
                .await
                .map_err(|error| storage_failure(&error, operation, url, context))?;
            let retry = match &attempt {
                Attempt::Answered(answer) if answer.status.is_success() => {
                    return Ok(answer.body.clone());
                }
                Attempt::Answered(answer) => retryable_status(answer.status),
                Attempt::Transport(error) => retryable_transport(error),
            };
            if !retry || retries >= STORAGE_MAX_RETRIES {
                return Err(match attempt {
                    Attempt::Answered(answer) => response_failure(
                        answer.status.as_u16(),
                        &String::from_utf8_lossy(&answer.body),
                        operation,
                        url,
                        context,
                    )
                    .into_error(),
                    Attempt::Transport(error) => {
                        let wrapped = object_store::Error::Generic {
                            store: "S3",
                            source: Box::new(error),
                        };
                        storage_failure(&wrapped, operation, url, context)
                    }
                });
            }
            drop(permit);
            tracing::warn!(
                retry_after_seconds = delay.as_secs_f64(),
                operation,
                "retrying a storage operation"
            );
            tokio::time::sleep(delay).await;
            delay *= 2;
            retries += 1;
        }
    }

    pub(crate) async fn list_page(
        &self,
        prefix: &str,
        token: Option<&str>,
        max_keys: Option<usize>,
        operation: &'static str,
        context: &[(&'static str, String)],
    ) -> Result<ListPage> {
        let mut query = Vec::new();
        if let Some(token) = token {
            query.push(format!("continuation-token={}", query_value(token)));
        }
        query.push("list-type=2".to_string());
        if let Some(max_keys) = max_keys {
            query.push(format!("max-keys={max_keys}"));
        }
        if !prefix.is_empty() {
            query.push(format!("prefix={}", query_value(prefix)));
        }
        let url = format!("{}?{}", self.endpoint, query.join("&"));
        let body = self
            .request(Method::GET, &url, Bytes::new(), &[], operation, context)
            .await?;
        let parsed: ListBucketResult =
            quick_xml::de::from_reader(body.as_ref()).map_err(|error| {
                Failure::new(
                    "Unexpected",
                    operation,
                    format!("list response is invalid: {error}"),
                )
                .with("service", "s3")
                .with_all(context)
                .into_error()
            })?;
        let next = match parsed.is_truncated {
            Some(false) => None,
            _ => parsed
                .next_continuation_token
                .filter(|token| !token.is_empty()),
        };
        Ok(ListPage {
            objects: parsed.contents,
            next,
        })
    }

    pub(crate) async fn delete_keys(&self, keys: &[String]) -> Result<()> {
        match keys {
            [] => Ok(()),
            [key] => {
                let url = object_url(&self.endpoint, key);
                let context = [("deleted", "0".to_string())];
                self.request(Method::DELETE, &url, Bytes::new(), &[], "delete", &context)
                    .await
                    .map(|_| ())
            }
            keys => {
                let mut body = String::from("<Delete>");
                for key in keys {
                    body.push_str("<Object><Key>");
                    body.push_str(&quick_xml::escape::escape(key.as_str()));
                    body.push_str("</Key></Object>");
                }
                body.push_str("</Delete>");
                let digest = STANDARD.encode(Md5::digest(body.as_bytes()));
                let url = format!("{}/?delete", self.endpoint);
                let headers = [
                    ("content-md5", digest),
                    ("content-type", "application/xml".to_string()),
                ];
                let context = [("deleted", "0".to_string())];
                let answer = self
                    .request(
                        Method::POST,
                        &url,
                        Bytes::from(body),
                        &headers,
                        "delete",
                        &context,
                    )
                    .await?;
                let result: DeleteResult =
                    quick_xml::de::from_reader(answer.as_ref()).map_err(|error| {
                        Failure::new(
                            "Unexpected",
                            "delete",
                            format!("delete response is invalid: {error}"),
                        )
                        .with("service", "s3")
                        .with_all(&context)
                        .into_error()
                    })?;
                match result.error.into_iter().next() {
                    None => Ok(()),
                    Some(refused) => Err(delete_refusal(&self.endpoint, refused)),
                }
            }
        }
    }
}

fn delete_refusal(endpoint: &str, refused: DeleteError) -> Error {
    let kind = match refused.code.as_str() {
        "AccessDenied" => "PermissionDenied",
        "NoSuchKey" => "NotFound",
        _ => "Unexpected",
    };
    Failure::new(
        kind,
        "delete",
        format!(
            "S3Error {{ code: {:?}, message: {:?}, resource: {:?}, request_id: \"\" }}",
            refused.code, refused.message, refused.key
        ),
    )
    .with("uri", object_url(endpoint, &refused.key))
    .with("service", "s3")
    .into_error()
}
