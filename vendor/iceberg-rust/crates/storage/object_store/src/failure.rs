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

use std::error::Error as StdError;
use std::fmt::{self, Display, Formatter};

use aws_credential_types::provider::error::CredentialsError;
use object_store::client::HttpError;
use repark_iceberg_error::{Error, ErrorKind};
use serde::Deserialize;

use crate::redact::{RedactedError, redacted_location};

const STATUS_MARKER: &str = "status code: ";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Persistence {
    Permanent,
    Persistent,
}

#[derive(Debug)]
pub(crate) struct Failure {
    kind: &'static str,
    persistence: Persistence,
    operation: &'static str,
    context: Vec<(&'static str, String)>,
    message: String,
    source: Option<String>,
}

impl Failure {
    pub(crate) fn new(
        kind: &'static str,
        operation: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            persistence: Persistence::Persistent,
            operation,
            context: Vec::new(),
            message: message.into(),
            source: None,
        }
    }

    pub(crate) fn permanent(mut self) -> Self {
        self.persistence = Persistence::Permanent;
        self
    }

    pub(crate) fn with(mut self, key: &'static str, value: impl Into<String>) -> Self {
        self.context.push((key, value.into()));
        self
    }

    pub(crate) fn with_all(mut self, context: &[(&'static str, String)]) -> Self {
        self.context.extend(context.iter().cloned());
        self
    }

    pub(crate) fn with_source(mut self, source: String) -> Self {
        self.source = Some(source);
        self
    }

    pub(crate) fn into_error(self) -> Error {
        Error::new(ErrorKind::Unexpected, "Failure in doing io operation")
            .with_source(RedactedError::new(&self))
    }

    pub(crate) fn into_error_with(self, kind: ErrorKind, message: String) -> Error {
        Error::new(kind, message).with_source(RedactedError::new(&self))
    }
}

impl Display for Failure {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let persistence = match self.persistence {
            Persistence::Permanent => "permanent",
            Persistence::Persistent => "persistent",
        };
        write!(f, "{} ({persistence}) at {}", self.kind, self.operation)?;
        if !self.context.is_empty() {
            let context = self
                .context
                .iter()
                .map(|(key, value)| format!("{key}: {value}"))
                .collect::<Vec<_>>()
                .join(", ");
            write!(f, ", context: {{ {context} }}")?;
        }
        if !self.message.is_empty() {
            write!(f, " => {}", self.message)?;
        }
        if let Some(source) = &self.source {
            write!(f, ", source: {source}")?;
        }
        Ok(())
    }
}

impl StdError for Failure {}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct S3Error {
    code: String,
    message: String,
    resource: String,
    request_id: String,
}

fn status_kind(status: u16) -> &'static str {
    match status {
        403 => "PermissionDenied",
        404 => "NotFound",
        304 | 409 | 412 => "ConditionNotMatch",
        429 => "RateLimited",
        _ => "Unexpected",
    }
}

fn code_kind(code: &str) -> Option<&'static str> {
    match code {
        "NoSuchBucket" => Some("ConfigInvalid"),
        "RequestTimeout" | "InternalError" | "OperationAborted" | "ServiceUnavailable" => {
            Some("Unexpected")
        }
        "SlowDown"
        | "TooManyRequests"
        | "ExceedAccountQPSLimit"
        | "ExceedAccountRateLimit"
        | "ExceedBucketQPSLimit"
        | "ExceedBucketRateLimit" => Some("RateLimited"),
        _ => None,
    }
}

pub(crate) fn chain<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    std::iter::successors(Some(error), |&level| level.source())
}

pub(crate) fn status_and_body(error: &(dyn StdError + 'static)) -> Option<(u16, String)> {
    chain(error).find_map(|level| {
        let text = level.to_string();
        let at = text.find(STATUS_MARKER)?;
        let rest = &text[at + STATUS_MARKER.len()..];
        let status = rest.get(..3)?.parse::<u16>().ok()?;
        let body = rest.split_once(": ").map_or("", |(_, body)| body);
        Some((status, body.to_string()))
    })
}

pub(crate) fn transport_source(error: &(dyn StdError + 'static), url: &str) -> Option<String> {
    let http = chain(error).find_map(|level| level.downcast_ref::<HttpError>())?;
    let sent = chain(http).find_map(|level| level.downcast_ref::<reqwest::Error>());
    Some(match sent {
        Some(sent) if sent.url().is_none() => format!("{sent} for url ({url})"),
        Some(sent) => sent.to_string(),
        None => http.to_string(),
    })
}

pub(crate) fn response_failure(
    status: u16,
    body: &str,
    operation: &'static str,
    uri: &str,
    context: &[(&'static str, String)],
) -> Failure {
    let parsed = quick_xml::de::from_str::<S3Error>(body)
        .ok()
        .filter(|error| !error.code.is_empty());
    let kind = parsed
        .as_ref()
        .and_then(|error| code_kind(&error.code))
        .unwrap_or_else(|| status_kind(status));
    let message = match &parsed {
        Some(error) => format!(
            "S3Error {{ code: {:?}, message: {:?}, resource: {:?}, request_id: {:?} }}",
            error.code, error.message, error.resource, error.request_id
        ),
        None => body.to_string(),
    };
    Failure::new(kind, operation, message)
        .with("uri", uri.to_string())
        .with(
            "response",
            format!("Parts {{ status: {status}, version: HTTP/1.1, headers: {{}} }}"),
        )
        .with("service", "s3")
        .with_all(context)
}

pub(crate) fn request_failure(
    error: &object_store::Error,
    operation: &'static str,
    url: &str,
    context: &[(&'static str, String)],
) -> Failure {
    if let Some(credentials) =
        chain(error).find_map(|level| level.downcast_ref::<CredentialsError>())
    {
        return match credentials {
            CredentialsError::CredentialsNotLoaded(_) => no_credential_failure(operation, context),
            _ => credential_load_failure(operation, context, credentials),
        };
    }
    if let Some((status, body)) = status_and_body(error) {
        return response_failure(status, &body, operation, url, context);
    }
    if let Some(source) = transport_source(error, url) {
        return Failure::new("Unexpected", operation, "send http request")
            .with("url", url.to_string())
            .with("called", "http_util::Client::send")
            .with("service", "s3")
            .with_all(context)
            .with_source(source);
    }
    Failure::new("Unexpected", operation, error.to_string())
        .with("service", "s3")
        .with_all(context)
}

pub(crate) fn storage_failure(
    error: &object_store::Error,
    operation: &'static str,
    url: &str,
    context: &[(&'static str, String)],
) -> Error {
    request_failure(error, operation, url, context).into_error()
}

pub(crate) fn short_read(expected: u64, actual: u64) -> Error {
    Failure::new("Unexpected", "", "reader got too little data")
        .with("expect", expected.to_string())
        .with("actual", actual.to_string())
        .into_error()
}

pub(crate) fn file_exists(location: &str, failure: Failure) -> Error {
    failure.into_error_with(
        ErrorKind::PreconditionFailed,
        format!(
            "Cannot create {}: file already exists",
            redacted_location(location)
        ),
    )
}

fn no_credential_failure(operation: &'static str, context: &[(&'static str, String)]) -> Failure {
    Failure::new(
        "PermissionDenied",
        operation,
        "no valid credential found and anonymous access is not allowed",
    )
    .with("service", "s3")
    .with_all(context)
}

fn credential_load_failure(
    operation: &'static str,
    context: &[(&'static str, String)],
    source: &(dyn StdError + 'static),
) -> Failure {
    let texts: Vec<String> = chain(source).map(ToString::to_string).collect();
    Failure::new(
        "Unexpected",
        operation,
        "loading credential to sign http request",
    )
    .with("service", "s3")
    .with_all(context)
    .with_source(texts.join(": "))
}

pub(crate) fn credential_failure(
    operation: &'static str,
    context: &[(&'static str, String)],
    source: &(dyn StdError + 'static),
) -> Error {
    credential_load_failure(operation, context, source).into_error()
}

pub(crate) fn region_missing() -> Error {
    Failure::new(
        "ConfigInvalid",
        "Builder::build",
        "region is missing. Please find it by S3::detect_region() or set them in env.",
    )
    .permanent()
    .with("service", "s3")
    .into_error()
}

pub(crate) fn build_failure(error: &object_store::Error) -> Error {
    Failure::new("ConfigInvalid", "Builder::build", error.to_string())
        .permanent()
        .with("service", "s3")
        .into_error()
}
