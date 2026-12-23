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

use std::fmt::Debug;

use anyhow::anyhow;
use aws_sdk_glue::config::http::HttpResponse;
use aws_sdk_glue::error::{ProvideErrorMetadata, SdkError};
use iceberg::{Error, ErrorKind, NamespaceIdent, TableIdent};

/// Format AWS SDK error into iceberg error
pub(crate) fn from_aws_sdk_error<T>(error: aws_sdk_glue::error::SdkError<T>) -> Error
where T: Debug {
    Error::new(
        ErrorKind::Unexpected,
        "Operation failed for hitting aws sdk error".to_string(),
    )
    .with_source(anyhow!("aws sdk error: {error:?}"))
}

const ENTITY_NOT_FOUND: &str = "EntityNotFoundException";
const ALREADY_EXISTS: &str = "AlreadyExistsException";

#[derive(Clone, Copy)]
pub(crate) enum Asked<'a> {
    Namespace(&'a NamespaceIdent),
    NewNamespace(&'a NamespaceIdent),
    Table(&'a TableIdent),
    NewTable(&'a TableIdent),
}

pub(crate) fn from_glue_answer<T>(error: SdkError<T>, asked: Asked<'_>) -> Error
where T: ProvideErrorMetadata + Debug {
    let code = error
        .as_service_error()
        .and_then(ProvideErrorMetadata::code);
    let answered = match (asked, code) {
        (Asked::Namespace(namespace), Some(ENTITY_NOT_FOUND)) => no_such_namespace(namespace),
        (Asked::NewTable(table), Some(ENTITY_NOT_FOUND)) => no_such_namespace(table.namespace()),
        (Asked::Table(table), Some(ENTITY_NOT_FOUND)) => no_such_table(table),
        (Asked::NewNamespace(namespace), Some(ALREADY_EXISTS)) => namespace_exists(namespace),
        (Asked::NewTable(table), Some(ALREADY_EXISTS)) => table_exists(table),
        _ => return from_aws_sdk_error(error),
    };
    tracing::debug!(?error, "the service answer behind {answered}");
    answered
}

pub(crate) fn no_such_namespace(namespace: &NamespaceIdent) -> Error {
    Error::new(
        ErrorKind::NamespaceNotFound,
        format!("No such namespace: {namespace:?}"),
    )
}

pub(crate) fn no_such_table(table: &TableIdent) -> Error {
    Error::new(ErrorKind::TableNotFound, format!("No such table: {table:?}"))
}

fn namespace_exists(namespace: &NamespaceIdent) -> Error {
    Error::new(
        ErrorKind::NamespaceAlreadyExists,
        format!("Cannot create namespace {namespace:?}. Namespace already exists."),
    )
}

fn table_exists(table: &TableIdent) -> Error {
    Error::new(
        ErrorKind::TableAlreadyExists,
        format!("Cannot create table {table:?}. Table already exists."),
    )
}

/// Format AWS Build error into iceberg error
pub(crate) fn from_aws_build_error(error: aws_sdk_glue::error::BuildError) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        "Operation failed for hitting aws build error".to_string(),
    )
    .with_source(anyhow!("aws build error: {error:?}"))
}

/// Where a failed AWS SDK COMMIT call stopped, classified sent-vs-unsent (GAP_MATRIX row R157).
pub(crate) enum CommitSendDisposition {
    /// The request provably never left the client — the failure keeps its terminal mapping.
    NeverSent,
    /// The request MAY have reached the service: the commit outcome is ambiguous and must map
    /// to `ErrorKind::CommitStateUnknown` (retrying could apply the same update twice).
    MaybeSent,
    /// The service definitively responded with a modeled error — classify by the service error.
    ResponseReceived,
}

pub(crate) fn classify_commit_send_disposition<E>(
    error: &aws_sdk_glue::error::SdkError<E, HttpResponse>,
) -> CommitSendDisposition {
    use aws_sdk_glue::error::SdkError;
    match error {
        SdkError::ConstructionFailure(_) => CommitSendDisposition::NeverSent,
        SdkError::DispatchFailure(dispatch)
            if dispatch.is_user() || connection_refused(dispatch.as_connector_error()) =>
        {
            CommitSendDisposition::NeverSent
        }
        SdkError::ServiceError(context)
            if context.raw().status().is_success() || context.raw().status().is_server_error() =>
        {
            CommitSendDisposition::MaybeSent
        }
        SdkError::ServiceError(_) => CommitSendDisposition::ResponseReceived,
        _ => CommitSendDisposition::MaybeSent,
    }
}

const MAX_SOURCE_DEPTH: usize = 16;

fn connection_refused(error: Option<&aws_sdk_glue::error::ConnectorError>) -> bool {
    let first = error.and_then(std::error::Error::source);
    std::iter::successors(first, |error| error.source())
        .take(MAX_SOURCE_DEPTH)
        .filter_map(|error| error.downcast_ref::<std::io::Error>())
        .any(|error| error.kind() == std::io::ErrorKind::ConnectionRefused)
}

#[cfg(test)]
mod tests {
    use aws_sdk_glue::error::ConnectorError;

    use super::*;

    type TestSdkError = aws_sdk_glue::error::SdkError<(), HttpResponse>;

    fn response(status: u16) -> HttpResponse {
        HttpResponse::new(status.try_into().expect("a valid HTTP status"), "".into())
    }

    fn boxed(msg: &str) -> Box<dyn std::error::Error + Send + Sync> {
        msg.to_string().into()
    }

    /// Risk (GAP_MATRIX row R157): a POST-SEND ambiguous failure (operation timeout, io/timeout
    /// dispatch failure, unparsable response) is classified NeverSent/terminal — an outer loop
    /// or caller then re-runs a commit Glue may already have applied (duplicate rows). Pins the
    /// ambiguous side of the split.
    #[test]
    fn test_post_send_ambiguous_sdk_failures_classify_maybe_sent() {
        let ambiguous: Vec<(&str, TestSdkError)> = vec![
            ("timeout", TestSdkError::timeout_error(boxed("timed out"))),
            (
                "dispatch-io",
                TestSdkError::dispatch_failure(ConnectorError::io(boxed("reset mid-exchange"))),
            ),
            (
                "dispatch-timeout",
                TestSdkError::dispatch_failure(ConnectorError::timeout(boxed("stalled"))),
            ),
            (
                "response-error",
                TestSdkError::response_error(boxed("unparsable response"), response(200)),
            ),
            (
                "service-error-2xx",
                TestSdkError::service_error((), response(200)),
            ),
        ];
        for (label, sdk_error) in ambiguous {
            assert!(
                matches!(
                    classify_commit_send_disposition(&sdk_error),
                    CommitSendDisposition::MaybeSent
                ),
                "{label}: a post-send failure must classify as MaybeSent (unknown outcome)"
            );
        }
    }

    /// Risk (GAP_MATRIX row R157, the over-broadening direction): a failure that provably never
    /// sent the request (request construction, client-side dispatch setup) — or a definitive
    /// service response — is classified ambiguous, sending callers into needless commit
    /// reconciliation. Pins the never-sent and response-received sides of the split.
    #[test]
    fn test_never_sent_and_service_response_do_not_classify_maybe_sent() {
        assert!(matches!(
            classify_commit_send_disposition(&TestSdkError::construction_failure(boxed(
                "invalid request"
            ))),
            CommitSendDisposition::NeverSent
        ));
        assert!(matches!(
            classify_commit_send_disposition(&TestSdkError::dispatch_failure(
                ConnectorError::user(boxed("client-side setup failure"))
            )),
            CommitSendDisposition::NeverSent
        ));
        assert!(matches!(
            classify_commit_send_disposition(&TestSdkError::service_error((), response(400))),
            CommitSendDisposition::ResponseReceived
        ));
    }

    #[test]
    fn test_closed_and_unclassified_dispatch_failures_classify_maybe_sent() {
        let closed = TestSdkError::dispatch_failure(ConnectorError::other(
            boxed("connection closed before message completed"),
            Some(aws_config::retry::ErrorKind::TransientError),
        ));
        assert!(matches!(
            classify_commit_send_disposition(&closed),
            CommitSendDisposition::MaybeSent
        ));
        let unclassified =
            TestSdkError::dispatch_failure(ConnectorError::other(boxed("unrecognized"), None));
        assert!(matches!(
            classify_commit_send_disposition(&unclassified),
            CommitSendDisposition::MaybeSent
        ));
    }

    #[test]
    fn test_server_error_reply_is_maybe_sent_and_client_error_reply_is_received() {
        for status in [500, 503] {
            assert!(matches!(
                classify_commit_send_disposition(&TestSdkError::service_error(
                    (),
                    response(status)
                )),
                CommitSendDisposition::MaybeSent
            ));
        }
        for status in [400, 403, 409] {
            assert!(matches!(
                classify_commit_send_disposition(&TestSdkError::service_error(
                    (),
                    response(status)
                )),
                CommitSendDisposition::ResponseReceived
            ));
        }
    }

    #[test]
    fn test_refused_connection_classifies_never_sent_and_reset_stays_maybe_sent() {
        let refused = TestSdkError::dispatch_failure(ConnectorError::io(Box::new(
            std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
        )));
        assert!(matches!(
            classify_commit_send_disposition(&refused),
            CommitSendDisposition::NeverSent
        ));
        let reset = TestSdkError::dispatch_failure(ConnectorError::io(Box::new(
            std::io::Error::from(std::io::ErrorKind::ConnectionReset),
        )));
        assert!(matches!(
            classify_commit_send_disposition(&reset),
            CommitSendDisposition::MaybeSent
        ));
    }

    #[test]
    fn test_service_answers_map_to_the_local_catalog_errors_without_the_sdk_text() {
        use aws_sdk_glue::error::ErrorMetadata;
        use aws_sdk_glue::operation::get_table::GetTableError;

        let answer = |code: &str| {
            SdkError::service_error(
                GetTableError::generic(
                    ErrorMetadata::builder()
                        .code(code)
                        .message("said by the service")
                        .build(),
                ),
                response(400),
            )
        };
        let namespace = NamespaceIdent::new("ns".to_string());
        let table = TableIdent::new(namespace.clone(), "t".to_string());
        let cases = [
            (
                ENTITY_NOT_FOUND,
                Asked::Table(&table),
                ErrorKind::TableNotFound,
                format!("No such table: {table:?}"),
            ),
            (
                ENTITY_NOT_FOUND,
                Asked::Namespace(&namespace),
                ErrorKind::NamespaceNotFound,
                format!("No such namespace: {namespace:?}"),
            ),
            (
                ENTITY_NOT_FOUND,
                Asked::NewTable(&table),
                ErrorKind::NamespaceNotFound,
                format!("No such namespace: {namespace:?}"),
            ),
            (
                ALREADY_EXISTS,
                Asked::NewTable(&table),
                ErrorKind::TableAlreadyExists,
                format!("Cannot create table {table:?}. Table already exists."),
            ),
            (
                ALREADY_EXISTS,
                Asked::NewNamespace(&namespace),
                ErrorKind::NamespaceAlreadyExists,
                format!("Cannot create namespace {namespace:?}. Namespace already exists."),
            ),
        ];
        for (code, asked, kind, message) in cases {
            let error = from_glue_answer(answer(code), asked);
            assert_eq!(error.kind(), kind);
            assert_eq!(error.message(), message);
            assert!(!error.to_string().contains("said by the service"));
        }
        let other = from_glue_answer(answer("AccessDeniedException"), Asked::Table(&table));
        assert_eq!(other.kind(), ErrorKind::Unexpected);
        assert!(other.to_string().contains("AccessDeniedException"));
        let unasked = from_glue_answer(answer(ALREADY_EXISTS), Asked::Table(&table));
        assert_eq!(unasked.kind(), ErrorKind::Unexpected);
    }
}
