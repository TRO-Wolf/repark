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

use std::collections::HashSet;
use std::str::Chars;
use std::sync::{Mutex, MutexGuard, PoisonError};

use repark_iceberg_error::{Error, ErrorKind, Result};

use crate::catalog::{NamespaceIdent, TableIdent};

const SERVICE_META: &str = "ErrorMetadata { code: ";
const MESSAGE_FIELD: &str = ", message: ";
const RAW_RESPONSE: &str = ", raw: Response {";
const STATUS_FIELD: &str = "StatusCode(";
const ACCESS_DENIED: &str = "AccessDeniedException";
const NOT_FOUND: [&str; 2] = ["NotFoundException", "EntityNotFoundException"];

#[derive(Debug, Default)]
pub struct UnlistedNamespaces(Mutex<HashSet<NamespaceIdent>>);

impl UnlistedNamespaces {
    fn names(&self) -> MutexGuard<'_, HashSet<NamespaceIdent>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn listed<T>(&self, namespace: &NamespaceIdent, answer: Result<T>) -> Result<T> {
        if answer.is_err() {
            self.names().insert(namespace.clone());
        } else {
            self.names().remove(namespace);
        }
        answer
    }

    pub fn loaded<T>(&self, table: &TableIdent, answer: Result<T>) -> Result<T> {
        answer.map_err(|error| {
            if self.names().contains(table.namespace()) {
                return load_failure(error, table);
            }
            error
        })
    }
}

pub fn listing_failure(error: Error, namespace: &NamespaceIdent) -> Error {
    if !is_service_failure(&error) {
        return error;
    }
    let reason = reason(&error);
    renamed(
        &error,
        format!("Cannot list the tables of namespace `{namespace}`: {reason}"),
    )
}

pub fn load_failure(error: Error, table: &TableIdent) -> Error {
    if !is_service_failure(&error) {
        return error;
    }
    let text = error.to_string();
    if !text.contains(RAW_RESPONSE) && text.contains(&table.to_string()) {
        return error;
    }
    let reason = reason(&error);
    renamed(&error, format!("Cannot load table `{table}`: {reason}"))
}

pub fn dumped_load_failure(error: Error, table: &TableIdent) -> Error {
    if error.to_string().contains(RAW_RESPONSE) {
        return load_failure(error, table);
    }
    error
}

pub fn placed_load_failure(error: Error, table: &TableIdent, place: &str) -> Error {
    if !is_service_failure(&error) {
        return error;
    }
    let reason = reason(&error);
    renamed(
        &error,
        format!("Cannot load table `{table}` from the {place}: {reason}"),
    )
}

pub fn placed_failure(error: Error, place: &str) -> Error {
    if !is_service_failure(&error) {
        return error;
    }
    let reason = reason(&error);
    renamed(&error, format!("The {place} refused the request: {reason}"))
}

pub fn refused_request(error: Error, asked: &str, described: &str) -> Error {
    let text = error.to_string();
    if !is_service_failure(&error) || !(text.contains(RAW_RESPONSE) || text.contains(SERVICE_META))
    {
        return error;
    }
    let reason = reason(&error);
    renamed(
        &error,
        format!("Cannot {asked} in the {described}: {reason}"),
    )
}

pub fn start_failure(error: Error, described: &str) -> Error {
    if !is_service_failure(&error) {
        return error;
    }
    let reason = reason(&error);
    renamed(
        &error,
        format!("The {described} could not list its namespaces: {reason}"),
    )
}

pub fn refused_for_permission(error: &Error) -> Option<String> {
    if !is_service_failure(error) {
        return None;
    }
    match service_answer(&error.to_string())? {
        (Some(code), Some(message)) if code == ACCESS_DENIED => Some(format!("{code}: {message}")),
        (Some(code), None) if code == ACCESS_DENIED => Some(code),
        _ => None,
    }
}

pub fn says_absent(error: &Error) -> bool {
    if is_absent(error) {
        return true;
    }
    is_service_failure(error)
        && matches!(
            service_answer(&error.to_string()),
            Some((Some(code), _)) if NOT_FOUND.contains(&code.as_str())
        )
}

pub fn is_absent(error: &Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::NamespaceNotFound | ErrorKind::TableNotFound
    )
}

fn is_service_failure(error: &Error) -> bool {
    matches!(error.kind(), ErrorKind::Unexpected | ErrorKind::DataInvalid)
}

fn renamed(error: &Error, message: String) -> Error {
    tracing::debug!(
        target: "repark_iceberg::catalog::service_error",
        %error,
        "the catalog's own error text"
    );
    Error::new(error.kind(), message).with_retryable(error.retryable())
}

fn reason(error: &Error) -> String {
    let text = error.to_string();
    match service_answer(&text) {
        Some((Some(code), Some(message))) => return format!("{code}: {message}"),
        Some((Some(only), None) | (None, Some(only))) => return only,
        Some((None, None)) | None => {}
    }
    if let Some((_, response)) = text.split_once(RAW_RESPONSE)
        && let Some(status) = status_of(response)
    {
        return format!("the service answered with HTTP status {status} and no error code");
    }
    let text = text
        .strip_prefix(error.kind().into_static())
        .unwrap_or(&text);
    text.trim_start_matches([',', '=', '>', ' ']).to_string()
}

fn status_of(response: &str) -> Option<u16> {
    let (_, rest) = response.split_once(STATUS_FIELD)?;
    let (status, _) = rest.split_once(')')?;
    status.parse().ok()
}

fn service_answer(text: &str) -> Option<(Option<String>, Option<String>)> {
    let (_, rest) = text.split_once(SERVICE_META)?;
    let (code, rest) = debug_option(rest)?;
    let (message, _) = debug_option(rest.strip_prefix(MESSAGE_FIELD)?)?;
    Some((code, message.filter(|message| !message.is_empty())))
}

fn debug_option(text: &str) -> Option<(Option<String>, &str)> {
    if let Some(rest) = text.strip_prefix("None") {
        return Some((None, rest));
    }
    let mut chars = text.strip_prefix("Some(\"")?.chars();
    let mut value = String::new();
    loop {
        match chars.next()? {
            '"' => return Some((Some(value), chars.as_str().strip_prefix(')')?)),
            '\\' => value.push(unescaped(&mut chars)?),
            character => value.push(character),
        }
    }
}

fn unescaped(chars: &mut Chars<'_>) -> Option<char> {
    match chars.next()? {
        'n' => Some('\n'),
        'r' => Some('\r'),
        't' => Some('\t'),
        '0' => Some('\0'),
        'u' => {
            let (digits, rest) = chars.as_str().strip_prefix('{')?.split_once('}')?;
            *chars = rest.chars();
            char::from_u32(u32::from_str_radix(digits, 16).ok()?)
        }
        character => Some(character),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unexpected(message: &str) -> Error {
        Error::new(ErrorKind::Unexpected, message)
    }

    fn listing_text(message: &str) -> String {
        listing_failure(
            unexpected(message),
            &NamespaceIdent::new("other".to_string()),
        )
        .to_string()
    }

    #[test]
    fn a_quoted_message_is_read_back_as_it_was_sent() {
        let sent = "a \"quoted\" name, a \\ and\na new line, a \u{7} bell, é and ErrorMetadata";
        let dump = format!(
            "ServiceError {{ source: ErrorMetadata {{ code: Some(\"Code\"), message: \
             Some({sent:?}), extras: None }}, raw: Response {{ status: StatusCode(403) }} }}"
        );
        assert_eq!(
            listing_text(&dump),
            format!("Unexpected => Cannot list the tables of namespace `other`: Code: {sent}")
        );
    }

    #[test]
    fn an_answer_without_code_or_message_shows_what_there_is() {
        for (meta, expected) in [
            ("code: Some(\"Code\"), message: None", "Code"),
            ("code: Some(\"Code\"), message: Some(\"\")", "Code"),
            ("code: None, message: Some(\"said\")", "said"),
            (
                "code: None, message: None",
                "the service answered with HTTP status 503 and no error code",
            ),
        ] {
            let dump = format!(
                "ServiceError {{ source: ErrorMetadata {{ {meta}, extras: None }}, raw: \
                 Response {{ status: StatusCode(503), body: \"secret\" }} }}"
            );
            assert_eq!(
                listing_text(&dump),
                format!("Unexpected => Cannot list the tables of namespace `other`: {expected}")
            );
        }
    }

    #[test]
    fn an_error_without_a_response_keeps_its_own_text() {
        assert_eq!(
            listing_text("timed out"),
            "Unexpected => Cannot list the tables of namespace `other`: timed out"
        );
        let cut = "ErrorMetadata { code: Some(\"never closed";
        assert!(listing_text(cut).ends_with(cut));
        let with_context = unexpected("boom").with_context("path", "s3://b/k");
        let table = TableIdent::from_strs(["other", "t"]).expect("table");
        assert_eq!(
            load_failure(with_context, &table).to_string(),
            "Unexpected => Cannot load table `other.t`: context: { path: s3://b/k } => boom"
        );
    }

    #[test]
    fn kind_and_retryable_flag_stay_and_other_kinds_are_passed_on() {
        let namespace = NamespaceIdent::new("other".to_string());
        let throttled = listing_failure(unexpected("slow").with_retryable(true), &namespace);
        assert_eq!(throttled.kind(), ErrorKind::Unexpected);
        assert!(throttled.retryable());
        for kind in [ErrorKind::NamespaceNotFound, ErrorKind::FeatureUnsupported] {
            let passed = listing_failure(Error::new(kind, "as it is"), &namespace);
            assert_eq!(passed.to_string(), format!("{kind} => as it is"));
        }
    }

    #[test]
    fn a_failed_start_names_the_catalog_the_place_and_the_reason() {
        let dump = "ServiceError { source: ErrorMetadata { code: Some(\"NotFoundException\"), \
                    message: Some(\"gone\"), extras: None }, raw: Response { status: \
                    StatusCode(404), body: \"gone\" } }";
        let failed = start_failure(
            unexpected(dump).with_retryable(true),
            "catalog `c` at table bucket `b`",
        );
        assert_eq!(
            failed.to_string(),
            "Unexpected => The catalog `c` at table bucket `b` could not list its namespaces: \
             NotFoundException: gone"
        );
        assert!(failed.retryable());
        let absent = Error::new(ErrorKind::NamespaceNotFound, "as it is");
        assert_eq!(
            start_failure(absent, "catalog `c`").to_string(),
            "NamespaceNotFound => as it is"
        );
    }

    #[test]
    fn only_a_dumped_load_failure_is_named_without_a_listing() {
        let table = TableIdent::from_strs(["other", "t"]).expect("table");
        let dump = "ServiceError { source: ErrorMetadata { code: Some(\"AccessDeniedException\"), \
                    message: Some(\"no\"), extras: None }, raw: Response { status: \
                    StatusCode(403), body: \"no\" } }";
        assert_eq!(
            dumped_load_failure(unexpected(dump), &table).to_string(),
            "Unexpected => Cannot load table `other.t`: AccessDeniedException: no"
        );
        let local = "Failed to read file /w/ns/t/metadata/v3.metadata.json: Permission denied";
        let kept = Error::new(ErrorKind::DataInvalid, local);
        assert_eq!(
            dumped_load_failure(kept, &table).to_string(),
            format!("DataInvalid => {local}")
        );
    }

    #[test]
    fn a_refused_request_keeps_the_service_answer_in_one_line() {
        let dump = "Operation failed for hitting aws sdk error: ServiceError(ServiceError { source: \
                    BadRequestException(BadRequestException { message: Some(\"The specified table \
                    name is not valid.\"), meta: ErrorMetadata { code: Some(\"BadRequestException\"), \
                    message: Some(\"The specified table name is not valid.\"), extras: None } }), \
                    raw: Response { status: StatusCode(400), body: \"{}\" } })";
        let refused = refused_request(
            unexpected(dump).with_retryable(true),
            "create table `ns.t-x`",
            "catalog `sc` at table bucket `b`",
        );
        assert_eq!(
            refused.to_string(),
            "Unexpected => Cannot create table `ns.t-x` in the catalog `sc` at table bucket `b`: \
             BadRequestException: The specified table name is not valid."
        );
        assert_eq!(refused.to_string().lines().count(), 1);
        assert!(refused.retryable());
        let unframed = "Operation failed for hitting aws sdk error, source: aws sdk error: \
                        BadRequestException(BadRequestException { message: Some(\"bad\"), meta: \
                        ErrorMetadata { code: Some(\"BadRequestException\"), message: Some(\"bad\"), \
                        extras: None } })";
        assert_eq!(
            refused_request(
                unexpected(unframed),
                "commit to table `ns.t`",
                "catalog `sc`"
            )
            .to_string(),
            "Unexpected => Cannot commit to table `ns.t` in the catalog `sc`: BadRequestException: bad"
        );
        for kept in [
            unexpected("timed out"),
            Error::new(ErrorKind::TableAlreadyExists, dump),
            Error::new(ErrorKind::CatalogCommitConflicts, dump),
        ] {
            let text = kept.to_string();
            assert_eq!(
                refused_request(kept, "create table `t`", "catalog `sc`").to_string(),
                text
            );
        }
    }

    #[test]
    fn a_load_failure_that_names_its_table_is_not_wrapped_again() {
        let table = TableIdent::from_strs(["other", "t"]).expect("table");
        let once = load_failure(unexpected("denied"), &table).to_string();
        assert_eq!(once, "Unexpected => Cannot load table `other.t`: denied");
        let named = load_failure(unexpected("denied"), &table);
        assert_eq!(load_failure(named, &table).to_string(), once);
    }
}
