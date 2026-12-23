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

use std::collections::HashMap;

use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_s3tables::config::Credentials;
use aws_sdk_s3tables::error::{ProvideErrorMetadata, SdkError};
use iceberg::spec::{TableMetadata, TableProperties};
use iceberg::{Error, ErrorKind, NamespaceIdent, Result, TableIdent};

/// Property aws profile name
pub const AWS_PROFILE_NAME: &str = "profile_name";
/// Property aws region
pub const AWS_REGION_NAME: &str = "region_name";
/// Property aws access key
pub const AWS_ACCESS_KEY_ID: &str = "aws_access_key_id";
/// Property aws secret access key
pub const AWS_SECRET_ACCESS_KEY: &str = "aws_secret_access_key";
/// Property aws session token
pub const AWS_SESSION_TOKEN: &str = "aws_session_token";

/// Creates an aws sdk configuration based on
/// provided properties and an optional endpoint URL.
pub(crate) async fn create_sdk_config(
    properties: &HashMap<String, String>,
    endpoint_url: Option<String>,
) -> SdkConfig {
    let mut config = aws_config::defaults(BehaviorVersion::latest());

    if properties.is_empty() {
        return config.load().await;
    }

    if let Some(endpoint_url) = endpoint_url {
        config = config.endpoint_url(endpoint_url);
    }

    if let (Some(access_key), Some(secret_key)) = (
        properties.get(AWS_ACCESS_KEY_ID),
        properties.get(AWS_SECRET_ACCESS_KEY),
    ) {
        let session_token = properties.get(AWS_SESSION_TOKEN).cloned();
        let credentials_provider =
            Credentials::new(access_key, secret_key, session_token, None, "properties");

        config = config.credentials_provider(credentials_provider)
    };

    if let Some(profile_name) = properties.get(AWS_PROFILE_NAME) {
        config = config.profile_name(profile_name);
    }

    if let Some(region_name) = properties.get(AWS_REGION_NAME) {
        let region = Region::new(region_name.clone());
        config = config.region(region);
    }

    config.load().await
}

pub(crate) fn from_aws_sdk_error<T>(error: aws_sdk_s3tables::error::SdkError<T>) -> Error
where T: std::fmt::Debug {
    Error::new(
        ErrorKind::Unexpected,
        format!("Operation failed for hitting aws sdk error: {error:?}"),
    )
}

const NOT_FOUND: &str = "NotFoundException";
const CONFLICT: &str = "ConflictException";

#[derive(Clone, Copy)]
pub(crate) enum Asked<'a> {
    Namespace(&'a NamespaceIdent),
    NewNamespace(&'a NamespaceIdent),
    EmptyNamespace(&'a NamespaceIdent),
    Table(&'a TableIdent),
    NewTable(&'a TableIdent),
    Renamed(&'a TableIdent, &'a TableIdent),
}

pub(crate) fn from_s3tables_answer<T>(error: SdkError<T>, asked: Asked<'_>) -> Error
where T: ProvideErrorMetadata + std::fmt::Debug {
    let code = error
        .as_service_error()
        .and_then(ProvideErrorMetadata::code);
    match (asked, code) {
        (Asked::Namespace(namespace) | Asked::EmptyNamespace(namespace), Some(NOT_FOUND)) => {
            no_such_namespace(namespace)
        }
        (Asked::NewTable(table), Some(NOT_FOUND)) => no_such_namespace(table.namespace()),
        (Asked::Table(table) | Asked::Renamed(table, _), Some(NOT_FOUND)) => no_such_table(table),
        (Asked::NewNamespace(namespace), Some(CONFLICT)) => Error::new(
            ErrorKind::NamespaceAlreadyExists,
            format!("Cannot create namespace {namespace:?}. Namespace already exists."),
        ),
        (Asked::EmptyNamespace(namespace), Some(CONFLICT)) => Error::new(
            ErrorKind::NamespaceNotEmpty,
            format!("Namespace {} is not empty.", namespace.join(".")),
        ),
        (Asked::NewTable(table) | Asked::Renamed(_, table), Some(CONFLICT)) => Error::new(
            ErrorKind::TableAlreadyExists,
            format!("Cannot create table {table:?}. Table already exists."),
        ),
        _ => from_aws_sdk_error(error),
    }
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

pub(crate) fn refuse_namespace_properties(
    namespace: &NamespaceIdent,
    properties: &HashMap<String, String>,
) -> Result<()> {
    let Some(property) = properties.keys().min() else {
        return Ok(());
    };
    Err(Error::new(
        ErrorKind::FeatureUnsupported,
        format!(
            "Cannot create namespace {}: the s3tables catalog keeps no namespace properties, so \
             property `{property}` is not supported",
            namespace.join(".")
        ),
    ))
}

fn under_warehouse(path: &str, warehouse: &str) -> bool {
    let warehouse = warehouse.trim_end_matches('/');
    let path = path.trim_end_matches('/');
    path == warehouse || path.starts_with(&format!("{warehouse}/"))
}

pub(crate) fn ensure_write_paths_under_warehouse(
    metadata: &TableMetadata,
    metadata_location: &str,
) -> Result<()> {
    let warehouse = metadata.location();
    if !under_warehouse(metadata_location, warehouse) {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "S3 Tables owns the table warehouse: metadata location {metadata_location} is outside {warehouse}"
            ),
        ));
    }
    for key in [
        TableProperties::PROPERTY_WRITE_METADATA_LOCATION,
        TableProperties::PROPERTY_WRITE_DATA_LOCATION,
    ] {
        if let Some(value) = metadata.properties().get(key)
            && !under_warehouse(value, warehouse)
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("S3 Tables owns the table warehouse: {key}={value} is outside {warehouse}"),
            ));
        }
    }
    Ok(())
}

pub(crate) fn ensure_no_write_path_override(properties: &HashMap<String, String>) -> Result<()> {
    for key in [
        TableProperties::PROPERTY_WRITE_METADATA_LOCATION,
        TableProperties::PROPERTY_WRITE_DATA_LOCATION,
    ] {
        if let Some(value) = properties.get(key) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "S3 Tables generates the table warehouse: {key}={value} cannot be under it and cannot be honored"
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use aws_sdk_s3tables::config::http::HttpResponse;
    use aws_sdk_s3tables::error::ErrorMetadata;
    use aws_sdk_s3tables::operation::get_table::GetTableError;

    use super::*;

    fn answer(code: &str) -> SdkError<GetTableError> {
        SdkError::service_error(
            GetTableError::generic(
                ErrorMetadata::builder()
                    .code(code)
                    .message("said by the service")
                    .build(),
            ),
            HttpResponse::new(400.try_into().expect("a valid HTTP status"), "".into()),
        )
    }

    #[test]
    fn test_service_answers_map_to_the_local_catalog_errors_without_the_sdk_text() {
        let namespace = NamespaceIdent::new("ns".to_string());
        let table = TableIdent::new(namespace.clone(), "t".to_string());
        let other = TableIdent::new(namespace.clone(), "u".to_string());
        let cases = [
            (NOT_FOUND, Asked::Table(&table), ErrorKind::TableNotFound),
            (NOT_FOUND, Asked::Renamed(&table, &other), ErrorKind::TableNotFound),
            (NOT_FOUND, Asked::Namespace(&namespace), ErrorKind::NamespaceNotFound),
            (NOT_FOUND, Asked::EmptyNamespace(&namespace), ErrorKind::NamespaceNotFound),
            (NOT_FOUND, Asked::NewTable(&table), ErrorKind::NamespaceNotFound),
            (CONFLICT, Asked::NewTable(&table), ErrorKind::TableAlreadyExists),
            (CONFLICT, Asked::Renamed(&table, &other), ErrorKind::TableAlreadyExists),
            (CONFLICT, Asked::NewNamespace(&namespace), ErrorKind::NamespaceAlreadyExists),
            (CONFLICT, Asked::EmptyNamespace(&namespace), ErrorKind::NamespaceNotEmpty),
        ];
        for (code, asked, kind) in cases {
            let error = from_s3tables_answer(answer(code), asked);
            assert_eq!(error.kind(), kind, "{code}");
            assert!(!error.to_string().contains("said by the service"));
        }
        assert_eq!(
            from_s3tables_answer(answer(NOT_FOUND), Asked::Table(&table)).message(),
            format!("No such table: {table:?}")
        );
        assert_eq!(
            from_s3tables_answer(answer(CONFLICT), Asked::Renamed(&table, &other)).message(),
            format!("Cannot create table {other:?}. Table already exists.")
        );
        assert_eq!(
            from_s3tables_answer(answer(CONFLICT), Asked::EmptyNamespace(&namespace)).message(),
            "Namespace ns is not empty."
        );
        let refused = from_s3tables_answer(answer("BadRequestException"), Asked::Table(&table));
        assert_eq!(refused.kind(), ErrorKind::Unexpected);
        assert!(refused.to_string().contains("BadRequestException"));
    }

    #[test]
    fn test_a_namespace_property_is_refused_by_name() {
        let namespace = NamespaceIdent::new("ns".to_string());
        assert!(refuse_namespace_properties(&namespace, &HashMap::new()).is_ok());
        let properties = HashMap::from([
            ("location".to_string(), "s3://b/ns".to_string()),
            ("comment".to_string(), "why".to_string()),
        ]);
        let error = refuse_namespace_properties(&namespace, &properties).expect_err("refused");
        assert_eq!(error.kind(), ErrorKind::FeatureUnsupported);
        assert_eq!(
            error.message(),
            "Cannot create namespace ns: the s3tables catalog keeps no namespace properties, so \
             property `comment` is not supported"
        );
    }
}
