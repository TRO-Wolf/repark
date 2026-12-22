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

use std::fmt::Display;
use std::str::FromStr;

use iceberg::{Error, ErrorKind, Result};
use opendal::Configurator;
use opendal::services::AzdlsConfig;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::OperatorCache;
use crate::utils::{HttpBackend, from_opendal_error, redacted_location, reject_dot_segments};

#[cfg(test)]
mod endpoint_tests;
mod properties;
#[cfg(test)]
mod wire_path_tests;

use properties::config_for_location;
pub(crate) use properties::{AzureSasTokens, azdls_storage};

/// Local version of `ensure_data_valid` macro since the iceberg crate's macro
/// uses `$crate::error::Error` paths that don't resolve from external crates
/// (the `error` module is private).
macro_rules! ensure_data_valid {
    ($cond:expr, $fmt:literal, $($arg:tt)*) => {
        if !$cond {
            return Err(Error::new(ErrorKind::DataInvalid, format!($fmt, $($arg)*)));
        }
    };
}

/// Parsed + validated AzDLS location, ready for operator build / cache keying.
pub(crate) struct AzdlsResolved<'a> {
    /// Operator-relative path (suffix of the absolute location).
    pub relative_path: &'a str,
    path: AzureStoragePath,
}

impl AzdlsResolved<'_> {
    pub(crate) fn cached_operator(
        &self,
        config: &AzdlsConfig,
        sas_tokens_by_host: &AzureSasTokens,
        operator_cache: &OperatorCache<AzureStoragePath>,
    ) -> Result<opendal::Operator> {
        operator_cache.get_or_insert_with(self.path.clone(), || {
            azdls_config_build(config, sas_tokens_by_host, &self.path)
        })
    }
}

/// Parse and validate an absolute AzDLS path without constructing an Operator.
///
/// The path is expected to include the scheme in a format like:
/// `abfss://<myfs>@<myaccount>.dfs.core.windows.net/mydir/myfile.parquet`.
pub(crate) fn azdls_resolve<'a>(
    absolute_path: &'a str,
    config: &AzdlsConfig,
    configured_scheme: &AzureStorageScheme,
) -> Result<AzdlsResolved<'a>> {
    let path = absolute_path.parse::<AzureStoragePath>()?;
    match_path_with_config(&path, config, configured_scheme)?;

    let relative_path = raw_path_after_authority(absolute_path, &path.scheme)?;
    reject_dot_segments(
        HttpBackend::Azdls,
        absolute_path,
        &path.filesystem,
        relative_path,
    )?;

    Ok(AzdlsResolved {
        relative_path,
        path,
    })
}

/// Builds an OpenDAL operator from the AzdlsConfig and path.
///
/// Test helper; production I/O goes through [`azdls_resolve`] + the operator
/// cache so Operators are built only on miss.
#[cfg(test)]
pub(crate) fn azdls_create_operator<'a>(
    absolute_path: &'a str,
    config: &AzdlsConfig,
    configured_scheme: &AzureStorageScheme,
) -> Result<(opendal::Operator, &'a str)> {
    let resolved = azdls_resolve(absolute_path, config, configured_scheme)?;
    let op = azdls_config_build(config, &AzureSasTokens::default(), &resolved.path)?;
    Ok((op, resolved.relative_path))
}

/// Note that `abf[s]` and `wasb[s]` variants have different implications:
/// - `abfs[s]` is used to refer to files in ADLS Gen2, backed by blob storage;
///   paths are expected to contain the `dfs` storage service.
/// - `wasb[s]` is used to refer to files in Blob Storage directly; paths are
///   expected to contain the `blob` storage service.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AzureStorageScheme {
    Abfs,
    Abfss,
    Wasb,
    Wasbs,
}

impl AzureStorageScheme {
    // Returns the respective encrypted or plain-text HTTP scheme.
    pub fn as_http_scheme(&self) -> &str {
        match self {
            AzureStorageScheme::Abfs | AzureStorageScheme::Wasb => "http",
            AzureStorageScheme::Abfss | AzureStorageScheme::Wasbs => "https",
        }
    }
}

impl Display for AzureStorageScheme {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AzureStorageScheme::Abfs => write!(f, "abfs"),
            AzureStorageScheme::Abfss => write!(f, "abfss"),
            AzureStorageScheme::Wasb => write!(f, "wasb"),
            AzureStorageScheme::Wasbs => write!(f, "wasbs"),
        }
    }
}

impl FromStr for AzureStorageScheme {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "abfs" => Ok(AzureStorageScheme::Abfs),
            "abfss" => Ok(AzureStorageScheme::Abfss),
            "wasb" => Ok(AzureStorageScheme::Wasb),
            "wasbs" => Ok(AzureStorageScheme::Wasbs),
            _ => Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Unexpected Azure Storage scheme: {s}"),
            )),
        }
    }
}

/// Validates whether the given path matches what's configured for the backend.
fn match_path_with_config(
    path: &AzureStoragePath,
    config: &AzdlsConfig,
    configured_scheme: &AzureStorageScheme,
) -> Result<()> {
    ensure_data_valid!(
        &path.scheme == configured_scheme,
        "Storage::Azdls: Scheme mismatch: configured {}, passed {}",
        configured_scheme,
        path.scheme
    );

    if let Some(ref configured_account_name) = config.account_name {
        ensure_data_valid!(
            &path.account_name == configured_account_name,
            "Storage::Azdls: Account name mismatch: configured {}, path {}",
            configured_account_name,
            path.account_name
        );
    }

    if let Some(ref configured_endpoint) = config.endpoint {
        let passed_http_scheme = path.scheme.as_http_scheme();
        ensure_data_valid!(
            configured_endpoint.starts_with(passed_http_scheme),
            "Storage::Azdls: Endpoint {} does not use the expected http scheme {}.",
            redacted_location(configured_endpoint),
            passed_http_scheme
        );

        let ends_with_expected_suffix = configured_endpoint
            .trim_end_matches('/')
            .ends_with(&path.endpoint_suffix);
        ensure_data_valid!(
            ends_with_expected_suffix,
            "Storage::Azdls: Endpoint suffix {} used with configured endpoint {}.",
            path.endpoint_suffix,
            redacted_location(configured_endpoint),
        );
    }

    Ok(())
}

fn azdls_config_build(
    config: &AzdlsConfig,
    sas_tokens_by_host: &AzureSasTokens,
    path: &AzureStoragePath,
) -> Result<opendal::Operator> {
    let mut builder = config_for_location(config, sas_tokens_by_host, path)?.into_builder();

    if config.endpoint.is_none() {
        // If no endpoint is provided, we construct it from the fully-qualified path.
        builder = builder.endpoint(&path.as_endpoint());
    }
    builder = builder.filesystem(&path.filesystem);

    Ok(opendal::Operator::new(builder)
        .map_err(from_opendal_error)?
        .finish())
}

/// Represents a fully qualified path to blob/ file in Azure Storage.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct AzureStoragePath {
    /// The scheme of the URL, e.g., `abfss`, `abfs`, `wasbs`, or `wasb`.
    scheme: AzureStorageScheme,

    /// Under Blob Storage, this is considered the _container_.
    filesystem: String,

    account_name: String,

    /// The endpoint suffix, e.g., `core.windows.net` for the public cloud
    /// endpoint.
    endpoint_suffix: String,

    port: Option<String>,
}

impl AzureStoragePath {
    /// Converts the AzureStoragePath into a full endpoint URL.
    ///
    /// This is possible because the path is fully qualified.
    fn as_endpoint(&self) -> String {
        let port = self
            .endpoint_port()
            .map(|port| format!(":{port}"))
            .unwrap_or_default();
        format!(
            "https://{}.dfs.{}{port}",
            self.account_name, self.endpoint_suffix
        )
    }

    fn endpoint_port(&self) -> Option<&str> {
        self.port.as_deref().filter(|port| !port.is_empty())
    }
}

impl FromStr for AzureStoragePath {
    type Err = Error;

    fn from_str(path: &str) -> Result<Self> {
        let url = Url::parse(path)?;

        let filesystem = url.username();
        ensure_data_valid!(
            !filesystem.is_empty(),
            "AzureStoragePath: No container or filesystem name in path: {}",
            redacted_location(path)
        );

        let (account_name, storage_service, endpoint_suffix) = parse_azure_storage_endpoint(&url)?;
        let scheme = validate_storage_and_scheme(storage_service, url.scheme())?;
        let (raw_authority, _) = split_raw_authority(path, &scheme)?;
        let port = raw_location_port(raw_authority, path)?;

        Ok(AzureStoragePath {
            scheme,
            filesystem: filesystem.to_string(),
            account_name: account_name.to_string(),
            endpoint_suffix: endpoint_suffix.to_string(),
            port,
        })
    }
}

const JAVA_REGEX_LINE_TERMINATORS: [char; 5] = ['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}'];

fn split_raw_authority<'a>(
    location: &'a str,
    scheme: &AzureStorageScheme,
) -> Result<(&'a str, &'a str)> {
    let scheme_prefix = format!("{scheme}://");
    let authority_and_path = location
        .strip_prefix(scheme_prefix.as_str())
        .ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "AzureStoragePath: Path does not start with {scheme_prefix}: {}",
                    redacted_location(location)
                ),
            )
        })?;
    let authority_end = authority_and_path
        .find(['/', '?', '#'])
        .unwrap_or(authority_and_path.len());
    Ok(authority_and_path.split_at(authority_end))
}

fn raw_location_port(raw_authority: &str, location: &str) -> Result<Option<String>> {
    let host_and_port = raw_authority
        .rsplit_once('@')
        .map_or(raw_authority, |(_, host_and_port)| host_and_port);
    let Some((_, port)) = host_and_port.rsplit_once(':') else {
        return Ok(None);
    };
    ensure_data_valid!(
        port.bytes().all(|byte| byte.is_ascii_digit()),
        "AzureStoragePath: Port has a character that is not an ASCII digit: {}",
        redacted_location(location)
    );
    Ok(Some(port.to_string()))
}

fn raw_path_after_authority<'a>(location: &'a str, scheme: &AzureStorageScheme) -> Result<&'a str> {
    let (_, path) = split_raw_authority(location, scheme)?;
    ensure_data_valid!(
        !path.contains(JAVA_REGEX_LINE_TERMINATORS),
        "AzureStoragePath: Line terminator in path: {}",
        redacted_location(location)
    );
    Ok(path)
}

fn parse_azure_storage_endpoint(url: &Url) -> Result<(&str, &str, &str)> {
    let host = url.host_str().ok_or(Error::new(
        ErrorKind::DataInvalid,
        "AzureStoragePath: No host",
    ))?;

    let (account_name, endpoint) = host.split_once('.').ok_or(Error::new(
        ErrorKind::DataInvalid,
        "AzureStoragePath: No account name",
    ))?;
    if account_name.is_empty() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "AzureStoragePath: No account name",
        ));
    }

    let (storage, endpoint_suffix) = endpoint.split_once('.').ok_or(Error::new(
        ErrorKind::DataInvalid,
        "AzureStoragePath: No storage service",
    ))?;

    Ok((account_name, storage, endpoint_suffix))
}

fn validate_storage_and_scheme(
    storage_service: &str,
    scheme_str: &str,
) -> Result<AzureStorageScheme> {
    let scheme = scheme_str.parse::<AzureStorageScheme>()?;
    match scheme {
        AzureStorageScheme::Abfss | AzureStorageScheme::Abfs => {
            ensure_data_valid!(
                storage_service == "dfs",
                "AzureStoragePath: Unexpected storage service for abfs[s]: {}",
                storage_service
            );
            Ok(scheme)
        }
        AzureStorageScheme::Wasbs | AzureStorageScheme::Wasb => {
            ensure_data_valid!(
                storage_service == "blob",
                "AzureStoragePath: Unexpected storage service for wasb[s]: {}",
                storage_service
            );
            Ok(scheme)
        }
    }
}

#[cfg(test)]
mod tests {
    use opendal::services::AzdlsConfig;

    use super::{AzureStoragePath, AzureStorageScheme, azdls_create_operator};

    #[test]
    fn test_azdls_create_operator() {
        let test_cases = vec![
            (
                "basic",
                (
                    "abfss://myfs@myaccount.dfs.core.windows.net/path/to/file.parquet",
                    AzdlsConfig {
                        account_name: Some("myaccount".to_string()),
                        endpoint: Some("https://myaccount.dfs.core.windows.net".to_string()),
                        ..Default::default()
                    },
                    AzureStorageScheme::Abfss,
                ),
                Some(("myfs", "/path/to/file.parquet")),
            ),
            (
                "different account",
                (
                    "abfss://myfs@anotheraccount.dfs.core.windows.net/path/to/file.parquet",
                    AzdlsConfig {
                        account_name: Some("myaccount".to_string()),
                        endpoint: Some("https://myaccount.dfs.core.windows.net".to_string()),
                        ..Default::default()
                    },
                    AzureStorageScheme::Abfss,
                ),
                None,
            ),
            (
                "different scheme",
                (
                    "wasbs://myfs@myaccount.dfs.core.windows.net/path/to/file.parquet",
                    AzdlsConfig {
                        account_name: Some("myaccount".to_string()),
                        endpoint: Some("https://myaccount.dfs.core.windows.net".to_string()),
                        ..Default::default()
                    },
                    AzureStorageScheme::Abfss,
                ),
                None,
            ),
            (
                "incompatible scheme for endpoint",
                (
                    "abfs://myfs@myaccount.dfs.core.windows.net/path/to/file.parquet",
                    AzdlsConfig {
                        account_name: Some("myaccount".to_string()),
                        endpoint: Some("http://myaccount.dfs.core.windows.net".to_string()),
                        ..Default::default()
                    },
                    AzureStorageScheme::Abfss,
                ),
                None,
            ),
            (
                "different endpoint suffix",
                (
                    "abfss://somefs@myaccount.dfs.core.windows.net/path/to/file.parquet",
                    AzdlsConfig {
                        account_name: Some("myaccount".to_string()),
                        endpoint: Some("https://myaccount.dfs.core.chinacloudapi.cn".to_string()),
                        ..Default::default()
                    },
                    AzureStorageScheme::Abfss,
                ),
                None,
            ),
            (
                "endpoint inferred from fully qualified path",
                (
                    "abfs://myfs@myaccount.dfs.core.windows.net/path/to/file.parquet",
                    AzdlsConfig {
                        filesystem: "myfs".to_string(),
                        account_name: Some("myaccount".to_string()),
                        endpoint: None,
                        ..Default::default()
                    },
                    AzureStorageScheme::Abfs,
                ),
                Some(("myfs", "/path/to/file.parquet")),
            ),
        ];

        for (name, input, expected) in test_cases {
            let result = azdls_create_operator(input.0, &input.1, &input.2);
            match expected {
                Some((expected_filesystem, expected_path)) => {
                    assert!(result.is_ok(), "Test case {name} failed: {result:?}");

                    let (op, relative_path) = result.unwrap();
                    assert_eq!(op.info().name(), expected_filesystem);
                    assert_eq!(relative_path, expected_path);
                }
                None => {
                    assert!(result.is_err(), "Test case {name} expected error.");
                }
            }
        }
    }

    #[test]
    fn test_azdls_filesystem_root_resolves_to_empty_path() {
        let config = AzdlsConfig {
            account_name: Some("myaccount".to_string()),
            endpoint: Some("https://myaccount.dfs.core.windows.net".to_string()),
            ..Default::default()
        };
        let (op, rel) = azdls_create_operator(
            "abfss://myfs@myaccount.dfs.core.windows.net",
            &config,
            &AzureStorageScheme::Abfss,
        )
        .expect("filesystem root must resolve");
        assert_eq!(op.info().name(), "myfs");
        assert_eq!(rel, "");
    }

    fn resolve_relative_path(
        location: &str,
        scheme: AzureStorageScheme,
    ) -> iceberg::Result<String> {
        let config = AzdlsConfig {
            account_name: Some("myaccount".to_string()),
            ..Default::default()
        };
        let (op, relative_path) = azdls_create_operator(location, &config, &scheme)?;
        assert_eq!(op.info().name(), "myfs", "filesystem of {location:?}");
        Ok(relative_path.to_string())
    }

    fn assert_abfss_relative_path(path_after_authority: &str) {
        let location = format!("abfss://myfs@myaccount.dfs.core.windows.net{path_after_authority}");
        let relative_path = resolve_relative_path(&location, AzureStorageScheme::Abfss)
            .unwrap_or_else(|e| panic!("resolve {location:?}: {e}"));
        assert_eq!(relative_path, path_after_authority, "location {location:?}");
    }

    #[test]
    fn test_azdls_relative_path_plain_ascii_is_raw_suffix() {
        assert_abfss_relative_path("/dir/file.parquet");
    }

    #[test]
    fn test_azdls_relative_path_keeps_caret_unencoded() {
        assert_abfss_relative_path("/dir^x/file.parquet");
    }

    #[test]
    fn test_azdls_relative_path_keeps_space_unencoded() {
        assert_abfss_relative_path("/dir x/file.parquet");
    }

    #[test]
    fn test_azdls_relative_path_keeps_non_ascii_unencoded() {
        assert_abfss_relative_path("/données/file.parquet");
    }

    #[test]
    fn test_azdls_relative_path_keeps_hash_as_path_text() {
        assert_abfss_relative_path("/dir/a#b.parquet");
    }

    #[test]
    fn test_azdls_relative_path_keeps_question_mark_as_path_text() {
        assert_abfss_relative_path("/dir/a?b.parquet");
    }

    #[test]
    fn test_azdls_relative_path_keeps_question_mark_and_hash_as_path_text() {
        assert_abfss_relative_path("/dir/a?b#c.parquet");
    }

    #[test]
    fn test_azdls_relative_path_long_non_ascii_resolves_without_panic() {
        assert_abfss_relative_path("/数据数据数据数据/f.parquet");
    }

    #[test]
    fn test_azdls_relative_path_keeps_percent_encoding_verbatim() {
        assert_abfss_relative_path("/dir/a%20b.parquet");
        assert_abfss_relative_path("/dir/city=S%C3%A3o+Paulo/f.parquet");
    }

    #[test]
    fn test_azdls_relative_path_keeps_tab_as_path_text() {
        assert_abfss_relative_path("/a\tb.parquet");
    }

    #[test]
    fn test_azdls_relative_path_query_or_fragment_right_after_authority_is_path_text() {
        assert_abfss_relative_path("?x");
        assert_abfss_relative_path("#x");
    }

    #[test]
    fn test_azdls_relative_path_filesystem_root_with_trailing_slash() {
        assert_abfss_relative_path("/");
        assert_abfss_relative_path("");
    }

    #[test]
    fn test_azdls_relative_path_other_schemes_keep_raw_suffix() {
        let cases = [
            (
                "abfs://myfs@myaccount.dfs.core.windows.net/dir x/a?b.parquet",
                AzureStorageScheme::Abfs,
                "/dir x/a?b.parquet",
            ),
            (
                "wasbs://myfs@myaccount.blob.core.windows.net/dir x/a?b.parquet",
                AzureStorageScheme::Wasbs,
                "/dir x/a?b.parquet",
            ),
            (
                "wasb://myfs@myaccount.blob.core.windows.net/dir x/a?b.parquet",
                AzureStorageScheme::Wasb,
                "/dir x/a?b.parquet",
            ),
            (
                "wasbs://myfs@myaccount.blob.core.windows.net/données/a#b.parquet",
                AzureStorageScheme::Wasbs,
                "/données/a#b.parquet",
            ),
        ];
        for (location, scheme, expected) in cases {
            let relative_path = resolve_relative_path(location, scheme)
                .unwrap_or_else(|e| panic!("resolve {location:?}: {e}"));
            assert_eq!(relative_path, expected, "location {location:?}");
        }
    }

    #[test]
    fn test_azdls_relative_path_rejects_java_line_terminators() {
        for terminator in ["\n", "\r", "\u{85}", "\u{2028}", "\u{2029}"] {
            let location =
                format!("abfss://myfs@myaccount.dfs.core.windows.net/a{terminator}b.parquet");
            let err = resolve_relative_path(&location, AzureStorageScheme::Abfss)
                .expect_err("a line terminator in the path must be rejected");
            assert_eq!(err.kind(), iceberg::ErrorKind::DataInvalid, "{location:?}");
            assert!(
                err.message().contains("Line terminator in path"),
                "{location:?}: {err}"
            );
        }
    }

    fn assert_rejected_before_authority(location: &str, scheme: AzureStorageScheme) {
        let err = resolve_relative_path(location, scheme).expect_err(&format!(
            "{location:?} must be rejected: it does not start with the exact scheme and '://'"
        ));
        assert_eq!(err.kind(), iceberg::ErrorKind::DataInvalid, "{location:?}");
        assert!(
            err.message().contains("does not start with"),
            "{location:?}: {err}"
        );
        assert!(!err.message().contains('\n'), "{location:?}: {err}");
    }

    #[test]
    fn test_azdls_relative_path_rejects_control_character_in_scheme_separator() {
        for location in [
            "abfss:\t//myfs@myaccount.dfs.core.windows.net/wh/a://b/data/f.parquet",
            "abfss:/\t/myfs@myaccount.dfs.core.windows.net/wh/a://b",
            "abfss:\n//myfs@myaccount.dfs.core.windows.net/wh/a://b/c",
            "abfss:/\t/myfs@myaccount.dfs.core.windows.net/dir/file.parquet",
            "abfss\t://myfs@myaccount.dfs.core.windows.net/dir/file.parquet",
            "ab\tfss://myfs@myaccount.dfs.core.windows.net/dir/file.parquet",
        ] {
            assert_rejected_before_authority(location, AzureStorageScheme::Abfss);
        }
    }

    #[test]
    fn test_azdls_relative_path_rejects_scheme_not_exact_lowercase_at_start() {
        let cases = [
            (
                "ABFSS://myfs@myaccount.dfs.core.windows.net/dir/file.parquet",
                AzureStorageScheme::Abfss,
            ),
            (
                "Abfss://myfs@myaccount.dfs.core.windows.net/dir/file.parquet",
                AzureStorageScheme::Abfss,
            ),
            (
                " abfss://myfs@myaccount.dfs.core.windows.net/dir/file.parquet",
                AzureStorageScheme::Abfss,
            ),
            (
                "ABFS://myfs@myaccount.dfs.core.windows.net/dir/file.parquet",
                AzureStorageScheme::Abfs,
            ),
            (
                "WASBS://myfs@myaccount.blob.core.windows.net/dir/file.parquet",
                AzureStorageScheme::Wasbs,
            ),
            (
                "WASB://myfs@myaccount.blob.core.windows.net/dir/file.parquet",
                AzureStorageScheme::Wasb,
            ),
        ];
        for (location, scheme) in cases {
            assert_rejected_before_authority(location, scheme);
        }
    }

    #[test]
    fn test_azdls_relative_path_keeps_scheme_separator_inside_path() {
        assert_abfss_relative_path("/wh/x://y/f");
    }

    #[test]
    fn test_azure_storage_path_parse() {
        let test_cases = vec![
            (
                "succeeds",
                "abfss://somefs@myaccount.dfs.core.windows.net/path/to/file.parquet",
                Some(AzureStoragePath {
                    scheme: AzureStorageScheme::Abfss,
                    filesystem: "somefs".to_string(),
                    account_name: "myaccount".to_string(),
                    endpoint_suffix: "core.windows.net".to_string(),
                    port: None,
                }),
            ),
            (
                "unexpected scheme",
                "adls://somefs@myaccount.dfs.core.windows.net/path/to/file.parquet",
                None,
            ),
            (
                "no filesystem",
                "abfss://myaccount.dfs.core.windows.net/path/to/file.parquet",
                None,
            ),
            (
                "no account name",
                "abfs://myfs@dfs.core.windows.net/path/to/file.parquet",
                None,
            ),
        ];

        for (name, input, expected) in test_cases {
            let result = input.parse::<AzureStoragePath>();
            match expected {
                Some(expected_path) => {
                    assert!(result.is_ok(), "Test case {name} failed: {result:?}");
                    assert_eq!(result.unwrap(), expected_path, "Test case: {name}");
                }
                None => {
                    assert!(result.is_err(), "Test case {name} expected error.");
                }
            }
        }
    }

    #[test]
    fn test_azure_storage_path_endpoint() {
        for scheme in [
            AzureStorageScheme::Abfss,
            AzureStorageScheme::Abfs,
            AzureStorageScheme::Wasbs,
            AzureStorageScheme::Wasb,
        ] {
            let path = AzureStoragePath {
                scheme: scheme.clone(),
                filesystem: "myfs".to_string(),
                account_name: "myaccount".to_string(),
                endpoint_suffix: "core.chinacloudapi.cn".to_string(),
                port: None,
            };

            assert_eq!(
                path.as_endpoint(),
                "https://myaccount.dfs.core.chinacloudapi.cn",
                "{scheme}"
            );
        }
    }
}
