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

use std::collections::{BTreeMap, HashMap};
use std::fmt::{Debug, Formatter};

use iceberg::io::{
    ADLS_ACCOUNT_KEY, ADLS_ACCOUNT_NAME, ADLS_AUTHORITY_HOST, ADLS_CLIENT_ID, ADLS_CLIENT_SECRET,
    ADLS_CONNECTION_STRING, ADLS_SAS_TOKEN, ADLS_TENANT_ID, REDACTED_PROP_VALUE, StorageConfig,
};
use iceberg::{Error, ErrorKind, Result};
use opendal::services::AzdlsConfig;
use serde::{Deserialize, Serialize};

use super::{AzureStoragePath, AzureStorageScheme};
use crate::{OpenDalStorage, operator_cache_from_config};

const ADLS_SAS_TOKEN_HOST_PREFIX: &str = "adls.sas-token.";

const PUBLIC_CLOUD_ENDPOINT_SUFFIX: &str = "core.windows.net";

const ACCOUNT_INFERENCE_ENDPOINT_SUFFIXES: [&str; 3] = [
    PUBLIC_CLOUD_ENDPOINT_SUFFIX,
    "core.usgovcloudapi.net",
    "core.chinacloudapi.cn",
];

/// Parses adls.* prefixed configuration properties.
pub(crate) fn azdls_config_parse(mut properties: HashMap<String, String>) -> Result<AzdlsConfig> {
    let mut config = AzdlsConfig::default();

    if let Some(_conn_str) = properties.remove(ADLS_CONNECTION_STRING) {
        return Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Azdls: connection string currently not supported",
        ));
    }

    if let Some(account_name) = properties.remove(ADLS_ACCOUNT_NAME) {
        config.account_name = Some(account_name);
    }

    if let Some(account_key) = properties.remove(ADLS_ACCOUNT_KEY) {
        config.account_key = Some(account_key);
    }

    if let Some(sas_token) = properties.remove(ADLS_SAS_TOKEN) {
        config.sas_token = Some(sas_token);
    }

    if let Some(tenant_id) = properties.remove(ADLS_TENANT_ID) {
        config.tenant_id = Some(tenant_id);
    }

    if let Some(client_id) = properties.remove(ADLS_CLIENT_ID) {
        config.client_id = Some(client_id);
    }

    if let Some(client_secret) = properties.remove(ADLS_CLIENT_SECRET) {
        config.client_secret = Some(client_secret);
    }

    if let Some(authority_host) = properties.remove(ADLS_AUTHORITY_HOST) {
        config.authority_host = Some(authority_host);
    }

    Ok(config)
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct AzureSasTokens(BTreeMap<String, String>);

impl AzureSasTokens {
    fn from_props(props: &HashMap<String, String>) -> Self {
        Self(
            props
                .iter()
                .filter_map(|(key, token)| {
                    let host = key.strip_prefix(ADLS_SAS_TOKEN_HOST_PREFIX)?;
                    Some((host.to_string(), token.clone()))
                })
                .collect(),
        )
    }

    fn token_for(&self, host: &str) -> Option<&str> {
        self.0
            .get(host)
            .map(String::as_str)
            .filter(|token| !token.is_empty())
    }
}

impl Debug for AzureSasTokens {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_map()
            .entries(self.0.keys().map(|host| (host, REDACTED_PROP_VALUE)))
            .finish()
    }
}

pub(crate) fn azdls_storage(
    configured_scheme: &AzureStorageScheme,
    storage_config: &StorageConfig,
) -> Result<OpenDalStorage> {
    Ok(OpenDalStorage::Azdls {
        configured_scheme: configured_scheme.clone(),
        config: azdls_config_parse(storage_config.props().clone())?.into(),
        sas_tokens_by_host: AzureSasTokens::from_props(storage_config.props()),
        operator_cache: operator_cache_from_config(storage_config),
    })
}

impl AzureStoragePath {
    fn host(&self) -> String {
        let storage_service = match self.scheme {
            AzureStorageScheme::Abfs | AzureStorageScheme::Abfss => "dfs",
            AzureStorageScheme::Wasb | AzureStorageScheme::Wasbs => "blob",
        };
        let port = self
            .port
            .as_deref()
            .map(|port| format!(":{port}"))
            .unwrap_or_default();
        format!(
            "{}.{storage_service}.{}{port}",
            self.account_name, self.endpoint_suffix
        )
    }
}

pub(super) fn config_for_location(
    config: &AzdlsConfig,
    sas_tokens_by_host: &AzureSasTokens,
    path: &AzureStoragePath,
) -> Result<AzdlsConfig> {
    let host = path.host();
    let sas_token = match sas_tokens_by_host.token_for(&host) {
        Some(token) if config.endpoint.is_none() => Some(token.to_string()),
        _ => global_sas_token(config, path, &host)?,
    };
    Ok(AzdlsConfig {
        sas_token,
        account_name: shared_key_account_name(config, path),
        ..config.clone()
    })
}

fn shared_key_account_name(config: &AzdlsConfig, path: &AzureStoragePath) -> Option<String> {
    let is_inference_lost_to_the_port = config.account_name.is_none()
        && config.endpoint.is_none()
        && path.endpoint_port().is_some()
        && ACCOUNT_INFERENCE_ENDPOINT_SUFFIXES.contains(&path.endpoint_suffix.as_str());
    if is_inference_lost_to_the_port {
        return Some(path.account_name.clone());
    }
    config.account_name.clone()
}

fn global_sas_token(
    config: &AzdlsConfig,
    path: &AzureStoragePath,
    host: &str,
) -> Result<Option<String>> {
    let Some(token) = config
        .sas_token
        .as_deref()
        .filter(|token| !token.is_empty())
    else {
        return Ok(None);
    };
    let is_account_pinned = config.account_name.as_deref() == Some(path.account_name.as_str());
    let is_endpoint_pinned = config.endpoint.is_some()
        || (path.endpoint_suffix == PUBLIC_CLOUD_ENDPOINT_SUFFIX && path.port.is_none());
    if is_account_pinned && is_endpoint_pinned {
        return Ok(Some(token.to_string()));
    }
    Err(Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Storage::Azdls: {ADLS_SAS_TOKEN} is not used for {host}. {}",
            unpinned_global_sas_token_advice(config, path, host)
        ),
    ))
}

fn unpinned_global_sas_token_advice(
    config: &AzdlsConfig,
    path: &AzureStoragePath,
    host: &str,
) -> String {
    if config.endpoint.is_some() {
        return format!(
            "With a configured endpoint it needs {ADLS_ACCOUNT_NAME}, and \
             {ADLS_SAS_TOKEN_HOST_PREFIX}<host> keys do not apply."
        );
    }
    if path.port.is_some() {
        return format!(
            "It goes only to the {ADLS_ACCOUNT_NAME} account on {PUBLIC_CLOUD_ENDPOINT_SUFFIX}. \
             It never goes to a location with a port. If this token is for {host}, set \
             {ADLS_SAS_TOKEN_HOST_PREFIX}{host} instead."
        );
    }
    if path.endpoint_suffix != PUBLIC_CLOUD_ENDPOINT_SUFFIX {
        return format!(
            "It goes only to the {ADLS_ACCOUNT_NAME} account on {PUBLIC_CLOUD_ENDPOINT_SUFFIX}. \
             If this token is for {host}, set {ADLS_SAS_TOKEN_HOST_PREFIX}{host} instead."
        );
    }
    format!(
        "It goes only to the {ADLS_ACCOUNT_NAME} account. If this token is for {host}, set \
         {ADLS_SAS_TOKEN_HOST_PREFIX}{host} instead, or set {ADLS_ACCOUNT_NAME} to {}. \
         {ADLS_ACCOUNT_NAME} limits this storage to that one account.",
        path.account_name
    )
}

#[cfg(test)]
mod error_text_tests;

#[cfg(test)]
mod location_port_tests;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use iceberg::ErrorKind;
    use iceberg::io::{StorageConfig, StorageFactory};
    use opendal::Buffer;
    use opendal::layers::HttpClientLayer;
    use opendal::raw::{HttpBody, HttpClient, HttpFetch};
    use opendal::services::AzdlsConfig;

    use super::{AzureSasTokens, azdls_config_parse, azdls_storage, config_for_location};
    use crate::azdls::{AzureStoragePath, AzureStorageScheme};
    use crate::{OpenDalStorage, OpenDalStorageFactory, OperatorCache};

    #[test]
    fn test_azdls_config_parse() {
        let test_cases = vec![
            (
                "account name and key",
                HashMap::from([
                    (super::ADLS_ACCOUNT_NAME.to_string(), "test".to_string()),
                    (super::ADLS_ACCOUNT_KEY.to_string(), "secret".to_string()),
                ]),
                Some(AzdlsConfig {
                    account_name: Some("test".to_string()),
                    account_key: Some("secret".to_string()),
                    ..Default::default()
                }),
            ),
            (
                "account name and SAS token",
                HashMap::from([
                    (super::ADLS_ACCOUNT_NAME.to_string(), "test".to_string()),
                    (super::ADLS_SAS_TOKEN.to_string(), "token".to_string()),
                ]),
                Some(AzdlsConfig {
                    account_name: Some("test".to_string()),
                    sas_token: Some("token".to_string()),
                    ..Default::default()
                }),
            ),
            (
                "account name and ADD credentials",
                HashMap::from([
                    (super::ADLS_ACCOUNT_NAME.to_string(), "test".to_string()),
                    (super::ADLS_CLIENT_ID.to_string(), "abcdef".to_string()),
                    (super::ADLS_CLIENT_SECRET.to_string(), "secret".to_string()),
                    (super::ADLS_TENANT_ID.to_string(), "12345".to_string()),
                ]),
                Some(AzdlsConfig {
                    account_name: Some("test".to_string()),
                    client_id: Some("abcdef".to_string()),
                    client_secret: Some("secret".to_string()),
                    tenant_id: Some("12345".to_string()),
                    ..Default::default()
                }),
            ),
        ];

        for (name, properties, expected) in test_cases {
            let config = azdls_config_parse(properties);
            match expected {
                Some(expected_config) => {
                    assert!(config.is_ok(), "Test case {name} failed: {config:?}");
                    assert_eq!(config.unwrap(), expected_config, "Test case: {name}");
                }
                None => {
                    assert!(config.is_err(), "Test case {name} expected error.");
                }
            }
        }
    }

    const SHARED_KEY: &str = "c2hhcmVkLWtleS1mb3ItdGVzdHM=";

    const PUBLIC_HOST: &str = "myaccount.dfs.core.windows.net";

    const PUBLIC_ORIGIN: &str = "https://myaccount.dfs.core.windows.net";

    fn storage_from_props(scheme: AzureStorageScheme, props: &[(&str, &str)]) -> OpenDalStorage {
        let storage_config = props
            .iter()
            .fold(StorageConfig::new(), |config, (key, value)| {
                config.with_prop(*key, *value)
            });
        azdls_storage(&scheme, &storage_config).expect("azure storage builds from props")
    }

    #[derive(Clone, Default)]
    struct RecordingFetcher {
        request_heads: Arc<Mutex<Vec<String>>>,
    }

    impl HttpFetch for RecordingFetcher {
        async fn fetch(
            &self,
            request: http::Request<Buffer>,
        ) -> opendal::Result<http::Response<HttpBody>> {
            let header_lines: String = request
                .headers()
                .iter()
                .map(|(name, value)| {
                    format!("{name}: {}\r\n", String::from_utf8_lossy(value.as_bytes()))
                })
                .collect();
            let head = format!(
                "{} {} {:?}\r\n{header_lines}\r\n",
                request.method(),
                request.uri(),
                request.version()
            );
            self.request_heads
                .lock()
                .expect("request recorder lock is not poisoned")
                .push(head);
            Err(opendal::Error::new(
                opendal::ErrorKind::NotFound,
                "the recording fetcher sends no request",
            ))
        }
    }

    async fn request_head(storage: &OpenDalStorage, location: &str) -> String {
        let fetcher = RecordingFetcher::default();
        let (operator, relative_path) = storage
            .create_operator(&location)
            .unwrap_or_else(|e| panic!("resolve {location:?}: {e}"));
        let operator = operator.layer(HttpClientLayer::new(HttpClient::with(fetcher.clone())));
        let stat = operator.stat(relative_path).await;
        assert!(
            stat.is_err(),
            "the recording fetcher answers no request: {stat:?}"
        );
        let mut request_heads = fetcher
            .request_heads
            .lock()
            .expect("request recorder lock is not poisoned")
            .clone();
        assert_eq!(
            request_heads.len(),
            1,
            "one request for {location:?}: {request_heads:?}"
        );
        request_heads.remove(0)
    }

    fn request_line(head: &str) -> &str {
        head.lines().next().unwrap_or_default()
    }

    fn assert_sent_to(head: &str, origin: &str) {
        assert!(
            request_line(head).starts_with(&format!("HEAD {origin}/")),
            "request line {:?} does not go to {origin}",
            request_line(head)
        );
    }

    fn assert_shared_key_without_sas(head: &str) {
        assert!(
            !request_line(head).contains("sig="),
            "no SAS token may be sent: {:?}",
            request_line(head)
        );
        assert!(
            head.to_ascii_lowercase()
                .contains("\r\nauthorization: sharedkey "),
            "expected the shared key credential: {head}"
        );
    }

    fn global_token_failure_message(
        storage: &OpenDalStorage,
        location: &str,
        host: &str,
    ) -> String {
        let error = storage
            .create_operator(&location)
            .expect_err("the global SAS token must not reach an unpinned host");
        assert_eq!(error.kind(), ErrorKind::DataInvalid, "{location:?}");
        let message = error.message().to_string();
        assert!(
            message.contains(&format!("adls.sas-token is not used for {host}.")),
            "{message}"
        );
        assert!(!message.contains("global-token"), "{message}");
        message
    }

    fn assert_advises_only_a_per_host_token(message: &str, host: &str) {
        assert!(
            message.contains("only to the adls.account-name account on core.windows.net."),
            "{message}"
        );
        assert!(
            message.contains(&format!(
                "If this token is for {host}, set adls.sas-token.{host} instead."
            )),
            "{message}"
        );
        assert!(!message.contains("limits this storage"), "{message}");
    }

    #[test]
    fn test_global_sas_token_without_account_name_fails_closed_for_any_host() {
        let storage = storage_from_props(AzureStorageScheme::Abfss, &[(
            "adls.sas-token",
            "sv=2024-01-01&sig=global-token",
        )]);

        let attacker_host = "victim.dfs.attacker.invalid";
        let attacker = global_token_failure_message(
            &storage,
            "abfss://myfs@victim.dfs.attacker.invalid/a.parquet",
            attacker_host,
        );
        let public = global_token_failure_message(
            &storage,
            "abfss://myfs@otheraccount.dfs.core.windows.net/a.parquet",
            "otheraccount.dfs.core.windows.net",
        );

        assert_advises_only_a_per_host_token(&attacker, attacker_host);
        assert!(
            public.contains(
                "If this token is for otheraccount.dfs.core.windows.net, set \
                 adls.sas-token.otheraccount.dfs.core.windows.net instead, or set \
                 adls.account-name to otheraccount."
            ),
            "{public}"
        );
        assert!(
            public.contains("adls.account-name limits this storage to that one account."),
            "{public}"
        );
    }

    #[test]
    fn test_global_sas_token_with_account_name_fails_closed_off_the_public_cloud() {
        let storage = storage_from_props(AzureStorageScheme::Abfss, &[
            ("adls.sas-token", "sv=2024-01-01&sig=global-token"),
            ("adls.account-name", "myaccount"),
        ]);

        for (location, host) in [
            (
                "abfss://myfs@myaccount.dfs.core.chinacloudapi.cn/a.parquet",
                "myaccount.dfs.core.chinacloudapi.cn",
            ),
            (
                "abfss://myfs@myaccount.dfs.attacker.invalid/a.parquet",
                "myaccount.dfs.attacker.invalid",
            ),
            (
                "abfss://myfs@myaccount.dfs.notcore.windows.net/a.parquet",
                "myaccount.dfs.notcore.windows.net",
            ),
        ] {
            let message = global_token_failure_message(&storage, location, host);
            assert_advises_only_a_per_host_token(&message, host);
        }
    }

    #[tokio::test]
    async fn test_global_sas_token_reaches_the_pinned_public_cloud_account() {
        let storage = storage_from_props(AzureStorageScheme::Abfs, &[
            ("adls.sas-token", "sv=2024-01-01&sig=global-token"),
            ("adls.account-name", "myaccount"),
        ]);

        let head = request_head(
            &storage,
            "abfs://myfs@myaccount.dfs.core.windows.net/a.parquet",
        )
        .await;

        assert_sent_to(&head, PUBLIC_ORIGIN);
        assert!(request_line(&head).contains("sig=global-token"), "{head}");
    }

    #[tokio::test]
    async fn test_per_host_sas_token_is_sent_to_its_host() {
        let storage = storage_from_props(AzureStorageScheme::Abfs, &[
            (
                "adls.sas-token.myaccount.dfs.core.windows.net",
                "sv=2024-01-01&sig=public-token",
            ),
            (
                "adls.sas-token.myaccount.dfs.core.chinacloudapi.cn",
                "sv=2024-01-01&sig=china-token",
            ),
            ("adls.account-key", SHARED_KEY),
        ]);

        let public = request_head(
            &storage,
            "abfs://myfs@myaccount.dfs.core.windows.net/a.parquet",
        )
        .await;
        let china = request_head(
            &storage,
            "abfs://myfs@myaccount.dfs.core.chinacloudapi.cn/a.parquet",
        )
        .await;

        assert_sent_to(&public, PUBLIC_ORIGIN);
        assert!(
            request_line(&public).contains("sig=public-token"),
            "{public}"
        );
        assert!(!public.contains("china-token"), "{public}");
        assert_sent_to(&china, "https://myaccount.dfs.core.chinacloudapi.cn");
        assert!(request_line(&china).contains("sig=china-token"), "{china}");
        assert!(!china.contains("public-token"), "{china}");
    }

    #[tokio::test]
    async fn test_per_host_sas_token_for_wasb_uses_the_blob_host_key() {
        let storage = storage_from_props(AzureStorageScheme::Wasb, &[
            (
                "adls.sas-token.myaccount.blob.core.windows.net",
                "sv=2024-01-01&sig=blob-token",
            ),
            (
                "adls.sas-token.myaccount.dfs.core.windows.net",
                "sv=2024-01-01&sig=dfs-token",
            ),
            ("adls.account-key", SHARED_KEY),
        ]);

        let head = request_head(
            &storage,
            "wasb://myfs@myaccount.blob.core.windows.net/a.parquet",
        )
        .await;

        assert_sent_to(&head, PUBLIC_ORIGIN);
        assert!(request_line(&head).contains("sig=blob-token"), "{head}");
        assert!(!head.contains("dfs-token"), "{head}");
    }

    #[tokio::test]
    async fn test_per_host_sas_token_value_is_sent_unchanged() {
        let token = "sv=2024-01-01&se=2026-12-01T00%3A00%3A00Z&sp=rl&sig=a%2Bb+c/d%3D";
        let storage = storage_from_props(AzureStorageScheme::Abfs, &[
            ("adls.sas-token.myaccount.dfs.core.windows.net", token),
            ("adls.account-key", SHARED_KEY),
        ]);

        let head = request_head(
            &storage,
            "abfs://myfs@myaccount.dfs.core.windows.net/a.parquet",
        )
        .await;

        assert!(
            request_line(&head).contains(&format!("?action=getStatus&{token} HTTP/1.1")),
            "{head}"
        );
    }

    #[test]
    fn test_per_host_sas_token_value_reaches_the_operator_config_unchanged() {
        let token = " \tsv=2024-01-01&sig=padded-token\t ";
        let props = HashMap::from([(
            "adls.sas-token.myaccount.dfs.core.windows.net".to_string(),
            token.to_string(),
        )]);
        let path = "abfss://myfs@myaccount.dfs.core.windows.net/a.parquet"
            .parse::<AzureStoragePath>()
            .expect("location parses");

        let config = config_for_location(
            &AzdlsConfig::default(),
            &AzureSasTokens::from_props(&props),
            &path,
        )
        .expect("the per-host token is chosen");

        assert_eq!(config.sas_token.as_deref(), Some(token));
    }

    #[tokio::test]
    async fn test_per_host_sas_token_is_not_sent_to_another_host() {
        let storage = storage_from_props(AzureStorageScheme::Abfs, &[
            (
                "adls.sas-token.otheraccount.dfs.core.windows.net",
                "sv=2024-01-01&sig=other-host",
            ),
            ("adls.sas-token.myaccount", "sv=2024-01-01&sig=account-only"),
            (
                "adls.sas-token.myaccount.core.windows.net",
                "sv=2024-01-01&sig=no-service",
            ),
            (
                "adls.sas-token.MYACCOUNT.dfs.core.windows.net",
                "sv=2024-01-01&sig=other-case",
            ),
            ("adls.account-key", SHARED_KEY),
        ]);

        let head = request_head(
            &storage,
            "abfs://myfs@myaccount.dfs.core.windows.net/a.parquet",
        )
        .await;

        assert_sent_to(&head, PUBLIC_ORIGIN);
        assert_shared_key_without_sas(&head);
    }

    #[tokio::test]
    async fn test_per_host_sas_token_takes_precedence_over_the_global_token() {
        let storage = storage_from_props(AzureStorageScheme::Abfs, &[
            (
                "adls.sas-token.myaccount.dfs.core.windows.net",
                "sv=2024-01-01&sig=per-host-token",
            ),
            ("adls.sas-token", "sv=2024-01-01&sig=global-token"),
            ("adls.account-name", "myaccount"),
        ]);

        let head = request_head(
            &storage,
            "abfs://myfs@myaccount.dfs.core.windows.net/a.parquet",
        )
        .await;

        assert!(request_line(&head).contains("sig=per-host-token"), "{head}");
        assert!(!head.contains("global-token"), "{head}");
    }

    #[tokio::test]
    async fn test_per_host_sas_token_is_used_where_the_global_token_is_not_pinned() {
        let storage = storage_from_props(AzureStorageScheme::Abfs, &[
            (
                "adls.sas-token.otheraccount.dfs.core.windows.net",
                "sv=2024-01-01&sig=per-host-token",
            ),
            ("adls.sas-token", "sv=2024-01-01&sig=global-token"),
        ]);

        let head = request_head(
            &storage,
            "abfs://myfs@otheraccount.dfs.core.windows.net/a.parquet",
        )
        .await;

        assert_sent_to(&head, "https://otheraccount.dfs.core.windows.net");
        assert!(request_line(&head).contains("sig=per-host-token"), "{head}");
        assert!(!head.contains("global-token"), "{head}");
    }

    #[tokio::test]
    async fn test_empty_per_host_sas_token_falls_through_as_in_java() {
        let with_global = storage_from_props(AzureStorageScheme::Abfs, &[
            ("adls.sas-token.myaccount.dfs.core.windows.net", ""),
            ("adls.sas-token", "sv=2024-01-01&sig=global-token"),
            ("adls.account-name", "myaccount"),
        ]);
        let with_shared_key = storage_from_props(AzureStorageScheme::Abfs, &[
            ("adls.sas-token.myaccount.dfs.core.windows.net", ""),
            ("adls.account-key", SHARED_KEY),
        ]);
        let location = "abfs://myfs@myaccount.dfs.core.windows.net/a.parquet";

        let global_head = request_head(&with_global, location).await;
        let shared_key_head = request_head(&with_shared_key, location).await;

        assert!(
            request_line(&global_head).contains("sig=global-token"),
            "{global_head}"
        );
        assert_shared_key_without_sas(&shared_key_head);
    }

    #[tokio::test]
    async fn test_sas_token_look_alike_properties_are_never_sent_as_a_token() {
        let storage = storage_from_props(AzureStorageScheme::Abfs, &[
            (
                "adls.sas-token-expires-at-ms.myaccount.dfs.core.windows.net",
                "1767225600000",
            ),
            (
                "ADLS.SAS-TOKEN.myaccount.dfs.core.windows.net",
                "sv=2024-01-01&sig=upper-prefix",
            ),
            (
                "adls.sas-tokenmyaccount.dfs.core.windows.net",
                "sv=2024-01-01&sig=no-dot",
            ),
            ("adls.account-key", SHARED_KEY),
        ]);

        let head = request_head(
            &storage,
            "abfs://myfs@myaccount.dfs.core.windows.net/a.parquet",
        )
        .await;

        assert!(!head.contains("1767225600000"), "{head}");
        assert_shared_key_without_sas(&head);
    }

    #[tokio::test]
    async fn test_empty_global_sas_token_counts_as_absent() {
        let storage = storage_from_props(AzureStorageScheme::Abfs, &[
            ("adls.sas-token", ""),
            ("adls.account-key", SHARED_KEY),
        ]);

        let head = request_head(
            &storage,
            "abfs://myfs@otheraccount.dfs.core.windows.net/a.parquet",
        )
        .await;

        assert_sent_to(&head, "https://otheraccount.dfs.core.windows.net");
        assert_shared_key_without_sas(&head);
    }

    #[tokio::test]
    async fn test_location_endpoint_uses_https_for_every_scheme() {
        for (scheme, location) in [
            (
                AzureStorageScheme::Abfss,
                "abfss://myfs@myaccount.dfs.core.windows.net/a.parquet",
            ),
            (
                AzureStorageScheme::Abfs,
                "abfs://myfs@myaccount.dfs.core.windows.net/a.parquet",
            ),
            (
                AzureStorageScheme::Wasbs,
                "wasbs://myfs@myaccount.blob.core.windows.net/a.parquet",
            ),
            (
                AzureStorageScheme::Wasb,
                "wasb://myfs@myaccount.blob.core.windows.net/a.parquet",
            ),
        ] {
            let storage = storage_from_props(scheme, &[("adls.account-key", SHARED_KEY)]);

            let head = request_head(&storage, location).await;

            assert_eq!(
                request_line(&head),
                format!("HEAD {PUBLIC_ORIGIN}/myfs/a.parquet?action=getStatus HTTP/1.1"),
                "{location:?}"
            );
            assert_shared_key_without_sas(&head);
        }
    }

    fn configured_endpoint_storage(
        config: AzdlsConfig,
        sas_props: &[(&str, &str)],
    ) -> OpenDalStorage {
        let sas_props = sas_props
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect::<HashMap<_, _>>();
        OpenDalStorage::Azdls {
            configured_scheme: AzureStorageScheme::Abfs,
            config: Arc::new(config),
            sas_tokens_by_host: AzureSasTokens::from_props(&sas_props),
            operator_cache: OperatorCache::default(),
        }
    }

    #[tokio::test]
    async fn test_per_host_sas_token_is_not_sent_to_a_configured_endpoint() {
        let storage = configured_endpoint_storage(
            AzdlsConfig {
                endpoint: Some("http://hosta.dfs.core.windows.net".to_string()),
                account_key: Some(SHARED_KEY.to_string()),
                ..Default::default()
            },
            &[(
                "adls.sas-token.hostb.dfs.core.windows.net",
                "sv=2024-01-01&sig=host-b-token",
            )],
        );

        let head = request_head(&storage, "abfs://myfs@hostb.dfs.core.windows.net/a.parquet").await;

        assert_sent_to(&head, "http://hosta.dfs.core.windows.net");
        assert_shared_key_without_sas(&head);
    }

    #[tokio::test]
    async fn test_global_sas_token_with_configured_endpoint_needs_only_the_account_pin() {
        let china_endpoint = AzdlsConfig {
            endpoint: Some("http://myaccount.dfs.core.chinacloudapi.cn".to_string()),
            sas_token: Some("sv=2024-01-01&sig=global-token".to_string()),
            ..Default::default()
        };
        let pinned = configured_endpoint_storage(
            AzdlsConfig {
                account_name: Some("myaccount".to_string()),
                ..china_endpoint.clone()
            },
            &[],
        );
        let unpinned = configured_endpoint_storage(china_endpoint, &[]);
        let location = "abfs://myfs@myaccount.dfs.core.chinacloudapi.cn/a.parquet";

        let head = request_head(&pinned, location).await;

        assert_sent_to(&head, "http://myaccount.dfs.core.chinacloudapi.cn");
        assert!(request_line(&head).contains("sig=global-token"), "{head}");
        let message = global_token_failure_message(
            &unpinned,
            location,
            "myaccount.dfs.core.chinacloudapi.cn",
        );
        assert!(
            message.contains(
                "With a configured endpoint it needs adls.account-name, and \
                 adls.sas-token.<host> keys do not apply."
            ),
            "{message}"
        );
        assert!(!message.contains("If this token is for"), "{message}");
        assert!(!message.contains("core.windows.net"), "{message}");
    }

    #[test]
    fn test_location_host_is_the_raw_authority_host_for_every_scheme() {
        for (location, java_host) in [
            (
                "abfss://myfs@MyAccount.dfs.core.windows.net/a",
                "MyAccount.dfs.core.windows.net",
            ),
            (
                "abfs://myfs@MyAccount.dfs.core.chinacloudapi.cn/a",
                "MyAccount.dfs.core.chinacloudapi.cn",
            ),
            (
                "wasbs://myfs@MyAccount.blob.core.windows.net/a",
                "MyAccount.blob.core.windows.net",
            ),
            (
                "wasb://myfs@MyAccount.blob.core.usgovcloudapi.net",
                "MyAccount.blob.core.usgovcloudapi.net",
            ),
        ] {
            let path = location
                .parse::<AzureStoragePath>()
                .unwrap_or_else(|e| panic!("parse {location:?}: {e}"));
            let url_host = url::Url::parse(location)
                .expect("url parses the location")
                .host_str()
                .map(str::to_string);

            assert_eq!(path.host(), java_host, "{location:?}");
            assert_eq!(url_host.as_deref(), Some(java_host), "{location:?}");
        }
    }

    #[test]
    fn test_factory_storage_debug_names_sas_token_hosts_and_redacts_the_tokens() {
        let storage_config = StorageConfig::new()
            .with_prop(
                "adls.sas-token.myaccount.dfs.core.windows.net",
                "per-host-secret-value",
            )
            .with_prop("adls.sas-token", "global-secret-value")
            .with_prop("adls.account-name", "myaccount");
        let storage = OpenDalStorageFactory::Azdls {
            configured_scheme: AzureStorageScheme::Abfss,
        }
        .build(&storage_config)
        .expect("the factory builds the azure storage");

        let debug = format!("{storage:?}");

        assert!(!debug.contains("per-host-secret-value"), "{debug}");
        assert!(!debug.contains("global-secret-value"), "{debug}");
        assert!(
            debug.contains(&format!("\"{PUBLIC_HOST}\": \"***\"")),
            "{debug}"
        );
    }
}
