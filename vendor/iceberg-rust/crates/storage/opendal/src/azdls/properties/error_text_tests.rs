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
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use bytes::Bytes;
use iceberg::ErrorKind;
use iceberg::io::Storage;
use opendal::Buffer;
use opendal::layers::HttpClientLayer;
use opendal::raw::{HttpBody, HttpClient, HttpFetch};
use tracing::Level;

use super::{AzureSasTokens, azdls_config_parse};
use crate::azdls::{AzureStoragePath, AzureStorageScheme};
use crate::utils::test_support::{
    ThreadEventCapture, closed_local_port, error_chain_texts, error_renderings,
};
use crate::{OpenDalStorage, OperatorCache};

const ACCOUNT_HOST: &str = "myaccount.dfs.core.windows.net";

const LOCATION: &str = "abfss://myfs@myaccount.dfs.core.windows.net/a.parquet";

const SAS_SIGNATURE_SECRET: &str = "SasSignatureSecret";

const REDACTED_STAT_URL: &str = "https://myaccount.dfs.core.windows.net/myfs/a.parquet?action=REDACTED&sv=2024-01-01&sig=REDACTED";

const REDACTED_CREATE_URL: &str = "https://myaccount.dfs.core.windows.net/myfs/a.parquet?resource=REDACTED&sv=2024-01-01&sig=REDACTED";

fn storage_with_operator_cache() -> (OpenDalStorage, OperatorCache<AzureStoragePath>) {
    let props = HashMap::from([(
        format!("adls.sas-token.{ACCOUNT_HOST}"),
        format!("sv=2024-01-01&sig={SAS_SIGNATURE_SECRET}%2Bvalue%3D"),
    )]);
    let operator_cache = OperatorCache::default();
    let storage = OpenDalStorage::Azdls {
        configured_scheme: AzureStorageScheme::Abfss,
        config: Arc::new(azdls_config_parse(props.clone()).expect("azure properties parse")),
        sas_tokens_by_host: AzureSasTokens::from_props(&props),
        operator_cache: operator_cache.clone(),
    };
    (storage, operator_cache)
}

fn route_requests_through(
    storage: &OpenDalStorage,
    operator_cache: &OperatorCache<AzureStoragePath>,
    client: HttpClient,
) {
    let (operator, _) = storage
        .create_operator(&LOCATION)
        .expect("the location resolves");
    let mut cached = operator_cache
        .inner
        .lock()
        .expect("operator cache lock is not poisoned");
    assert_eq!(cached.len(), 1, "one cached operator for {LOCATION}");
    for cached_operator in cached.values_mut() {
        *cached_operator = operator.clone().layer(HttpClientLayer::new(client.clone()));
    }
}

fn refused_connection_client() -> HttpClient {
    let client = reqwest::Client::builder()
        .resolve(
            ACCOUNT_HOST,
            SocketAddr::from((Ipv4Addr::LOCALHOST, closed_local_port())),
        )
        .no_proxy()
        .build()
        .expect("the test http client builds");
    HttpClient::with(client)
}

fn assert_signature_is_in_no_rendering(renderings: &[String]) {
    for rendering in renderings {
        assert!(
            !rendering.contains(SAS_SIGNATURE_SECRET),
            "the SAS signature is in the error text: {rendering}"
        );
    }
}

#[derive(Clone)]
struct ConflictFetcher;

impl HttpFetch for ConflictFetcher {
    async fn fetch(
        &self,
        request: http::Request<Buffer>,
    ) -> opendal::Result<http::Response<HttpBody>> {
        Err(opendal::Error::new(
            opendal::ErrorKind::ConditionNotMatch,
            "the conflict fetcher answers every request with a conflict",
        )
        .with_context("uri", request.uri().to_string()))
    }
}

#[tokio::test]
async fn test_send_failure_error_text_redacts_the_sas_signature() {
    let (storage, operator_cache) = storage_with_operator_cache();
    route_requests_through(&storage, &operator_cache, refused_connection_client());

    let Err(error) = storage.metadata(LOCATION).await else {
        panic!("nothing listens on the resolved port, so the stat must fail");
    };

    let renderings = error_renderings(&error);
    assert_signature_is_in_no_rendering(&renderings);
    let display = &renderings[0];
    assert!(
        display.contains(&format!("url: {REDACTED_STAT_URL}, ")),
        "{display}"
    );
    assert!(
        display.contains(&format!(
            "error sending request for url ({REDACTED_STAT_URL})"
        )),
        "{display}"
    );
    let chain = error_chain_texts(&error);
    assert_eq!(chain.len(), 6, "{chain:#?}");
    assert!(
        chain
            .last()
            .is_some_and(|os_error| os_error.contains("Connection refused")),
        "{chain:#?}"
    );
    assert_eq!(error.kind(), ErrorKind::Unexpected);
    assert!(!error.retryable());
}

#[tokio::test]
async fn test_send_failure_retry_warnings_redact_the_sas_signature() {
    let (storage, operator_cache) = storage_with_operator_cache();
    route_requests_through(&storage, &operator_cache, refused_connection_client());
    let capture = ThreadEventCapture::start();

    let metadata = storage.metadata(LOCATION).await;

    assert!(metadata.is_err(), "nothing listens on the resolved port");
    let events = capture.events();
    assert!(
        !format!("{events:?}").contains(SAS_SIGNATURE_SECRET),
        "the SAS signature is in a tracing event: {events:#?}"
    );
    let retry_warnings: Vec<_> = events
        .iter()
        .filter(|event| event.target.starts_with("iceberg_storage_opendal"))
        .collect();
    let retry_delays: Vec<_> = retry_warnings
        .iter()
        .map(|event| event.fields.get("retry_after_seconds").map(String::as_str))
        .collect();
    assert_eq!(
        retry_delays,
        vec![Some("1.0"), Some("2.0"), Some("4.0")],
        "{events:#?}"
    );
    for warning in retry_warnings {
        assert_eq!(warning.level, Level::WARN);
        let error = warning
            .fields
            .get("error")
            .map(String::as_str)
            .unwrap_or_default();
        assert!(
            error.starts_with(&format!(
                "Unexpected (temporary) at stat, context: {{ url: {REDACTED_STAT_URL}, "
            )),
            "{error}"
        );
    }
}

#[tokio::test]
async fn test_write_new_conflict_error_text_redacts_the_sas_signature() {
    let (storage, operator_cache) = storage_with_operator_cache();
    route_requests_through(&storage, &operator_cache, HttpClient::with(ConflictFetcher));

    let error = storage
        .write_new(LOCATION, Bytes::from_static(b"new"))
        .await
        .expect_err("the conflict fetcher refuses the create");

    let renderings = error_renderings(&error);
    assert_signature_is_in_no_rendering(&renderings);
    let display = &renderings[0];
    assert!(
        display.contains(&format!("uri: {REDACTED_CREATE_URL}, ")),
        "{display}"
    );
    assert!(display.starts_with(&format!(
        "PreconditionFailed => Cannot create {LOCATION}: file already exists, source: ConditionNotMatch"
    )), "{display}");
    assert_eq!(error.kind(), ErrorKind::PreconditionFailed);
    assert!(!error.retryable());
}
