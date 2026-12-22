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
use std::sync::{Arc, Mutex};

use iceberg::ErrorKind;
use iceberg::io::Storage;
use opendal::raw::{HttpBody, HttpClient, HttpFetch};
use opendal::services::AzdlsConfig;
use opendal::{Buffer, Operator};

use super::{AzureSasTokens, azdls_config_parse, config_for_location};
use crate::azdls::{AzureStoragePath, AzureStorageScheme};
use crate::utils::wire_test_support::{
    REFUSED_TEST_HOST, WireListener, plain_http_client, route_cached_operators,
};
use crate::{OpenDalStorage, OperatorCache};

const ACCOUNT_HOST: &str = "myaccount.dfs.core.windows.net";

const SHARED_KEY: &str = "c2hhcmVkLWtleS1mb3ItdGVzdHM=";

fn prop(key: impl Into<String>, value: impl Into<String>) -> (String, String) {
    (key.into(), value.into())
}

fn sas_token(host: &str, signature: &str) -> (String, String) {
    prop(
        format!("adls.sas-token.{host}"),
        format!("sv=2024-01-01&sig={signature}"),
    )
}

fn shared_key_props() -> [(String, String); 2] {
    [
        prop("adls.account-name", "myaccount"),
        prop("adls.account-key", SHARED_KEY),
    ]
}

fn storage_from_props(
    scheme: AzureStorageScheme,
    props: &[(String, String)],
) -> (OpenDalStorage, OperatorCache<AzureStoragePath>) {
    let props: HashMap<String, String> = props.iter().cloned().collect();
    let operator_cache = OperatorCache::default();
    let storage = OpenDalStorage::Azdls {
        configured_scheme: scheme,
        config: Arc::new(azdls_config_parse(props.clone()).expect("azure properties parse")),
        sas_tokens_by_host: AzureSasTokens::from_props(&props),
        operator_cache: operator_cache.clone(),
    };
    (storage, operator_cache)
}

#[derive(Clone, Default)]
struct RequestForwarder {
    request_heads: Arc<Mutex<Vec<String>>>,
    plain_http: Option<HttpClient>,
}

impl HttpFetch for RequestForwarder {
    async fn fetch(
        &self,
        mut request: http::Request<Buffer>,
    ) -> opendal::Result<http::Response<HttpBody>> {
        let header_lines: String = request
            .headers()
            .iter()
            .map(|(name, value)| {
                format!("{name}: {}\r\n", String::from_utf8_lossy(value.as_bytes()))
            })
            .collect();
        self.request_heads
            .lock()
            .expect("request forwarder lock is not poisoned")
            .push(format!(
                "{} {} {:?}\r\n{header_lines}",
                request.method(),
                request.uri(),
                request.version()
            ));
        let Some(plain_http) = &self.plain_http else {
            return Err(opendal::Error::new(
                opendal::ErrorKind::NotFound,
                "the request recorder sends no request",
            ));
        };
        let mut uri_parts = request.uri().clone().into_parts();
        uri_parts.scheme = Some(http::uri::Scheme::HTTP);
        *request.uri_mut() = http::Uri::from_parts(uri_parts).map_err(|error| {
            opendal::Error::new(opendal::ErrorKind::Unexpected, "rebuild the request uri")
                .set_source(error)
        })?;
        plain_http.fetch(request).await
    }
}

impl RequestForwarder {
    fn to_listeners(decoy: &WireListener) -> Self {
        Self::to_listeners_for(ACCOUNT_HOST, decoy)
    }

    fn to_listeners_for(endpoint_host: &str, decoy: &WireListener) -> Self {
        Self {
            plain_http: Some(plain_http_client(&[endpoint_host], decoy.address())),
            ..Self::default()
        }
    }

    fn request_heads(&self) -> Vec<String> {
        self.request_heads
            .lock()
            .expect("request forwarder lock is not poisoned")
            .clone()
    }

    fn request_lines(&self) -> Vec<String> {
        self.request_heads()
            .iter()
            .map(|head| head.lines().next().unwrap_or_default().to_string())
            .collect()
    }
}

fn route_locations(
    storage: &OpenDalStorage,
    operator_cache: &OperatorCache<AzureStoragePath>,
    forwarder: &RequestForwarder,
    locations: &[&str],
) -> Vec<Operator> {
    let operators = locations
        .iter()
        .map(|location| {
            storage
                .create_operator(location)
                .unwrap_or_else(|error| panic!("resolve {location:?}: {error}"))
                .0
        })
        .collect();
    route_cached_operators(operator_cache, &HttpClient::with(forwarder.clone()));
    operators
}

async fn stat_each(storage: &OpenDalStorage, locations: &[&str]) {
    for location in locations {
        let result = storage.metadata(location).await.map(|_| ());
        let Err(error) = result else {
            panic!("no listener answers {location:?} with an object");
        };
        assert!(
            !error.to_string().contains(REFUSED_TEST_HOST),
            "{location:?}: {error}"
        );
    }
}

fn location_with(authority_suffix: &str, file: &str) -> String {
    format!("abfss://myfs@{ACCOUNT_HOST}{authority_suffix}/{file}")
}

fn head_line(file: &str, signature: Option<&str>) -> String {
    let sas = signature
        .map(|signature| format!("&sv=2024-01-01&sig={signature}"))
        .unwrap_or_default();
    format!("HEAD /myfs/{file}?action=getStatus{sas} HTTP/1.1")
}

#[tokio::test]
async fn test_location_port_reaches_the_endpoint_and_the_sas_host_for_every_scheme() {
    for (scheme, service) in [
        (AzureStorageScheme::Abfss, "dfs"),
        (AzureStorageScheme::Abfs, "dfs"),
        (AzureStorageScheme::Wasbs, "blob"),
        (AzureStorageScheme::Wasb, "blob"),
    ] {
        let host = format!("myaccount.{service}.core.windows.net");
        let (storage, operator_cache) = storage_from_props(scheme.clone(), &[
            sas_token(&format!("{host}:8443"), "port-token"),
            sas_token(&host, "portless-token"),
        ]);
        let location = format!("{scheme}://myfs@{host}:8443/a.parquet");
        let recorder = RequestForwarder::default();
        route_locations(&storage, &operator_cache, &recorder, &[location.as_str()]);

        stat_each(&storage, &[location.as_str()]).await;

        assert_eq!(
            recorder.request_lines(),
            [format!(
                "HEAD https://{ACCOUNT_HOST}:8443/myfs/a.parquet?action=getStatus&sv=2024-01-01&sig=port-token HTTP/1.1"
            )],
            "{location:?}"
        );
    }
}

#[tokio::test]
async fn test_location_port_text_is_kept_as_written() {
    let (storage, operator_cache) = storage_from_props(AzureStorageScheme::Abfss, &[
        sas_token(ACCOUNT_HOST, "portless-token"),
        sas_token(&format!("{ACCOUNT_HOST}:443"), "default-port-token"),
        sas_token(&format!("{ACCOUNT_HOST}:08443"), "leading-zero-token"),
        sas_token(&format!("{ACCOUNT_HOST}:8443"), "canonical-port-token"),
        sas_token(&format!("{ACCOUNT_HOST}:"), "empty-port-token"),
    ]);
    let cases = [
        (
            "",
            "https://myaccount.dfs.core.windows.net",
            "portless-token",
        ),
        (
            ":443",
            "https://myaccount.dfs.core.windows.net:443",
            "default-port-token",
        ),
        (
            ":08443",
            "https://myaccount.dfs.core.windows.net:08443",
            "leading-zero-token",
        ),
        (
            ":",
            "https://myaccount.dfs.core.windows.net",
            "empty-port-token",
        ),
    ];
    let locations: Vec<String> = cases
        .iter()
        .map(|(authority_suffix, _, _)| location_with(authority_suffix, "a.parquet"))
        .collect();
    let locations: Vec<&str> = locations.iter().map(String::as_str).collect();
    let recorder = RequestForwarder::default();
    route_locations(&storage, &operator_cache, &recorder, &locations);

    stat_each(&storage, &locations).await;

    let expected: Vec<String> = cases
        .iter()
        .map(|(_, origin, signature)| {
            format!(
                "HEAD {origin}/myfs/a.parquet?action=getStatus&sv=2024-01-01&sig={signature} HTTP/1.1"
            )
        })
        .collect();
    assert_eq!(recorder.request_lines(), expected);
    assert_eq!(cached_operator_count(&operator_cache), cases.len());
}

fn cached_operator_count(operator_cache: &OperatorCache<AzureStoragePath>) -> usize {
    operator_cache
        .inner
        .lock()
        .expect("operator cache lock is not poisoned")
        .len()
}

const NOT_A_DIGIT: &str = "Port has a character that is not an ASCII digit";

const URL_PARSE_FAILURE: &str = "Failed to parse url";

fn assert_location_port_is_data_invalid(location: &str, message: &str) {
    let (storage, _) = storage_from_props(AzureStorageScheme::Abfss, &[]);

    let error = storage
        .create_operator(&location)
        .expect_err("the port must fail closed");

    assert_eq!(error.kind(), ErrorKind::DataInvalid, "{location:?}");
    assert!(error.message().contains(message), "{location:?}: {error}");
}

#[test]
fn test_location_port_that_java_also_rejects_is_data_invalid() {
    for (authority_suffix, message) in [
        (":84\t43", NOT_A_DIGIT),
        (":84\n43", NOT_A_DIGIT),
        (":\t8443", NOT_A_DIGIT),
        (":abc", URL_PARSE_FAILURE),
        (":8443\u{a0}", URL_PARSE_FAILURE),
        (":8443\u{7f}", URL_PARSE_FAILURE),
    ] {
        assert_location_port_is_data_invalid(
            &location_with(authority_suffix, "a.parquet"),
            message,
        );
    }
    assert_location_port_is_data_invalid("abfss://myfs@[::1]:8443/a.parquet", "No account name");
}

#[test]
fn test_location_port_that_java_accepts_is_data_invalid_in_the_fork() {
    for (authority_suffix, message) in [
        (":8443\t", NOT_A_DIGIT),
        (":8443\n", NOT_A_DIGIT),
        (":8443\r", NOT_A_DIGIT),
        (":8443 ", URL_PARSE_FAILURE),
        (":8443\u{1}", URL_PARSE_FAILURE),
        (":\t", NOT_A_DIGIT),
        (":+443", URL_PARSE_FAILURE),
        (":-1", URL_PARSE_FAILURE),
        (":65536", URL_PARSE_FAILURE),
        (":99999", URL_PARSE_FAILURE),
    ] {
        assert_location_port_is_data_invalid(
            &location_with(authority_suffix, "a.parquet"),
            message,
        );
    }
}

#[test]
fn test_location_port_error_redacts_the_location() {
    let (storage, _) = storage_from_props(AzureStorageScheme::Abfss, &[]);
    let location =
        "abfss://fs:pw-secret@myaccount.dfs.core.windows.net:84\t43/a?sig=sig-secret#frag-secret";

    let error = storage
        .create_operator(&location)
        .expect_err("the port must fail closed");

    assert_eq!(error.kind(), ErrorKind::DataInvalid, "{error}");
    assert!(error.message().contains(NOT_A_DIGIT), "{error}");
    let rendered = format!("{error} {error:?}");
    for secret in ["pw-secret", "sig-secret", "frag-secret"] {
        assert!(!rendered.contains(secret), "{secret} in {rendered}");
    }
}

#[tokio::test]
async fn test_location_port_routes_the_request_to_that_port_with_its_sas_token() {
    let port_listener = WireListener::start();
    let decoy = WireListener::start();
    let port = port_listener.address().port();
    let (storage, operator_cache) = storage_from_props(AzureStorageScheme::Abfss, &[
        sas_token(&format!("{ACCOUNT_HOST}:{port}"), "port-token"),
        sas_token(ACCOUNT_HOST, "portless-token"),
    ]);
    let ported = location_with(&format!(":{port}"), "a.parquet");
    let portless = location_with("", "b.parquet");
    let forwarder = RequestForwarder::to_listeners(&decoy);
    route_locations(&storage, &operator_cache, &forwarder, &[
        ported.as_str(),
        portless.as_str(),
    ]);

    stat_each(&storage, &[ported.as_str(), portless.as_str()]).await;

    assert_eq!(port_listener.request_lines(), [head_line(
        "a.parquet",
        Some("port-token")
    )]);
    assert_eq!(decoy.request_lines(), [head_line(
        "b.parquet",
        Some("portless-token")
    )]);
    assert!(
        forwarder.request_lines()[0].starts_with(&format!(
            "HEAD https://{ACCOUNT_HOST}:{port}/myfs/a.parquet?"
        )),
        "{:?}",
        forwarder.request_lines()
    );
}

#[tokio::test]
async fn test_portless_sas_token_is_not_sent_to_a_location_with_a_port() {
    let port_listener = WireListener::start();
    let decoy = WireListener::start();
    let port = port_listener.address().port();
    let mut props = shared_key_props().to_vec();
    props.push(sas_token(ACCOUNT_HOST, "portless-token"));
    let (storage, operator_cache) = storage_from_props(AzureStorageScheme::Abfss, &props);
    let ported = location_with(&format!(":{port}"), "a.parquet");
    let portless = location_with("", "b.parquet");
    let forwarder = RequestForwarder::to_listeners(&decoy);
    route_locations(&storage, &operator_cache, &forwarder, &[
        ported.as_str(),
        portless.as_str(),
    ]);

    stat_each(&storage, &[ported.as_str(), portless.as_str()]).await;

    assert_eq!(port_listener.request_lines(), [head_line(
        "a.parquet",
        None
    )]);
    assert_eq!(decoy.request_lines(), [head_line(
        "b.parquet",
        Some("portless-token")
    )]);
    let ported_head = &forwarder.request_heads()[0];
    assert!(
        ported_head
            .to_ascii_lowercase()
            .contains("\r\nauthorization: sharedkey myaccount:"),
        "{ported_head}"
    );
    assert!(!ported_head.contains("portless-token"), "{ported_head}");
}

#[tokio::test]
async fn test_two_ports_on_one_host_get_two_operators() {
    let first_listener = WireListener::start();
    let second_listener = WireListener::start();
    let decoy = WireListener::start();
    let first_port = first_listener.address().port();
    let second_port = second_listener.address().port();
    let (storage, operator_cache) =
        storage_from_props(AzureStorageScheme::Abfss, &shared_key_props());
    let first = location_with(&format!(":{first_port}"), "a.parquet");
    let second = location_with(&format!(":{second_port}"), "b.parquet");
    let first_again = location_with(&format!(":{first_port}"), "c.parquet");
    let forwarder = RequestForwarder::to_listeners(&decoy);
    let operators = route_locations(&storage, &operator_cache, &forwarder, &[
        first.as_str(),
        second.as_str(),
        first_again.as_str(),
    ]);

    stat_each(&storage, &[
        first.as_str(),
        second.as_str(),
        first_again.as_str(),
    ])
    .await;

    assert_eq!(cached_operator_count(&operator_cache), 2);
    assert!(!Arc::ptr_eq(operators[0].inner(), operators[1].inner()));
    assert!(Arc::ptr_eq(operators[0].inner(), operators[2].inner()));
    assert_eq!(first_listener.request_lines(), [
        head_line("a.parquet", None),
        head_line("c.parquet", None)
    ]);
    assert_eq!(second_listener.request_lines(), [head_line(
        "b.parquet",
        None
    )]);
    assert_eq!(decoy.request_lines(), Vec::<String>::new());
}

#[tokio::test]
async fn test_leading_zero_port_reaches_the_port_with_its_own_sas_token() {
    let port_listener = WireListener::start();
    let decoy = WireListener::start();
    let port = port_listener.address().port();
    let (storage, operator_cache) = storage_from_props(AzureStorageScheme::Abfss, &[
        sas_token(&format!("{ACCOUNT_HOST}:0{port}"), "leading-zero-token"),
        sas_token(&format!("{ACCOUNT_HOST}:{port}"), "canonical-port-token"),
        sas_token(ACCOUNT_HOST, "portless-token"),
    ]);
    let leading_zero = location_with(&format!(":0{port}"), "a.parquet");
    let canonical = location_with(&format!(":{port}"), "b.parquet");
    let forwarder = RequestForwarder::to_listeners(&decoy);
    route_locations(&storage, &operator_cache, &forwarder, &[
        leading_zero.as_str(),
        canonical.as_str(),
    ]);

    stat_each(&storage, &[leading_zero.as_str(), canonical.as_str()]).await;

    assert_eq!(port_listener.request_lines(), [
        head_line("a.parquet", Some("leading-zero-token")),
        head_line("b.parquet", Some("canonical-port-token"))
    ]);
    assert_eq!(decoy.request_lines(), Vec::<String>::new());
    assert!(
        forwarder.request_lines()[0].starts_with(&format!(
            "HEAD https://{ACCOUNT_HOST}:0{port}/myfs/a.parquet?"
        )),
        "{:?}",
        forwarder.request_lines()
    );
    assert_eq!(cached_operator_count(&operator_cache), 2);
}

#[tokio::test]
async fn test_global_sas_token_never_goes_to_a_location_with_a_port() {
    let (storage, operator_cache) = storage_from_props(AzureStorageScheme::Abfss, &[
        prop("adls.sas-token", "sv=2024-01-01&sig=global-token"),
        prop("adls.account-name", "myaccount"),
    ]);
    for authority_suffix in [":8443", ":443", ":"] {
        let location = location_with(authority_suffix, "a.parquet");
        let host = format!("{ACCOUNT_HOST}{authority_suffix}");

        let error = storage
            .create_operator(&location)
            .expect_err("the global SAS token must not reach a location with a port");

        assert_eq!(error.kind(), ErrorKind::DataInvalid, "{location:?}");
        let message = error.message();
        assert!(
            message.contains(&format!("adls.sas-token is not used for {host}.")),
            "{message}"
        );
        assert!(
            message.contains("It never goes to a location with a port."),
            "{message}"
        );
        assert!(
            message.contains(&format!(
                "If this token is for {host}, set adls.sas-token.{host} instead."
            )),
            "{message}"
        );
        assert!(!message.contains("global-token"), "{message}");
    }
    let portless = location_with("", "a.parquet");
    let recorder = RequestForwarder::default();
    route_locations(&storage, &operator_cache, &recorder, &[portless.as_str()]);

    stat_each(&storage, &[portless.as_str()]).await;

    assert!(
        recorder.request_lines()[0].contains("sig=global-token"),
        "{:?}",
        recorder.request_lines()
    );
}

const LOCAL_TENANT: &str = "local-tenant";

const LOCAL_BEARER_TOKEN: &str = "local-bearer-token";

fn local_token_response(request_line: &str) -> Option<(&'static str, String)> {
    request_line
        .starts_with(&format!("POST /{LOCAL_TENANT}/oauth2/v2.0/token "))
        .then(|| {
            (
                "application/json",
                format!("{{\"expires_in\":3600,\"access_token\":\"{LOCAL_BEARER_TOKEN}\"}}"),
            )
        })
}

fn account_key_and_local_bearer_props(token_listener: &WireListener) -> Vec<(String, String)> {
    vec![
        prop("adls.account-key", SHARED_KEY),
        prop("adls.tenant-id", LOCAL_TENANT),
        prop("adls.client-id", "local-client"),
        prop("adls.client-secret", "local-client-secret"),
        prop(
            "adls.authority-host",
            format!("http://{}", token_listener.address()),
        ),
    ]
}

fn local_token_request_line() -> String {
    format!("POST /{LOCAL_TENANT}/oauth2/v2.0/token HTTP/1.1")
}

fn is_signed_with_shared_key(head: &str) -> bool {
    head.to_ascii_lowercase()
        .contains("\r\nauthorization: sharedkey myaccount:")
}

fn is_signed_with_local_bearer_token(head: &str) -> bool {
    head.contains(&format!(
        "\r\nauthorization: Bearer {LOCAL_BEARER_TOKEN}\r\n"
    ))
}

#[tokio::test]
async fn test_location_port_keeps_the_shared_key_account_of_its_portless_twin() {
    for (scheme, service, suffix) in [
        (AzureStorageScheme::Abfss, "dfs", "core.windows.net"),
        (AzureStorageScheme::Abfs, "dfs", "core.usgovcloudapi.net"),
        (AzureStorageScheme::Wasbs, "blob", "core.chinacloudapi.cn"),
    ] {
        let port_listener = WireListener::start();
        let decoy = WireListener::start();
        let token_listener = WireListener::start_with(local_token_response);
        let port = port_listener.address().port();
        let (storage, operator_cache) = storage_from_props(
            scheme.clone(),
            &account_key_and_local_bearer_props(&token_listener),
        );
        let location = |authority_suffix: &str, file: &str| {
            format!("{scheme}://myfs@myaccount.{service}.{suffix}{authority_suffix}/{file}")
        };
        let ported = location(&format!(":{port}"), "a.parquet");
        let portless = location("", "b.parquet");
        let empty_port = location(":", "c.parquet");
        let locations = [ported.as_str(), portless.as_str(), empty_port.as_str()];
        let forwarder =
            RequestForwarder::to_listeners_for(&format!("myaccount.dfs.{suffix}"), &decoy);
        route_locations(&storage, &operator_cache, &forwarder, &locations);

        stat_each(&storage, &locations).await;

        assert_eq!(
            port_listener.request_lines(),
            [head_line("a.parquet", None)],
            "{ported:?}"
        );
        assert_eq!(
            decoy.request_lines(),
            [head_line("b.parquet", None), head_line("c.parquet", None)],
            "{portless:?}"
        );
        let heads = forwarder.request_heads();
        assert_eq!(heads.len(), 3, "{heads:?}");
        for head in &heads {
            assert!(is_signed_with_shared_key(head), "{ported:?}: {head}");
        }
        assert_eq!(
            token_listener.request_lines(),
            Vec::<String>::new(),
            "{ported:?}"
        );
    }
}

#[tokio::test]
async fn test_location_port_on_an_unknown_suffix_infers_no_account_as_its_portless_twin() {
    let token_listener = WireListener::start_with(local_token_response);
    let (storage, operator_cache) = storage_from_props(
        AzureStorageScheme::Abfss,
        &account_key_and_local_bearer_props(&token_listener),
    );
    let ported = "abfss://myfs@myaccount.dfs.example.invalid:8443/a.parquet";
    let portless = "abfss://myfs@myaccount.dfs.example.invalid/b.parquet";
    let recorder = RequestForwarder::default();
    route_locations(&storage, &operator_cache, &recorder, &[ported, portless]);

    stat_each(&storage, &[ported, portless]).await;

    assert_eq!(recorder.request_lines(), [
        "HEAD https://myaccount.dfs.example.invalid:8443/myfs/a.parquet?action=getStatus HTTP/1.1",
        "HEAD https://myaccount.dfs.example.invalid/myfs/b.parquet?action=getStatus HTTP/1.1",
    ]);
    for head in recorder.request_heads() {
        assert!(is_signed_with_local_bearer_token(&head), "{head}");
        assert!(!is_signed_with_shared_key(&head), "{head}");
    }
    assert_eq!(token_listener.request_lines(), [
        local_token_request_line(),
        local_token_request_line()
    ]);
}

const PROXY_ENDPOINT: &str = "https://storage-proxy.core.windows.net";

fn configured_endpoint_storage(
    config: AzdlsConfig,
) -> (OpenDalStorage, OperatorCache<AzureStoragePath>) {
    let operator_cache = OperatorCache::default();
    let storage = OpenDalStorage::Azdls {
        configured_scheme: AzureStorageScheme::Abfss,
        config: Arc::new(AzdlsConfig {
            endpoint: Some(PROXY_ENDPOINT.to_string()),
            ..config
        }),
        sas_tokens_by_host: AzureSasTokens::default(),
        operator_cache: operator_cache.clone(),
    };
    (storage, operator_cache)
}

#[tokio::test]
async fn test_global_sas_token_with_a_configured_endpoint_still_reaches_a_location_with_a_port() {
    let (storage, operator_cache) = configured_endpoint_storage(AzdlsConfig {
        account_name: Some("myaccount".to_string()),
        sas_token: Some("sv=2024-01-01&sig=global-token".to_string()),
        ..Default::default()
    });
    let ported = location_with(":8443", "a.parquet");
    let recorder = RequestForwarder::default();
    route_locations(&storage, &operator_cache, &recorder, &[ported.as_str()]);

    stat_each(&storage, &[ported.as_str()]).await;

    assert_eq!(recorder.request_lines(), [format!(
        "HEAD {PROXY_ENDPOINT}/myfs/a.parquet?action=getStatus&sv=2024-01-01&sig=global-token HTTP/1.1"
    )]);
}

#[tokio::test]
async fn test_location_port_leaves_a_configured_endpoint_to_its_own_account_inference() {
    let token_listener = WireListener::start_with(local_token_response);
    let props: HashMap<String, String> = account_key_and_local_bearer_props(&token_listener)
        .into_iter()
        .collect();
    let (storage, operator_cache) =
        configured_endpoint_storage(azdls_config_parse(props).expect("azure properties parse"));
    let ported = location_with(":8443", "a.parquet");
    let recorder = RequestForwarder::default();
    route_locations(&storage, &operator_cache, &recorder, &[ported.as_str()]);

    stat_each(&storage, &[ported.as_str()]).await;

    assert_eq!(recorder.request_lines(), [format!(
        "HEAD {PROXY_ENDPOINT}/myfs/a.parquet?action=getStatus HTTP/1.1"
    )]);
    let head = &recorder.request_heads()[0];
    assert!(is_signed_with_local_bearer_token(head), "{head}");
    assert!(!is_signed_with_shared_key(head), "{head}");
    assert_eq!(token_listener.request_lines(), [local_token_request_line()]);
}

#[test]
fn test_location_port_never_replaces_a_configured_account_name() {
    let path = location_with(":8443", "a.parquet")
        .parse::<AzureStoragePath>()
        .expect("the location parses");
    let config = AzdlsConfig {
        account_name: Some("configuredaccount".to_string()),
        account_key: Some(SHARED_KEY.to_string()),
        ..Default::default()
    };

    let location_config = config_for_location(&config, &AzureSasTokens::default(), &path)
        .expect("the operator config builds");

    assert_eq!(
        location_config.account_name.as_deref(),
        Some("configuredaccount")
    );
}
