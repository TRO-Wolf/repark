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

use std::sync::Arc;

use iceberg::ErrorKind;
use opendal::Operator;
use opendal::services::AzdlsConfig;

use super::{AzureSasTokens, AzureStoragePath, AzureStorageScheme};
use crate::{OpenDalStorage, OperatorCache};

fn path_endpoint_storage(
    account_name: Option<&str>,
) -> (OpenDalStorage, OperatorCache<AzureStoragePath>) {
    let operator_cache = OperatorCache::default();
    let storage = OpenDalStorage::Azdls {
        configured_scheme: AzureStorageScheme::Abfss,
        config: Arc::new(AzdlsConfig {
            account_name: account_name.map(str::to_string),
            ..Default::default()
        }),
        sas_tokens_by_host: AzureSasTokens::default(),
        operator_cache: operator_cache.clone(),
    };
    (storage, operator_cache)
}

fn cached_operator_count(operator_cache: &OperatorCache<AzureStoragePath>) -> usize {
    operator_cache
        .inner
        .lock()
        .expect("operator cache lock is not poisoned")
        .len()
}

fn operator_and_endpoint(storage: &OpenDalStorage, location: &str) -> (Operator, String) {
    let (operator, _) = storage
        .create_operator(&location)
        .unwrap_or_else(|e| panic!("resolve {location:?}: {e}"));
    let debug = format!("{operator:?}");
    let endpoint = debug
        .split_once("endpoint: \"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(endpoint, _)| endpoint.to_string())
        .unwrap_or_else(|| panic!("no endpoint in operator debug: {debug}"));
    (operator, endpoint)
}

#[test]
fn test_azdls_operator_cache_separates_accounts_in_same_filesystem() {
    let (storage, operator_cache) = path_endpoint_storage(None);

    let (operator_a, endpoint_a) = operator_and_endpoint(
        &storage,
        "abfss://myfs@accounta.dfs.core.windows.net/a.parquet",
    );
    let (operator_b, endpoint_b) = operator_and_endpoint(
        &storage,
        "abfss://myfs@accountb.dfs.core.windows.net/b.parquet",
    );

    assert_eq!(endpoint_a, "https://accounta.dfs.core.windows.net");
    assert_eq!(endpoint_b, "https://accountb.dfs.core.windows.net");
    assert!(!Arc::ptr_eq(operator_a.inner(), operator_b.inner()));
    assert_eq!(cached_operator_count(&operator_cache), 2);
}

#[test]
fn test_azdls_operator_cache_separates_endpoint_suffixes_for_one_account() {
    let (storage, operator_cache) = path_endpoint_storage(Some("myaccount"));

    let (operator_public, endpoint_public) = operator_and_endpoint(
        &storage,
        "abfss://myfs@myaccount.dfs.core.windows.net/a.parquet",
    );
    let (operator_china, endpoint_china) = operator_and_endpoint(
        &storage,
        "abfss://myfs@myaccount.dfs.core.chinacloudapi.cn/b.parquet",
    );

    assert_eq!(endpoint_public, "https://myaccount.dfs.core.windows.net");
    assert_eq!(
        endpoint_china,
        "https://myaccount.dfs.core.chinacloudapi.cn"
    );
    assert!(!Arc::ptr_eq(
        operator_public.inner(),
        operator_china.inner()
    ));
    assert_eq!(cached_operator_count(&operator_cache), 2);
}

#[test]
fn test_azdls_operator_cache_separates_endpoint_suffixes_without_configured_account() {
    let (storage, operator_cache) = path_endpoint_storage(None);

    let (operator_public, endpoint_public) = operator_and_endpoint(
        &storage,
        "abfss://myfs@myaccount.dfs.core.windows.net/a.parquet",
    );
    let (operator_china, endpoint_china) = operator_and_endpoint(
        &storage,
        "abfss://myfs@myaccount.dfs.core.chinacloudapi.cn/b.parquet",
    );

    assert_eq!(endpoint_public, "https://myaccount.dfs.core.windows.net");
    assert_eq!(
        endpoint_china,
        "https://myaccount.dfs.core.chinacloudapi.cn"
    );
    assert!(!Arc::ptr_eq(
        operator_public.inner(),
        operator_china.inner()
    ));
    assert_eq!(cached_operator_count(&operator_cache), 2);
}

#[test]
fn test_azdls_operator_cache_never_serves_a_location_with_another_scheme() {
    let (storage, operator_cache) = path_endpoint_storage(None);
    operator_and_endpoint(
        &storage,
        "abfss://myfs@myaccount.dfs.core.windows.net/a.parquet",
    );

    let error = storage
        .create_operator(&"abfs://myfs@myaccount.dfs.core.windows.net/a.parquet")
        .expect_err("abfs location on an abfss storage must not resolve");

    assert_eq!(error.kind(), ErrorKind::DataInvalid);
    assert!(error.message().contains("Scheme mismatch"), "{error}");
    assert_eq!(cached_operator_count(&operator_cache), 1);
}

#[test]
fn test_azdls_operator_cache_reuses_operator_for_same_location_tuple() {
    let (storage, operator_cache) = path_endpoint_storage(None);

    let (operator_first, endpoint_first) = operator_and_endpoint(
        &storage,
        "abfss://myfs@myaccount.dfs.core.windows.net/dir/a.parquet",
    );
    let (operator_again, endpoint_again) = operator_and_endpoint(
        &storage,
        "abfss://myfs@myaccount.dfs.core.windows.net/other/b.parquet?x#y",
    );
    let (operator_root, _) =
        operator_and_endpoint(&storage, "abfss://myfs@myaccount.dfs.core.windows.net");

    assert_eq!(endpoint_first, "https://myaccount.dfs.core.windows.net");
    assert_eq!(endpoint_again, endpoint_first);
    assert!(Arc::ptr_eq(operator_first.inner(), operator_again.inner()));
    assert!(Arc::ptr_eq(operator_first.inner(), operator_root.inner()));
    assert_eq!(cached_operator_count(&operator_cache), 1);
}

fn storage_with_endpoint(scheme: AzureStorageScheme, endpoint: &str) -> OpenDalStorage {
    OpenDalStorage::Azdls {
        configured_scheme: scheme,
        config: Arc::new(AzdlsConfig {
            endpoint: Some(endpoint.to_string()),
            ..Default::default()
        }),
        sas_tokens_by_host: AzureSasTokens::default(),
        operator_cache: OperatorCache::default(),
    }
}

#[test]
fn test_azdls_tls_scheme_refuses_a_configured_plain_http_endpoint() {
    for (scheme, location) in [
        (
            AzureStorageScheme::Abfss,
            "abfss://myfs@myaccount.dfs.core.windows.net/a",
        ),
        (
            AzureStorageScheme::Wasbs,
            "wasbs://myfs@myaccount.blob.core.windows.net/a",
        ),
    ] {
        let storage = storage_with_endpoint(scheme, "http://storage-proxy.core.windows.net");

        let error = storage
            .create_operator(&location)
            .expect_err("a TLS scheme must not use a plain http endpoint");

        assert_eq!(error.kind(), ErrorKind::DataInvalid, "{location:?}");
        assert!(
            error
                .message()
                .contains("does not use the expected http scheme https"),
            "{location:?}: {error}"
        );
    }
}

#[test]
fn test_azdls_configured_endpoint_is_used_as_configured_for_every_scheme() {
    let plain = "http://storage-proxy.core.windows.net";
    let tls = "https://storage-proxy.core.windows.net";
    for (scheme, location, endpoint) in [
        (
            AzureStorageScheme::Abfss,
            "abfss://myfs@myaccount.dfs.core.windows.net/a",
            tls,
        ),
        (
            AzureStorageScheme::Wasbs,
            "wasbs://myfs@myaccount.blob.core.windows.net/a",
            tls,
        ),
        (
            AzureStorageScheme::Abfs,
            "abfs://myfs@myaccount.dfs.core.windows.net/a",
            plain,
        ),
        (
            AzureStorageScheme::Abfs,
            "abfs://myfs@myaccount.dfs.core.windows.net/a",
            tls,
        ),
        (
            AzureStorageScheme::Wasb,
            "wasb://myfs@myaccount.blob.core.windows.net/a",
            plain,
        ),
        (
            AzureStorageScheme::Wasb,
            "wasb://myfs@myaccount.blob.core.windows.net/a",
            tls,
        ),
    ] {
        let storage = storage_with_endpoint(scheme, endpoint);

        let (_, operator_endpoint) = operator_and_endpoint(&storage, location);

        assert_eq!(operator_endpoint, endpoint, "{location:?}");
    }
}
