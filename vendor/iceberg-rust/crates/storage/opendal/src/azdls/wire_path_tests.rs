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
use std::sync::Arc;

use iceberg::io::Storage;
use opendal::services::AzdlsConfig;

use super::properties::azdls_config_parse;
use super::{
    AzureSasTokens, AzureStoragePath, AzureStorageScheme, azdls_config_build,
    raw_path_after_authority,
};
use crate::utils::wire_test_support::{
    RequestRecorder, StorageMethod, WireListener, assert_every_method_rejects_before_any_request,
    azdls_listing, check_generated_buckets, check_generated_keys,
    check_listed_path_is_rejected_before_it_reaches_the_wire, is_dot_segment_rejection,
    plain_http_client, route_cached_operators,
};
use crate::{OpenDalStorage, OperatorCache};

const ACCOUNT_HOST: &str = "myaccount.dfs.core.windows.net";

const SHARED_KEY: &str = "c2hhcmVkLWtleS1mb3ItdGVzdHM=";

fn shared_key_config() -> AzdlsConfig {
    azdls_config_parse(HashMap::from([
        ("adls.account-name".to_string(), "myaccount".to_string()),
        ("adls.account-key".to_string(), SHARED_KEY.to_string()),
    ]))
    .expect("azure properties parse")
}

fn azdls_storage(
    scheme: AzureStorageScheme,
    config: AzdlsConfig,
) -> (OpenDalStorage, OperatorCache<AzureStoragePath>) {
    let operator_cache = OperatorCache::default();
    let storage = OpenDalStorage::Azdls {
        configured_scheme: scheme,
        config: Arc::new(config),
        sas_tokens_by_host: AzureSasTokens::default(),
        operator_cache: operator_cache.clone(),
    };
    (storage, operator_cache)
}

fn unchecked_relative_path(location: &str) -> String {
    raw_path_after_authority(location, &AzureStorageScheme::Abfss)
        .expect("a generated location has a raw path")
        .to_string()
}

#[tokio::test]
async fn test_azdls_dot_segment_key_is_rejected_before_it_reaches_another_container() {
    let listener = WireListener::start();
    let (storage, operator_cache) = azdls_storage(AzureStorageScheme::Abfs, AzdlsConfig {
        endpoint: Some(format!("http://{ACCOUNT_HOST}")),
        ..shared_key_config()
    });
    storage
        .create_operator(&format!("abfs://myfs@{ACCOUNT_HOST}/a.parquet"))
        .expect("the clean location resolves");
    route_cached_operators(
        &operator_cache,
        &plain_http_client(&[ACCOUNT_HOST], listener.address()),
    );
    let location = format!("abfs://myfs@{ACCOUNT_HOST}/../otherfs/a.parquet");

    let result = storage.metadata(&location).await.map(|_| ());

    let request_lines = listener.request_lines();
    assert!(
        request_lines.is_empty(),
        "the request for {location} left container `myfs`: {request_lines:?}"
    );
    let error = result.expect_err("the dot segment location must fail");
    assert!(is_dot_segment_rejection(&error), "{error}");
    assert!(
        error.message().starts_with(&format!(
            "Location {location} has the dot segment \"..\" in its request path."
        )),
        "{error}"
    );
    let _ = storage
        .metadata(&format!("abfs://myfs@{ACCOUNT_HOST}/a.parquet"))
        .await;
    assert_eq!(listener.request_lines(), [
        "HEAD /myfs/a.parquet?action=getStatus HTTP/1.1"
    ]);
}

fn listing_azdls_storage(listener: &WireListener) -> OpenDalStorage {
    let (storage, operator_cache) = azdls_storage(AzureStorageScheme::Abfs, AzdlsConfig {
        endpoint: Some(format!("http://{ACCOUNT_HOST}")),
        ..shared_key_config()
    });
    storage
        .create_operator(&format!("abfs://myfs@{ACCOUNT_HOST}/warehouse/x.parquet"))
        .expect("the clean location resolves");
    route_cached_operators(
        &operator_cache,
        &plain_http_client(&[ACCOUNT_HOST], listener.address()),
    );
    storage
}

#[tokio::test]
async fn test_azdls_delete_prefix_rejects_a_listed_name_before_it_deletes_in_another_container() {
    let listener = WireListener::start_with(azdls_listing);
    let storage = listing_azdls_storage(&listener);
    check_listed_path_is_rejected_before_it_reaches_the_wire(
        &storage,
        &listener,
        StorageMethod::DeletePrefix,
        &format!("abfs://myfs@{ACCOUNT_HOST}/warehouse"),
        "t",
        &format!(
            "Location abfs://myfs@{ACCOUNT_HOST}/warehouse/t/../../../other/victim.parquet has the dot segment \"..\" in its request path."
        ),
        "DELETE /myfs/warehouse/u/clean.parquet",
    )
    .await;
}

#[tokio::test]
async fn test_azdls_list_rejects_a_listed_name_before_its_stat_reaches_another_container() {
    let listener = WireListener::start_with(azdls_listing);
    let storage = listing_azdls_storage(&listener);
    check_listed_path_is_rejected_before_it_reaches_the_wire(
        &storage,
        &listener,
        StorageMethod::List,
        &format!("abfs://myfs@{ACCOUNT_HOST}/warehouse"),
        "t",
        &format!(
            "Location abfs://myfs@{ACCOUNT_HOST}/warehouse/t/../../../other/victim.parquet has the dot segment \"..\" in its request path."
        ),
        "HEAD /myfs/warehouse/u/clean.parquet?action=getStatus HTTP/1.1",
    )
    .await;
}

#[tokio::test]
async fn test_azdls_every_storage_method_rejects_dot_segments_before_any_request() {
    let (storage, operator_cache) = azdls_storage(AzureStorageScheme::Abfss, shared_key_config());
    let recorder = RequestRecorder::default();
    storage
        .create_operator(&format!("abfss://myfs@{ACCOUNT_HOST}/a.parquet"))
        .expect("the clean location resolves");
    route_cached_operators(&operator_cache, &recorder.client());
    for (location, segment) in [
        (
            format!("abfss://myfs@{ACCOUNT_HOST}/../otherfs/a.parquet"),
            "..",
        ),
        (
            format!("abfss://myfs@{ACCOUNT_HOST}/warehouse/./a.parquet"),
            ".",
        ),
        (format!("abfss://myfs@{ACCOUNT_HOST}/warehouse/.."), ".."),
        (format!("abfss://myfs@{ACCOUNT_HOST}/warehouse/../"), ".."),
        (format!("abfss://myfs@{ACCOUNT_HOST}/a/.. "), ".."),
        (
            format!("abfss://%2e%2e@{ACCOUNT_HOST}/otherfs/a.parquet"),
            "%2e%2e",
        ),
        (format!("abfss://.@{ACCOUNT_HOST}/a.parquet"), "."),
        (
            format!("abfss://..\t@{ACCOUNT_HOST}/otherfs/a.parquet"),
            "..",
        ),
    ] {
        assert_every_method_rejects_before_any_request(&storage, &recorder, &location, segment)
            .await;
    }
}

#[tokio::test]
async fn test_azdls_generated_keys_are_rejected_exactly_when_the_path_changes() {
    let (storage, operator_cache) = azdls_storage(AzureStorageScheme::Abfss, shared_key_config());
    check_generated_keys(
        &storage,
        &operator_cache,
        &format!("abfss://myfs@{ACCOUNT_HOST}"),
        unchecked_relative_path,
    )
    .await;
}

#[tokio::test]
async fn test_azdls_generated_containers_are_rejected_exactly_when_the_path_changes() {
    let config = shared_key_config();
    let rejected = check_generated_buckets(
        || azdls_storage(AzureStorageScheme::Abfss, shared_key_config()),
        |container| format!("abfss://{container}@{ACCOUNT_HOST}/a/b.parquet"),
        |location| {
            let path = location
                .parse::<AzureStoragePath>()
                .expect("a generated location parses");
            (
                azdls_config_build(&config, &AzureSasTokens::default(), &path)
                    .expect("the unchecked operator builds"),
                unchecked_relative_path(location),
            )
        },
    )
    .await;
    assert!(rejected > 0, "no generated container is rejected");
}

#[tokio::test]
async fn test_azdls_delete_prefix_rejects_a_listed_path_outside_its_prefix() {
    let listener = WireListener::start_with(azdls_listing);
    let storage = listing_azdls_storage(&listener);
    check_listed_path_is_rejected_before_it_reaches_the_wire(
        &storage,
        &listener,
        StorageMethod::DeletePrefix,
        &format!("abfs://myfs@{ACCOUNT_HOST}/warehouse"),
        "v",
        &format!(
            "Location abfs://myfs@{ACCOUNT_HOST}/other/secret1.parquet from the listing of \
             abfs://myfs@{ACCOUNT_HOST}/warehouse/v/ is not under that prefix."
        ),
        "DELETE /myfs/warehouse/u/clean.parquet",
    )
    .await;
}

#[tokio::test]
async fn test_azdls_list_rejects_a_listed_path_outside_its_prefix() {
    let listener = WireListener::start_with(azdls_listing);
    let storage = listing_azdls_storage(&listener);
    check_listed_path_is_rejected_before_it_reaches_the_wire(
        &storage,
        &listener,
        StorageMethod::List,
        &format!("abfs://myfs@{ACCOUNT_HOST}/warehouse"),
        "v",
        &format!(
            "Location abfs://myfs@{ACCOUNT_HOST}/other/secret1.parquet from the listing of \
             abfs://myfs@{ACCOUNT_HOST}/warehouse/v/ is not under that prefix."
        ),
        "HEAD /myfs/warehouse/u/clean.parquet?action=getStatus HTTP/1.1",
    )
    .await;
}

#[test]
fn test_azdls_location_errors_show_no_user_info_password_query_value_or_fragment() {
    let (storage, _) = azdls_storage(AzureStorageScheme::Abfs, shared_key_config());
    for (location, message) in [
        (
            format!("abfs://myfs:SECRET1@{ACCOUNT_HOST}/a\nb"),
            format!(
                "AzureStoragePath: Line terminator in path: abfs://myfs:REDACTED@{ACCOUNT_HOST}/a%0Ab"
            ),
        ),
        (
            format!("abfs://:SECRET2@{ACCOUNT_HOST}/x"),
            format!(
                "AzureStoragePath: No container or filesystem name in path: abfs://:REDACTED@{ACCOUNT_HOST}/x"
            ),
        ),
        (
            format!("abfs://myfs:SECRET3@{ACCOUNT_HOST}/../x"),
            format!("Location abfs://myfs:REDACTED@{ACCOUNT_HOST}/../x has the dot segment"),
        ),
        (
            format!("abfs://myfs@{ACCOUNT_HOST}/a\rb?sig=SECRET4"),
            format!(
                "AzureStoragePath: Line terminator in path: abfs://myfs@{ACCOUNT_HOST}/a%0Db?sig=REDACTED"
            ),
        ),
        (
            format!("abfs://myfs@{ACCOUNT_HOST}/../x?sig=SECRET5#SECRET6"),
            format!(
                "Location abfs://myfs@{ACCOUNT_HOST}/../x?sig=REDACTED#REDACTED has the dot segment"
            ),
        ),
        (
            format!("Abfs://myfs:SECRET7@{ACCOUNT_HOST}/x"),
            format!(
                "AzureStoragePath: Path does not start with abfs://: Abfs://myfs:REDACTED@{ACCOUNT_HOST}/x"
            ),
        ),
    ] {
        let error = storage
            .create_operator(&location)
            .expect_err("the location does not resolve");
        let text = format!("{error:?}");
        assert!(!text.contains("SECRET"), "{text}");
        assert!(error.message().starts_with(&message), "{text}");
    }
}

#[test]
fn test_azdls_configured_endpoint_errors_show_no_user_info_password() {
    for (endpoint, message) in [
        (
            format!("http://u:SECRET8@{ACCOUNT_HOST}"),
            format!("Storage::Azdls: Endpoint http://u:REDACTED@{ACCOUNT_HOST} does not use the expected http scheme https."),
        ),
        (
            "https://u:SECRET9@example.com".to_string(),
            "Storage::Azdls: Endpoint suffix core.windows.net used with configured endpoint https://u:REDACTED@example.com.".to_string(),
        ),
    ] {
        let (storage, _) = azdls_storage(AzureStorageScheme::Abfss, AzdlsConfig {
            endpoint: Some(endpoint),
            ..shared_key_config()
        });
        let error = storage
            .create_operator(&format!("abfss://myfs@{ACCOUNT_HOST}/x"))
            .expect_err("the configured endpoint does not match the location");
        let text = format!("{error:?}");
        assert!(!text.contains("SECRET"), "{text}");
        assert_eq!(error.message(), message, "{text}");
    }
}
