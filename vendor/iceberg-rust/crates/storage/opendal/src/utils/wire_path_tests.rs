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

use super::scheme_relative_path;

fn props(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

fn assert_location_errors_show_no_password(storage: &crate::OpenDalStorage, scheme: &str) {
    for (location, rendered) in [
        (
            format!("{scheme}://u:Pass\"Secret@bucket/k.parquet"),
            format!("{scheme}://u:REDACTED@bucket/k.parquet"),
        ),
        (
            format!("{scheme}://u:Pass Secret<>@bucket/k.parquet?sig=Sig Secret#frag Secret"),
            format!("{scheme}://u:REDACTED@bucket/k.parquet?sig=REDACTED#REDACTED"),
        ),
        (
            format!("{scheme}://u:Pa/ssSecret@bucket/k.parquet"),
            format!("{scheme}://u:REDACTED@bucket/k.parquet"),
        ),
        (
            format!("{scheme}://u:PassSecret@bucket/k.parquet"),
            format!("{scheme}://u:REDACTED@bucket/k.parquet"),
        ),
        (
            format!("{scheme}:k.parquet?sig=QuerySecret#FragmentSecret"),
            format!("{scheme}:k.parquet?sig=REDACTED#REDACTED"),
        ),
    ] {
        let error = storage
            .create_operator(&location)
            .expect_err("a location with a user-info password does not resolve");
        let text = format!("{error:?}");
        assert!(!text.contains("Secret"), "{text}");
        assert!(
            error
                .message()
                .starts_with(&format!("Invalid {} url: {rendered}", service_name(scheme))),
            "{text}"
        );
    }
}

fn service_name(scheme: &str) -> &str {
    match scheme {
        "gs" => "gcs",
        other => other,
    }
}

fn unchecked_relative_path(location: &str, schemes: &[&str]) -> String {
    let bucket = url::Url::parse(location)
        .expect("a generated location parses")
        .host_str()
        .expect("a generated location has a bucket")
        .to_string();
    scheme_relative_path(location, schemes, &bucket)
        .expect("a generated location is under its bucket")
        .to_string()
}

#[cfg(feature = "opendal-s3")]
mod s3 {
    use std::sync::Arc;

    use iceberg::io::{
        S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT,
        S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY, Storage,
    };
    use opendal::layers::HttpClientLayer;

    use super::{props, unchecked_relative_path};
    use crate::s3::{S3_SCHEME_ALIASES, s3_config_build, s3_config_parse};
    use crate::utils::wire_test_support::{
        BUCKET_TOKENS, RequestRecorder, STORAGE_METHODS, StorageMethod, WireListener,
        assert_every_method_rejects_before_any_request, check_generated_buckets,
        check_generated_keys, check_listed_path_is_rejected_before_it_reaches_the_wire,
        check_listing_is_rejected_before_it_reaches_the_wire, is_dot_segment_rejection,
        object_store_listing, plain_http_client, replay_on_operator, route_cached_operators,
    };
    use crate::{OpenDalStorage, OperatorCache};

    fn s3_props(extra: &[(&str, &str)]) -> std::collections::HashMap<String, String> {
        let mut pairs = vec![
            (S3_REGION, "us-east-1"),
            (S3_ACCESS_KEY_ID, "test-access-key"),
            (S3_SECRET_ACCESS_KEY, "test-secret-key"),
            (S3_DISABLE_CONFIG_LOAD, "true"),
            (S3_DISABLE_EC2_METADATA, "true"),
        ];
        pairs.extend_from_slice(extra);
        props(&pairs)
    }

    fn s3_storage(extra: &[(&str, &str)]) -> (OpenDalStorage, OperatorCache) {
        let operator_cache = OperatorCache::default();
        let storage = OpenDalStorage::S3 {
            configured_scheme: "s3".to_string(),
            config: Arc::new(s3_config_parse(s3_props(extra)).expect("s3 properties parse")),
            customized_credential_load: None,
            operator_cache: operator_cache.clone(),
        };
        (storage, operator_cache)
    }

    #[tokio::test]
    async fn test_s3_path_style_dot_segment_key_is_rejected_before_it_reaches_another_bucket() {
        let listener = WireListener::start();
        let origin = format!("http://{}", listener.address());
        let (storage, operator_cache) = s3_storage(&[(S3_ENDPOINT, origin.as_str())]);
        storage
            .create_operator(&"s3://bucket/key.parquet")
            .expect("the clean location resolves");
        route_cached_operators(&operator_cache, &plain_http_client(&[], listener.address()));
        let location = "s3://bucket/../otherbucket/key.parquet";

        let result = storage.metadata(location).await.map(|_| ());

        let request_lines = listener.request_lines();
        assert!(
            request_lines.is_empty(),
            "the request for {location} left bucket `bucket`: {request_lines:?}"
        );
        let error = result.expect_err("the dot segment location must fail");
        assert!(is_dot_segment_rejection(&error), "{error}");
        assert!(
            error.message().starts_with(&format!(
                "Location {location} has the dot segment \"..\" in its request path."
            )),
            "{error}"
        );
        let _ = storage.metadata("s3://bucket/key.parquet").await;
        assert_eq!(listener.request_lines(), [
            "HEAD /bucket/key.parquet HTTP/1.1"
        ]);
    }

    fn listing_s3_storage(listener: &WireListener) -> OpenDalStorage {
        let origin = format!("http://{}", listener.address());
        let (storage, operator_cache) = s3_storage(&[(S3_ENDPOINT, origin.as_str())]);
        storage
            .create_operator(&"s3://bucket/warehouse/x.parquet")
            .expect("the clean location resolves");
        route_cached_operators(&operator_cache, &plain_http_client(&[], listener.address()));
        storage
    }

    #[tokio::test]
    async fn test_s3_delete_prefix_rejects_a_listed_key_before_it_deletes_in_another_bucket() {
        let listener = WireListener::start_with(object_store_listing);
        let storage = listing_s3_storage(&listener);
        check_listed_path_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::DeletePrefix,
            "s3://bucket/warehouse",
            "t",
            "Location s3://bucket/warehouse/t/../../../other/victim.parquet has the dot segment \"..\" in its request path.",
            "DELETE /bucket/warehouse/u/clean.parquet HTTP/1.1",
        )
        .await;
    }

    #[tokio::test]
    async fn test_s3_delete_prefix_rejects_a_listed_key_outside_its_prefix() {
        let listener = WireListener::start_with(object_store_listing);
        let storage = listing_s3_storage(&listener);
        check_listed_path_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::DeletePrefix,
            "s3://bucket/warehouse",
            "v",
            "Location s3://bucket/other/secret.parquet from the listing of \
             s3://bucket/warehouse/v/ is not under that prefix.",
            "DELETE /bucket/warehouse/u/clean.parquet HTTP/1.1",
        )
        .await;
    }

    #[tokio::test]
    async fn test_s3_delete_prefix_without_a_trailing_slash_rejects_a_listed_sibling_key() {
        let listener = WireListener::start_with(object_store_listing);
        let storage = listing_s3_storage(&listener);
        check_listing_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::DeletePrefix,
            "s3://bucket/warehouse/w",
            "Location s3://bucket/warehouse/wx/secret.parquet from the listing of \
             s3://bucket/warehouse/w is not under that prefix.",
            "s3://bucket/warehouse/u",
            "DELETE /bucket/warehouse/u/clean.parquet HTTP/1.1",
        )
        .await;
    }

    #[tokio::test]
    async fn test_s3_list_without_a_trailing_slash_rejects_a_listed_sibling_key() {
        let listener = WireListener::start_with(object_store_listing);
        let storage = listing_s3_storage(&listener);
        check_listing_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::List,
            "s3://bucket/warehouse/w",
            "Location s3://bucket/warehouse/wx/secret.parquet from the listing of \
             s3://bucket/warehouse/w is not under that prefix.",
            "s3://bucket/warehouse/u",
            "HEAD /bucket/warehouse/u/clean.parquet HTTP/1.1",
        )
        .await;
    }

    #[tokio::test]
    async fn test_s3_list_rejects_a_listed_key_outside_its_prefix() {
        let listener = WireListener::start_with(object_store_listing);
        let storage = listing_s3_storage(&listener);
        check_listed_path_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::List,
            "s3://bucket/warehouse",
            "v",
            "Location s3://bucket/other/secret.parquet from the listing of \
             s3://bucket/warehouse/v/ is not under that prefix.",
            "HEAD /bucket/warehouse/u/clean.parquet HTTP/1.1",
        )
        .await;
    }

    #[tokio::test]
    async fn test_s3_list_rejects_a_listed_key_before_its_stat_reaches_another_bucket() {
        let listener = WireListener::start_with(object_store_listing);
        let storage = listing_s3_storage(&listener);
        check_listed_path_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::List,
            "s3://bucket/warehouse",
            "t",
            "Location s3://bucket/warehouse/t/../../../other/victim.parquet has the dot segment \"..\" in its request path.",
            "HEAD /bucket/warehouse/u/clean.parquet HTTP/1.1",
        )
        .await;
    }

    #[test]
    fn test_s3_location_errors_show_no_user_info_password_query_value_or_fragment() {
        let (storage, _) = s3_storage(&[]);
        super::assert_location_errors_show_no_password(&storage, "s3");
    }

    #[tokio::test]
    async fn test_s3_every_storage_method_rejects_dot_segments_before_any_request() {
        for path_style in ["true", "false"] {
            let (storage, operator_cache) = s3_storage(&[(S3_PATH_STYLE_ACCESS, path_style)]);
            let recorder = RequestRecorder::default();
            storage
                .create_operator(&"s3://bucket/key.parquet")
                .expect("the clean location resolves");
            route_cached_operators(&operator_cache, &recorder.client());
            for (location, segment) in [
                ("s3://bucket/../otherbucket/key.parquet", ".."),
                ("s3a://bucket/warehouse/./key.parquet", "."),
                ("s3n://bucket/warehouse/..", ".."),
                ("s3://bucket/warehouse/../", ".."),
                ("s3://%2e%2e/otherbucket/key.parquet", "%2e%2e"),
                ("s3://./key.parquet", "."),
            ] {
                assert_every_method_rejects_before_any_request(
                    &storage, &recorder, location, segment,
                )
                .await;
            }
        }
    }

    #[tokio::test]
    async fn test_s3_path_style_generated_keys_are_rejected_exactly_when_the_path_changes() {
        let (storage, operator_cache) = s3_storage(&[(S3_PATH_STYLE_ACCESS, "true")]);
        check_generated_keys(&storage, &operator_cache, "s3://bucket", |location| {
            unchecked_relative_path(location, &S3_SCHEME_ALIASES)
        })
        .await;
    }

    #[tokio::test]
    async fn test_s3_virtual_host_generated_keys_are_rejected_exactly_when_the_path_changes() {
        let (storage, operator_cache) = s3_storage(&[(S3_PATH_STYLE_ACCESS, "false")]);
        check_generated_keys(&storage, &operator_cache, "s3a://bucket", |location| {
            unchecked_relative_path(location, &S3_SCHEME_ALIASES)
        })
        .await;
    }

    #[tokio::test]
    async fn test_s3_path_style_generated_buckets_are_rejected_exactly_when_the_path_changes() {
        let config = s3_config_parse(s3_props(&[(S3_PATH_STYLE_ACCESS, "true")]))
            .expect("s3 properties parse");
        let rejected = check_generated_buckets(
            || s3_storage(&[(S3_PATH_STYLE_ACCESS, "true")]),
            |bucket| format!("s3://{bucket}/a/b.parquet"),
            |location| {
                (
                    s3_config_build(&config, &None, location)
                        .expect("the unchecked operator builds"),
                    unchecked_relative_path(location, &S3_SCHEME_ALIASES),
                )
            },
        )
        .await;
        assert!(rejected > 0, "no generated bucket is rejected");
    }

    #[tokio::test]
    async fn test_s3_virtual_host_dot_segment_buckets_send_no_request_without_the_check() {
        let config = s3_config_parse(s3_props(&[(S3_PATH_STYLE_ACCESS, "false")]))
            .expect("s3 properties parse");
        let (storage, _) = s3_storage(&[(S3_PATH_STYLE_ACCESS, "false")]);
        let mut rejected_tokens = Vec::new();
        for bucket_token in BUCKET_TOKENS {
            let location = format!("s3://{bucket_token}/a/b.parquet");
            let Err(error) = storage.create_operator(&location) else {
                continue;
            };
            if !is_dot_segment_rejection(&error) {
                continue;
            }
            rejected_tokens.push(bucket_token);
            let Ok(operator) = s3_config_build(&config, &None, &location) else {
                continue;
            };
            let recorder = RequestRecorder::default();
            let operator = operator.layer(HttpClientLayer::new(recorder.client()));
            for method in STORAGE_METHODS {
                let _ = replay_on_operator(&operator, method, "a/b.parquet").await;
            }
            let requests = recorder.take();
            assert!(
                requests.is_empty(),
                "{location:?} sends {requests:?} without the check"
            );
        }
        assert_eq!(rejected_tokens, [
            ".", "..", "%2e", "%2E", ".%2e", "%2e.", "%2e%2e", "%2E%2e"
        ]);
    }
}

#[cfg(feature = "opendal-gcs")]
mod gcs {
    use std::sync::Arc;

    use iceberg::io::{
        GCS_DISABLE_CONFIG_LOAD, GCS_DISABLE_VM_METADATA, GCS_NO_AUTH, GCS_SERVICE_PATH, Storage,
    };

    use super::{props, unchecked_relative_path};
    use crate::gcs::{gcs_config_build, gcs_config_parse};
    use crate::utils::wire_test_support::{
        RequestRecorder, StorageMethod, WireListener,
        assert_every_method_rejects_before_any_request, call_storage_method,
        check_generated_buckets, check_generated_keys,
        check_listed_path_is_rejected_before_it_reaches_the_wire, gcs_listing,
        is_dot_segment_rejection, plain_http_client, route_cached_operators,
    };
    use crate::{OpenDalStorage, OperatorCache};

    fn gcs_props(extra: &[(&str, &str)]) -> std::collections::HashMap<String, String> {
        let mut pairs = vec![
            (GCS_NO_AUTH, "true"),
            (GCS_DISABLE_CONFIG_LOAD, "true"),
            (GCS_DISABLE_VM_METADATA, "true"),
        ];
        pairs.extend_from_slice(extra);
        props(&pairs)
    }

    fn gcs_storage(extra: &[(&str, &str)]) -> (OpenDalStorage, OperatorCache) {
        let operator_cache = OperatorCache::default();
        let storage = OpenDalStorage::Gcs {
            config: Arc::new(gcs_config_parse(gcs_props(extra)).expect("gcs properties parse")),
            operator_cache: operator_cache.clone(),
        };
        (storage, operator_cache)
    }

    #[tokio::test]
    async fn test_gcs_dot_segment_key_is_rejected_before_a_multipart_upload_reaches_another_bucket()
    {
        let listener = WireListener::start();
        let origin = format!("http://{}", listener.address());
        let (storage, operator_cache) = gcs_storage(&[(GCS_SERVICE_PATH, origin.as_str())]);
        storage
            .create_operator(&"gs://bucket/key.parquet")
            .expect("the clean location resolves");
        route_cached_operators(&operator_cache, &plain_http_client(&[], listener.address()));
        let location = "gs://bucket/../otherbucket/key.parquet";

        let result = call_storage_method(&storage, StorageMethod::MultipartWriter, location).await;

        let request_lines = listener.request_lines();
        assert!(
            request_lines.is_empty(),
            "the upload for {location} left bucket `bucket`: {request_lines:?}"
        );
        let error = result.expect_err("the dot segment location must fail");
        assert!(is_dot_segment_rejection(&error), "{error}");
        let _ = call_storage_method(
            &storage,
            StorageMethod::MultipartWriter,
            "gs://bucket/key.parquet",
        )
        .await;
        assert_eq!(listener.request_lines(), [
            "POST /bucket/key.parquet?uploads HTTP/1.1"
        ]);
    }

    fn listing_gcs_storage(listener: &WireListener) -> OpenDalStorage {
        let origin = format!("http://{}", listener.address());
        let (storage, operator_cache) = gcs_storage(&[(GCS_SERVICE_PATH, origin.as_str())]);
        storage
            .create_operator(&"gs://bucket/warehouse/x.parquet")
            .expect("the clean location resolves");
        route_cached_operators(&operator_cache, &plain_http_client(&[], listener.address()));
        storage
    }

    #[tokio::test]
    async fn test_gcs_delete_prefix_rejects_a_listed_dot_segment_key_although_gcs_encodes_it() {
        let listener = WireListener::start_with(gcs_listing);
        let storage = listing_gcs_storage(&listener);
        check_listed_path_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::DeletePrefix,
            "gs://bucket/warehouse",
            "t",
            "Location gs://bucket/warehouse/t/../../../other/victim.parquet has the dot segment \
             \"..\" in its request path.",
            "DELETE /storage/v1/b/bucket/o/warehouse%2Fu%2Fclean.parquet HTTP/1.1",
        )
        .await;
    }

    #[tokio::test]
    async fn test_gcs_list_rejects_a_listed_dot_segment_key_although_gcs_encodes_it() {
        let listener = WireListener::start_with(gcs_listing);
        let storage = listing_gcs_storage(&listener);
        check_listed_path_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::List,
            "gs://bucket/warehouse",
            "t",
            "Location gs://bucket/warehouse/t/../../../other/victim.parquet has the dot segment \
             \"..\" in its request path.",
            "GET /storage/v1/b/bucket/o/warehouse%2Fu%2Fclean.parquet HTTP/1.1",
        )
        .await;
    }

    #[test]
    fn test_gcs_location_errors_show_no_user_info_password_query_value_or_fragment() {
        let (storage, _) = gcs_storage(&[]);
        super::assert_location_errors_show_no_password(&storage, "gs");
    }

    #[tokio::test]
    async fn test_gcs_every_storage_method_rejects_dot_segments_before_any_request() {
        let (storage, operator_cache) = gcs_storage(&[]);
        let recorder = RequestRecorder::default();
        storage
            .create_operator(&"gs://bucket/key.parquet")
            .expect("the clean location resolves");
        route_cached_operators(&operator_cache, &recorder.client());
        for (location, segment) in [
            ("gs://bucket/../otherbucket/key.parquet", ".."),
            ("gs://bucket/warehouse/./key.parquet", "."),
            ("gs://bucket/..", ".."),
            ("gs://%2E/key.parquet", "%2E"),
            ("gs://.%2e/key.parquet", ".%2e"),
        ] {
            assert_every_method_rejects_before_any_request(&storage, &recorder, location, segment)
                .await;
        }
    }

    #[tokio::test]
    async fn test_gcs_generated_keys_are_rejected_exactly_when_the_path_changes() {
        let (storage, operator_cache) = gcs_storage(&[]);
        check_generated_keys(&storage, &operator_cache, "gs://bucket", |location| {
            unchecked_relative_path(location, &["gs"])
        })
        .await;
    }

    #[tokio::test]
    async fn test_gcs_generated_buckets_are_rejected_exactly_when_the_path_changes() {
        let config = gcs_config_parse(gcs_props(&[])).expect("gcs properties parse");
        let rejected = check_generated_buckets(
            || gcs_storage(&[]),
            |bucket| format!("gs://{bucket}/a/b.parquet"),
            |location| {
                (
                    gcs_config_build(&config, location).expect("the unchecked operator builds"),
                    unchecked_relative_path(location, &["gs"]),
                )
            },
        )
        .await;
        assert!(rejected > 0, "no generated bucket is rejected");
    }

    #[tokio::test]
    async fn test_gcs_directory_location_with_a_dot_segment_is_listed_unchanged() {
        let (storage, operator_cache) = gcs_storage(&[]);
        let recorder = RequestRecorder::default();
        storage
            .create_operator(&"gs://bucket/key.parquet")
            .expect("the clean location resolves");
        route_cached_operators(&operator_cache, &recorder.client());
        let location = "gs://bucket/warehouse/../";

        let listed = storage.list(location).await;

        assert!(
            !listed.as_ref().is_err_and(is_dot_segment_rejection),
            "{listed:?}"
        );
        let requests = recorder.take();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert_eq!(requests[0].built_path, "/storage/v1/b/bucket/o");
        assert_eq!(requests[0].wire_path(), "/storage/v1/b/bucket/o");
        assert!(
            requests[0].uri.contains("prefix=warehouse%2F..%2F"),
            "{requests:?}"
        );
    }
}

#[cfg(feature = "opendal-oss")]
mod oss {
    use std::sync::Arc;

    use iceberg::io::{OSS_ACCESS_KEY_ID, OSS_ACCESS_KEY_SECRET, OSS_ENDPOINT, Storage};

    use super::{props, unchecked_relative_path};
    use crate::oss::{oss_config_build, oss_config_parse};
    use crate::utils::wire_test_support::{
        RequestRecorder, StorageMethod, WireListener,
        assert_every_method_rejects_before_any_request, check_generated_buckets,
        check_generated_keys, check_listed_path_is_rejected_before_it_reaches_the_wire,
        is_dot_segment_rejection, object_store_listing, plain_http_client, route_cached_operators,
    };
    use crate::{OpenDalStorage, OperatorCache};

    const OSS_ENDPOINT_URL: &str = "https://oss-cn-hangzhou.aliyuncs.com";

    fn oss_props(endpoint: &str) -> std::collections::HashMap<String, String> {
        props(&[
            (OSS_ENDPOINT, endpoint),
            (OSS_ACCESS_KEY_ID, "test-access-key"),
            (OSS_ACCESS_KEY_SECRET, "test-secret-key"),
        ])
    }

    fn oss_storage(endpoint: &str) -> (OpenDalStorage, OperatorCache) {
        let operator_cache = OperatorCache::default();
        let storage = OpenDalStorage::Oss {
            config: Arc::new(oss_config_parse(oss_props(endpoint)).expect("oss properties parse")),
            operator_cache: operator_cache.clone(),
        };
        (storage, operator_cache)
    }

    #[tokio::test]
    async fn test_oss_dot_segment_key_is_rejected_before_it_leaves_its_prefix() {
        let listener = WireListener::start();
        let (storage, operator_cache) = oss_storage("http://oss.test");
        storage
            .create_operator(&"oss://bucket/key.parquet")
            .expect("the clean location resolves");
        route_cached_operators(
            &operator_cache,
            &plain_http_client(&["bucket.oss.test"], listener.address()),
        );
        let location = "oss://bucket/warehouse/../secret/key.parquet";

        let result = storage.metadata(location).await.map(|_| ());

        let request_lines = listener.request_lines();
        assert!(
            request_lines.is_empty(),
            "the request for {location} left prefix `warehouse/`: {request_lines:?}"
        );
        let error = result.expect_err("the dot segment location must fail");
        assert!(is_dot_segment_rejection(&error), "{error}");
        let _ = storage.metadata("oss://bucket/key.parquet").await;
        assert_eq!(listener.request_lines(), ["HEAD /key.parquet HTTP/1.1"]);
    }

    fn listing_oss_storage(listener: &WireListener) -> OpenDalStorage {
        let (storage, operator_cache) = oss_storage("http://oss.test");
        storage
            .create_operator(&"oss://bucket/warehouse/x.parquet")
            .expect("the clean location resolves");
        route_cached_operators(
            &operator_cache,
            &plain_http_client(&["bucket.oss.test"], listener.address()),
        );
        storage
    }

    #[tokio::test]
    async fn test_oss_delete_prefix_rejects_a_listed_key_before_it_deletes_outside_its_prefix() {
        let listener = WireListener::start_with(object_store_listing);
        let storage = listing_oss_storage(&listener);
        check_listed_path_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::DeletePrefix,
            "oss://bucket/warehouse",
            "t",
            "Location oss://bucket/warehouse/t/../../../other/victim.parquet has the dot segment \"..\" in its request path.",
            "DELETE /warehouse/u/clean.parquet HTTP/1.1",
        )
        .await;
    }

    #[tokio::test]
    async fn test_oss_list_rejects_a_listed_key_before_its_stat_leaves_its_prefix() {
        let listener = WireListener::start_with(object_store_listing);
        let storage = listing_oss_storage(&listener);
        check_listed_path_is_rejected_before_it_reaches_the_wire(
            &storage,
            &listener,
            StorageMethod::List,
            "oss://bucket/warehouse",
            "t",
            "Location oss://bucket/warehouse/t/../../../other/victim.parquet has the dot segment \"..\" in its request path.",
            "HEAD /warehouse/u/clean.parquet HTTP/1.1",
        )
        .await;
    }

    #[test]
    fn test_oss_location_errors_show_no_user_info_password_query_value_or_fragment() {
        let (storage, _) = oss_storage(OSS_ENDPOINT_URL);
        super::assert_location_errors_show_no_password(&storage, "oss");
    }

    #[tokio::test]
    async fn test_oss_every_storage_method_rejects_dot_segments_before_any_request() {
        let (storage, operator_cache) = oss_storage(OSS_ENDPOINT_URL);
        let recorder = RequestRecorder::default();
        storage
            .create_operator(&"oss://bucket/key.parquet")
            .expect("the clean location resolves");
        route_cached_operators(&operator_cache, &recorder.client());
        for (location, segment) in [
            ("oss://bucket/warehouse/../secret/key.parquet", ".."),
            ("oss://bucket/./key.parquet", "."),
            ("oss://bucket/warehouse/../", ".."),
        ] {
            assert_every_method_rejects_before_any_request(&storage, &recorder, location, segment)
                .await;
        }
    }

    #[tokio::test]
    async fn test_oss_generated_keys_are_rejected_exactly_when_the_path_changes() {
        let (storage, operator_cache) = oss_storage(OSS_ENDPOINT_URL);
        check_generated_keys(&storage, &operator_cache, "oss://bucket", |location| {
            unchecked_relative_path(location, &["oss"])
        })
        .await;
    }

    #[tokio::test]
    async fn test_oss_generated_buckets_are_never_rejected_because_the_bucket_is_in_the_host() {
        let config = oss_config_parse(oss_props(OSS_ENDPOINT_URL)).expect("oss properties parse");
        let rejected = check_generated_buckets(
            || oss_storage(OSS_ENDPOINT_URL),
            |bucket| format!("oss://{bucket}/a/b.parquet"),
            |location| {
                (
                    oss_config_build(&config, location).expect("the unchecked operator builds"),
                    unchecked_relative_path(location, &["oss"]),
                )
            },
        )
        .await;
        assert_eq!(rejected, 0, "an OSS bucket is in the host, not the path");
    }
}
