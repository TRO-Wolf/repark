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

use super::*;

/// U2-P9: `resolve_namespace_location` over every key shape.
#[test]
fn resolve_namespace_location_covers_all_key_shapes() {
    // Legacy RePark shape: only `location`.
    let location_only = HashMap::from([("location".to_string(), "/wh/a".to_string())]);
    assert_eq!(resolve_namespace_location(&location_only), Some("/wh/a"));

    // Pre-existing real-Glue-DB shape (fork read direction): only `location_uri`.
    let location_uri_only =
        HashMap::from([("location_uri".to_string(), "/wh/glue_db".to_string())]);
    assert_eq!(
        resolve_namespace_location(&location_uri_only),
        Some("/wh/glue_db"),
        "a location_uri-only namespace (a pre-existing Glue database) must resolve — \
             the audit BUG-001 failing case"
    );

    // Both set, different: `location` (the Java-canonical key) wins, deterministically.
    let both_different = HashMap::from([
        ("location".to_string(), "/wh/primary".to_string()),
        ("location_uri".to_string(), "/wh/other".to_string()),
    ]);
    assert_eq!(
        resolve_namespace_location(&both_different),
        Some("/wh/primary"),
        "with both keys set, `location` must win (documented precedence, never iteration order)"
    );

    // Neither key: no location to resolve (the N5 fail-loud class upstream).
    let neither = HashMap::from([("comment".to_string(), "no location here".to_string())]);
    assert_eq!(resolve_namespace_location(&neither), None);
}

/// U2-P9: `mirror_namespace_location_keys` is unidirectional and non-clobbering.
#[test]
fn mirror_namespace_location_keys_is_unidirectional_and_non_clobbering() {
    // `location` only → the twin is added (the U2 dual-write).
    let mut location_only = HashMap::from([("location".to_string(), "/wh/a".to_string())]);
    mirror_namespace_location_keys(&mut location_only);
    assert_eq!(
        location_only,
        HashMap::from([
            ("location".to_string(), "/wh/a".to_string()),
            ("location_uri".to_string(), "/wh/a".to_string()),
        ]),
        "a `location`-bearing map must gain an equal `location_uri` (and nothing else)"
    );

    // `location_uri` only → untouched (unidirectional; no synthesized `location`).
    let mut location_uri_only =
        HashMap::from([("location_uri".to_string(), "/wh/glue_db".to_string())]);
    mirror_namespace_location_keys(&mut location_uri_only);
    assert_eq!(
        location_uri_only,
        HashMap::from([("location_uri".to_string(), "/wh/glue_db".to_string())]),
        "an explicit location_uri-only map must stay single-key (unidirectional mirror)"
    );

    // Both set (different) → untouched (never clobber explicit input).
    let mut both = HashMap::from([
        ("location".to_string(), "/wh/primary".to_string()),
        ("location_uri".to_string(), "/wh/other".to_string()),
    ]);
    let expected = both.clone();
    mirror_namespace_location_keys(&mut both);
    assert_eq!(
        both, expected,
        "explicitly-set keys must never be overwritten by the mirror"
    );

    // Location-less → stays exactly as given (no key invention).
    let mut no_location = HashMap::from([("comment".to_string(), "hi".to_string())]);
    mirror_namespace_location_keys(&mut no_location);
    assert_eq!(
        no_location,
        HashMap::from([("comment".to_string(), "hi".to_string())])
    );
    let mut empty: HashMap<String, String> = HashMap::new();
    mirror_namespace_location_keys(&mut empty);
    assert!(
        empty.is_empty(),
        "a property-less namespace must stay property-less"
    );
}

#[test]
fn classify_s3_scheme_selects_object_store() {
    assert_eq!(
        classify_location_backend("s3://example-team-bucket/warehouse/ns/t").unwrap(),
        LocationBackend::ObjectStoreS3 {
            configured_scheme: "s3".to_string()
        }
    );
}

/// `s3a://` (the Spark/Hadoop scheme) also selects S3, preserving `s3a` as the configured scheme.
#[test]
fn classify_s3a_scheme_selects_object_store() {
    assert_eq!(
        classify_location_backend("s3a://example-team-bucket/warehouse/ns/t").unwrap(),
        LocationBackend::ObjectStoreS3 {
            configured_scheme: "s3a".to_string()
        }
    );
}

/// `file://` selects the native local-filesystem backend.
#[test]
fn classify_file_scheme_selects_local_fs() {
    assert_eq!(
        classify_location_backend("file:///tmp/warehouse/ns/t").unwrap(),
        LocationBackend::LocalFs
    );
}

/// A bare absolute path (no `scheme://`) is the offline/local warehouse → local filesystem.
#[test]
fn classify_bare_path_selects_local_fs() {
    assert_eq!(
        classify_location_backend("/var/lib/repark/warehouse/ns/t").unwrap(),
        LocationBackend::LocalFs
    );
}

/// F-WG3C-1: a `:` after the first `/` on an absolute path stays `LocalFs`, not a mistyped scheme.
#[test]
fn classify_absolute_path_with_colon_after_slash_stays_local_fs() {
    assert_eq!(
        classify_location_backend("/data/ns:v2/t").unwrap(),
        LocationBackend::LocalFs
    );
    // The helper itself must also treat colon-after-slash as legal (not before-slash mistype).
    assert!(
        !has_colon_before_first_slash("/data/ns:v2/t"),
        "a `:` after the first `/` is a path character, not a mistyped scheme"
    );
}

/// An unsupported scheme fails loud.
#[test]
fn classify_unknown_scheme_fails_loud() {
    let error = classify_location_backend("gs://some-bucket/warehouse")
        .expect_err("an unsupported scheme must be a loud error, never a silent fallback");
    let message = error.to_string();
    assert!(
        message.contains("gs"),
        "error must name the scheme, got: {message}"
    );
    assert!(
        message.contains("s3://"),
        "error must name the supported set, got: {message}"
    );
}

/// F-BR-3: `s3:/bucket/wh`.
#[test]
fn classify_single_slash_s3_scheme_fails_loud() {
    let error = classify_location_backend("s3:/bucket/wh")
        .expect_err("a single-slash `s3:/` scheme typo must be a loud error, never LocalFs");
    let message = error.to_string();
    assert!(
        message.contains("s3:/bucket/wh"),
        "error must name the offending location, got: {message}"
    );
    assert!(
        message.contains("mistyped"),
        "error must flag the mistyped scheme (did you mean `scheme://`), got: {message}"
    );
}

/// F-BR-3: `s3a:/x` (single-slash `s3a`) is the same mistyped-scheme boundary cell — loud error.
#[test]
fn classify_single_slash_s3a_scheme_fails_loud() {
    let error = classify_location_backend("s3a:/x")
        .expect_err("a single-slash `s3a:/` scheme typo must be a loud error, never LocalFs");
    let message = error.to_string();
    assert!(
        message.contains("s3a:/x"),
        "error must name the offending location, got: {message}"
    );
    assert!(
        message.contains("mistyped"),
        "error must flag the mistyped scheme, got: {message}"
    );
}

/// F-BR-3: a relative warehouse path fails loud instead of silently using the process CWD.
#[test]
fn classify_relative_path_fails_loud() {
    let error = classify_location_backend("relative/path")
        .expect_err("a relative bare path must be a loud error, never LocalFs");
    let message = error.to_string();
    assert!(
        message.contains("relative/path"),
        "error must name the offending location, got: {message}"
    );
    assert!(
        message.contains("absolute"),
        "error must require an absolute path, got: {message}"
    );
}

/// F-BR-3: the empty string is not an absolute path.
#[test]
fn classify_empty_location_fails_loud() {
    let error = classify_location_backend("")
        .expect_err("an empty location must be a loud error, never LocalFs");
    let message = error.to_string();
    assert!(
        message.contains("absolute"),
        "error must require an absolute path, got: {message}"
    );
    assert!(
        message.contains("s3://"),
        "error must name the supported location forms, got: {message}"
    );
}
