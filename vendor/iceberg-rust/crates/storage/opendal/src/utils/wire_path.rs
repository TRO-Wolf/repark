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

use iceberg::{Error, ErrorKind, Result};

use super::redact::redacted_location;
#[cfg(any(
    feature = "opendal-s3",
    feature = "opendal-gcs",
    feature = "opendal-oss"
))]
use super::scheme_relative_path;
use crate::OpenDalStorage;

#[derive(Clone, Copy, Debug)]
pub(crate) enum HttpBackend {
    #[cfg(feature = "opendal-azdls")]
    Azdls,
    #[cfg(feature = "opendal-s3")]
    S3,
    #[cfg(feature = "opendal-gcs")]
    Gcs,
    #[cfg(feature = "opendal-oss")]
    Oss,
}

impl HttpBackend {
    fn is_bucket_in_path(self) -> bool {
        match self {
            #[cfg(feature = "opendal-azdls")]
            HttpBackend::Azdls => true,
            #[cfg(feature = "opendal-s3")]
            HttpBackend::S3 => true,
            #[cfg(feature = "opendal-gcs")]
            HttpBackend::Gcs => true,
            #[cfg(feature = "opendal-oss")]
            HttpBackend::Oss => false,
        }
    }

    fn is_directory_key_in_path(self) -> bool {
        match self {
            #[cfg(feature = "opendal-azdls")]
            HttpBackend::Azdls => true,
            #[cfg(feature = "opendal-s3")]
            HttpBackend::S3 => true,
            #[cfg(feature = "opendal-gcs")]
            HttpBackend::Gcs => false,
            #[cfg(feature = "opendal-oss")]
            HttpBackend::Oss => true,
        }
    }
}

const URL_DOT_SEGMENTS: [&str; 6] = [".", "%2e", "..", ".%2e", "%2e.", "%2e%2e"];

const KEY_DOT_SEGMENTS: [&str; 2] = [".", ".."];

fn is_url_dot_segment(segment: &str) -> bool {
    URL_DOT_SEGMENTS
        .iter()
        .any(|dot_segment| segment.eq_ignore_ascii_case(dot_segment))
}

fn key_dot_segment(backend: HttpBackend, relative_path: &str) -> Option<String> {
    let normalized_key = opendal::raw::normalize_path(relative_path);
    if !backend.is_directory_key_in_path() && normalized_key.ends_with('/') {
        return None;
    }
    normalized_key
        .split('/')
        .find(|segment| KEY_DOT_SEGMENTS.contains(segment))
        .map(str::to_string)
}

fn dot_segment_error(location: &str, segment: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Location {} has the dot segment {segment:?} in its request path. The HTTP client \
             resolves dot segments, so the request goes to a different path.",
            redacted_location(location)
        ),
    )
}

fn reject_key_dot_segments(
    backend: HttpBackend,
    location: &str,
    relative_path: &str,
) -> Result<()> {
    match key_dot_segment(backend, relative_path) {
        Some(segment) => Err(dot_segment_error(location, &segment)),
        None => Ok(()),
    }
}

pub(crate) fn reject_dot_segments(
    backend: HttpBackend,
    location: &str,
    bucket: &str,
    relative_path: &str,
) -> Result<()> {
    if backend.is_bucket_in_path() && is_url_dot_segment(bucket) {
        return Err(dot_segment_error(location, bucket));
    }
    reject_key_dot_segments(backend, location, relative_path)
}

pub(crate) fn reject_listed_dot_segments(
    storage: &OpenDalStorage,
    listed_location: &str,
    listed_path: &str,
) -> Result<()> {
    let backend = match storage {
        #[cfg(feature = "opendal-azdls")]
        OpenDalStorage::Azdls { .. } => HttpBackend::Azdls,
        #[cfg(feature = "opendal-s3")]
        OpenDalStorage::S3 { .. } => HttpBackend::S3,
        #[cfg(feature = "opendal-gcs")]
        OpenDalStorage::Gcs { .. } => HttpBackend::Gcs,
        #[cfg(feature = "opendal-oss")]
        OpenDalStorage::Oss { .. } => HttpBackend::Oss,
        #[cfg(feature = "opendal-memory")]
        OpenDalStorage::Memory { .. } => return Ok(()),
        #[cfg(feature = "opendal-fs")]
        OpenDalStorage::LocalFs { .. } => return Ok(()),
    };
    reject_key_dot_segments(backend, listed_location, listed_path)
}

#[cfg(any(
    feature = "opendal-s3",
    feature = "opendal-gcs",
    feature = "opendal-oss"
))]
pub(crate) fn location_bucket(
    location: &str,
    service: &str,
    missing_bucket: &str,
) -> Result<String> {
    let url = url::Url::parse(location).map_err(|error| {
        Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid {service} url: {}: {error}",
                redacted_location(location)
            ),
        )
    })?;
    url.host_str().map(str::to_string).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid {service} url: {}, {missing_bucket}",
                redacted_location(location)
            ),
        )
    })
}

#[cfg(any(
    feature = "opendal-s3",
    feature = "opendal-gcs",
    feature = "opendal-oss"
))]
pub(crate) fn checked_relative_path<'a>(
    backend: HttpBackend,
    location: &'a str,
    schemes: &[&str],
    bucket: &str,
) -> Result<Option<&'a str>> {
    let Some(relative_path) = scheme_relative_path(location, schemes, bucket) else {
        return Ok(None);
    };
    reject_dot_segments(backend, location, bucket, relative_path)?;
    Ok(Some(relative_path))
}

#[cfg(test)]
mod tests {
    use iceberg::ErrorKind;

    use super::{HttpBackend, reject_dot_segments};

    const BACKEND_RULES: &[(HttpBackend, bool, bool)] = &[
        #[cfg(feature = "opendal-azdls")]
        (HttpBackend::Azdls, true, true),
        #[cfg(feature = "opendal-s3")]
        (HttpBackend::S3, true, true),
        #[cfg(feature = "opendal-gcs")]
        (HttpBackend::Gcs, true, false),
        #[cfg(feature = "opendal-oss")]
        (HttpBackend::Oss, false, true),
    ];

    const LOCATION: &str = "s3://bucket/location";

    fn rejected_segment(backend: HttpBackend, bucket: &str, relative_path: &str) -> Option<String> {
        let error = reject_dot_segments(backend, LOCATION, bucket, relative_path).err()?;
        assert_eq!(error.kind(), ErrorKind::DataInvalid, "{error}");
        let message = error.message();
        let segment = message
            .strip_prefix(&format!("Location {LOCATION} has the dot segment "))
            .and_then(|rest| rest.split(" in its request path.").next())
            .unwrap_or_else(|| panic!("unexpected message: {message}"));
        Some(segment.to_string())
    }

    #[test]
    fn test_dot_segments_in_a_file_key_are_rejected_on_every_http_backend() {
        for &(backend, _, _) in BACKEND_RULES {
            for (relative_path, segment) in [
                (".", "\".\""),
                ("..", "\"..\""),
                ("a/./b.parquet", "\".\""),
                ("a/../b.parquet", "\"..\""),
                ("/../otherfs/a.parquet", "\"..\""),
                ("a/..", "\"..\""),
                ("a//..//b.parquet", "\"..\""),
                ("a/.. ", "\"..\""),
                ("a/..\u{a0}", "\"..\""),
                ("\t../a.parquet", "\"..\""),
            ] {
                assert_eq!(
                    rejected_segment(backend, "bucket", relative_path).as_deref(),
                    Some(segment),
                    "{backend:?} {relative_path:?}"
                );
            }
        }
    }

    #[test]
    fn test_dot_segments_in_a_directory_key_are_rejected_unless_the_backend_encodes_it() {
        for &(backend, _, is_directory_key_checked) in BACKEND_RULES {
            for relative_path in ["a/../", "./", "a/./b/", "/../ "] {
                let rejected = rejected_segment(backend, "bucket", relative_path);
                assert_eq!(
                    rejected.is_some(),
                    is_directory_key_checked,
                    "{backend:?} {relative_path:?} {rejected:?}"
                );
            }
        }
    }

    #[test]
    fn test_key_names_with_dots_that_are_not_dot_segments_are_accepted() {
        for &(backend, _, _) in BACKEND_RULES {
            for relative_path in [
                "a..b",
                ".hidden",
                "x.",
                "...",
                "v1.2/part-0.parquet",
                "/a/..b/c",
                "a/ ../b",
                "a/.. /b",
                "a/\t../b",
                "a/%2e%2e/b",
                "%2E/b",
                ".%2e/b",
                "a\\..\\b",
                "a/..\\/b",
                "a/..%2f/b",
                "",
                "/",
            ] {
                assert_eq!(
                    rejected_segment(backend, "bucket", relative_path),
                    None,
                    "{backend:?} {relative_path:?}"
                );
            }
        }
    }

    #[test]
    fn test_dot_segment_buckets_are_rejected_where_the_bucket_is_in_the_path() {
        for bucket in [
            ".", "..", "%2e", "%2E", ".%2e", ".%2E", "%2e.", "%2E.", "%2e%2e", "%2E%2E", "%2e%2E",
        ] {
            for &(backend, is_bucket_checked, _) in BACKEND_RULES {
                let expected = is_bucket_checked.then(|| format!("{bucket:?}"));
                assert_eq!(
                    rejected_segment(backend, bucket, "a.parquet"),
                    expected,
                    "{backend:?} {bucket:?}"
                );
            }
        }
    }

    #[test]
    fn test_bucket_names_with_dots_that_are_not_dot_segments_are_accepted() {
        for bucket in [
            "...",
            "a..b",
            "x.",
            ".hidden",
            "%2e%2",
            "%2e%2e%2f",
            "..%2f",
            "%2f",
            "%5c",
            "%",
            "my.bucket",
        ] {
            for &(backend, _, _) in BACKEND_RULES {
                assert_eq!(
                    rejected_segment(backend, bucket, "a.parquet"),
                    None,
                    "{backend:?} {bucket:?}"
                );
            }
        }
    }

    #[test]
    fn test_rejection_message_redacts_credentials_and_encodes_control_characters() {
        let location = "s3://user:PasswordSecret@bucket/a/../b\n?sig=SignatureSecret";
        for &(backend, _, _) in BACKEND_RULES {
            let error = reject_dot_segments(backend, location, "bucket", "a/../b\n")
                .expect_err("the key has a dot segment");

            let message = error.message();
            assert_eq!(error.kind(), ErrorKind::DataInvalid);
            assert!(!message.contains("PasswordSecret"), "{message}");
            assert!(!message.contains("SignatureSecret"), "{message}");
            assert!(!message.contains('\n'), "{message}");
            assert!(
                message.starts_with(
                    "Location s3://user:REDACTED@bucket/a/../b%0A?sig=REDACTED has the dot segment \"..\" in its request path."
                ),
                "{message}"
            );
        }
    }
}
