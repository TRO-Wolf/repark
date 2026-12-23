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

mod redact;
#[cfg(any(
    feature = "opendal-azdls",
    feature = "opendal-s3",
    feature = "opendal-gcs",
    feature = "opendal-oss"
))]
mod wire_path;

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(all(
    test,
    any(
        feature = "opendal-s3",
        feature = "opendal-gcs",
        feature = "opendal-oss"
    )
))]
mod wire_path_tests;
#[cfg(all(
    test,
    any(
        feature = "opendal-azdls",
        feature = "opendal-s3",
        feature = "opendal-gcs",
        feature = "opendal-oss"
    )
))]
pub(crate) mod wire_test_support;

pub(crate) use redact::{RedactedError, RedactingRetryInterceptor, redacted_location};
#[cfg(feature = "opendal-azdls")]
pub(crate) use wire_path::reject_dot_segments;
#[cfg(any(
    feature = "opendal-azdls",
    feature = "opendal-s3",
    feature = "opendal-gcs",
    feature = "opendal-oss"
))]
pub(crate) use wire_path::{HttpBackend, reject_listed_dot_segments};
#[cfg(any(
    feature = "opendal-s3",
    feature = "opendal-gcs",
    feature = "opendal-oss"
))]
pub(crate) use wire_path::{checked_relative_path, location_bucket};

#[cfg(not(any(
    feature = "opendal-azdls",
    feature = "opendal-s3",
    feature = "opendal-gcs",
    feature = "opendal-oss"
)))]
pub(crate) fn reject_listed_dot_segments(
    _storage: &crate::OpenDalStorage,
    _listed_location: &str,
    _listed_path: &str,
) -> iceberg::Result<()> {
    Ok(())
}

pub(crate) fn is_truthy(value: &str) -> bool {
    ["true", "t", "1", "on"].contains(&value.to_lowercase().as_str())
}

/// Convert an opendal error into an iceberg error.
pub(crate) fn from_opendal_error(e: opendal::Error) -> iceberg::Error {
    iceberg::Error::new(
        iceberg::ErrorKind::Unexpected,
        "Failure in doing io operation",
    )
    .with_source(RedactedError::new(&e))
}

pub(crate) fn scheme_relative_path<'a>(
    path: &'a str,
    schemes: &[&str],
    bucket: &str,
) -> Option<&'a str> {
    for scheme in schemes {
        let prefix = format!("{scheme}://{bucket}");
        if let Some(rest) = path.strip_prefix(&prefix) {
            if rest.is_empty() {
                return Some("");
            }
            if let Some(key) = rest.strip_prefix('/') {
                return Some(key);
            }
        }
    }
    None
}

pub(crate) fn join_list_location(base: &str, entry_path: &str) -> String {
    if base.ends_with('/') || entry_path.starts_with('/') {
        format!("{base}{entry_path}")
    } else {
        format!("{base}/{entry_path}")
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::error_renderings;
    use super::{from_opendal_error, join_list_location, scheme_relative_path};

    const S3_PRESIGNED_URL: &str = "https://bucket.s3.us-east-1.amazonaws.com/dir/k.parquet?X-Amz-Credential=AKIDEXAMPLESECRET%2F20240101&X-Amz-Security-Token=S3SESSIONSECRET&X-Amz-Signature=S3SIGNATURESECRET&prefix=dir";

    const GCS_SIGNED_URL: &str =
        "https://storage.googleapis.com/b/o?X-Goog-Signature=GCSSIGNATURESECRET&alt=json";

    const SECRETS: [&str; 4] = [
        "AKIDEXAMPLESECRET",
        "S3SESSIONSECRET",
        "S3SIGNATURESECRET",
        "GCSSIGNATURESECRET",
    ];

    fn send_failure() -> opendal::Error {
        let transport = anyhow::anyhow!("connection reset by {GCS_SIGNED_URL}").context(format!(
            "error sending request for url ({S3_PRESIGNED_URL})"
        ));
        opendal::Error::new(opendal::ErrorKind::Unexpected, "send http request")
            .with_operation("http_util::Client::send")
            .with_context("url", S3_PRESIGNED_URL)
            .set_temporary()
            .set_source(transport)
    }

    #[test]
    fn test_from_opendal_error_redacts_non_azure_secrets_in_every_rendering_of_the_chain() {
        let error = from_opendal_error(send_failure());

        let renderings = error_renderings(&error);
        assert_eq!(renderings.len(), 12, "{renderings:#?}");
        for rendering in &renderings {
            for secret in SECRETS {
                assert!(
                    !rendering.contains(secret),
                    "{secret} is in the error text: {rendering}"
                );
            }
        }
        let display = &renderings[0];
        assert!(
            display.starts_with(
                "Unexpected => Failure in doing io operation, source: Unexpected (temporary) at http_util::Client::send, context: { url: https://bucket.s3.us-east-1.amazonaws.com/dir/k.parquet?X-Amz-Credential=REDACTED&X-Amz-Security-Token=REDACTED&X-Amz-Signature=REDACTED&prefix=dir }"
            ),
            "{display}"
        );
        assert!(
            renderings[1].contains(
                "error sending request for url (https://bucket.s3.us-east-1.amazonaws.com/dir/k.parquet?X-Amz-Credential=REDACTED&X-Amz-Security-Token=REDACTED&X-Amz-Signature=REDACTED&prefix=dir): connection reset by https://storage.googleapis.com/b/o?X-Goog-Signature=REDACTED&alt=REDACTED"
            ),
            "{}",
            renderings[1]
        );
        assert_eq!(error.kind(), iceberg::ErrorKind::Unexpected);
        assert!(!error.retryable());
    }

    #[test]
    fn test_scheme_relative_path_bucket_boundary() {
        for scheme in ["s3", "gs", "oss"] {
            let bare = format!("{scheme}://bucket");
            assert_eq!(scheme_relative_path(&bare, &[scheme], "bucket"), Some(""));
            let slash = format!("{scheme}://bucket/");
            assert_eq!(scheme_relative_path(&slash, &[scheme], "bucket"), Some(""));
            let key = format!("{scheme}://bucket/k");
            assert_eq!(scheme_relative_path(&key, &[scheme], "bucket"), Some("k"));
            let longer = format!("{scheme}://bucketx");
            assert_eq!(scheme_relative_path(&longer, &[scheme], "bucket"), None);
            let other = format!("{scheme}://bucket-other/k");
            assert_eq!(scheme_relative_path(&other, &[scheme], "bucket"), None);
        }
    }

    #[test]
    fn test_join_list_location_separator_boundary() {
        assert_eq!(join_list_location("s3://b", "k"), "s3://b/k");
        assert_eq!(join_list_location("s3://b/", "k"), "s3://b/k");
        assert_eq!(
            join_list_location("abfss://fs@acct.dfs.core.windows.net", "/p/f"),
            "abfss://fs@acct.dfs.core.windows.net/p/f"
        );
        assert_eq!(
            join_list_location("memory:/", "dir/a.txt"),
            "memory:/dir/a.txt"
        );
        assert_eq!(
            join_list_location("s3://b", "metadata/00000-uuid.metadata.json"),
            "s3://b/metadata/00000-uuid.metadata.json"
        );
    }
}
