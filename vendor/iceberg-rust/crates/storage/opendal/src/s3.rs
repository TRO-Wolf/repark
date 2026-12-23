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

use async_trait::async_trait;
use iceberg::io::{
    CLIENT_REGION, S3_ACCESS_KEY_ID, S3_ALLOW_ANONYMOUS, S3_ASSUME_ROLE_ARN,
    S3_ASSUME_ROLE_EXTERNAL_ID, S3_ASSUME_ROLE_SESSION_NAME, S3_DISABLE_CONFIG_LOAD,
    S3_DISABLE_EC2_METADATA, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
    S3_SESSION_TOKEN, S3_SSE_KEY, S3_SSE_MD5, S3_SSE_TYPE,
};
use iceberg::{Error, ErrorKind, Result};
use opendal::services::S3Config;
use opendal::{Configurator, Operator};
pub use reqsign::{AwsCredential, AwsCredentialLoad};
use reqwest::Client;
use url::Url;

use crate::utils::{
    HttpBackend, checked_relative_path, from_opendal_error, is_truthy, location_bucket,
    redacted_location,
};

/// Parse iceberg props to s3 config.
pub(crate) fn s3_config_parse(mut m: HashMap<String, String>) -> Result<S3Config> {
    let mut cfg = S3Config::default();
    if let Some(endpoint) = m.remove(S3_ENDPOINT) {
        cfg.endpoint = Some(endpoint);
    };
    if let Some(access_key_id) = m.remove(S3_ACCESS_KEY_ID) {
        cfg.access_key_id = Some(access_key_id);
    };
    if let Some(secret_access_key) = m.remove(S3_SECRET_ACCESS_KEY) {
        cfg.secret_access_key = Some(secret_access_key);
    };
    if let Some(session_token) = m.remove(S3_SESSION_TOKEN) {
        cfg.session_token = Some(session_token);
    };
    if let Some(region) = m.remove(S3_REGION) {
        cfg.region = Some(region);
    };
    if let Some(region) = m.remove(CLIENT_REGION) {
        cfg.region = Some(region);
    };
    if let Some(path_style_access) = m.remove(S3_PATH_STYLE_ACCESS) {
        cfg.enable_virtual_host_style = !is_truthy(path_style_access.to_lowercase().as_str());
    };
    if let Some(arn) = m.remove(S3_ASSUME_ROLE_ARN) {
        cfg.role_arn = Some(arn);
    }
    if let Some(external_id) = m.remove(S3_ASSUME_ROLE_EXTERNAL_ID) {
        cfg.external_id = Some(external_id);
    };
    if let Some(session_name) = m.remove(S3_ASSUME_ROLE_SESSION_NAME) {
        cfg.role_session_name = Some(session_name);
    };
    let s3_sse_key = m.remove(S3_SSE_KEY);
    if let Some(sse_type) = m.remove(S3_SSE_TYPE) {
        match sse_type.to_lowercase().as_str() {
            // No Server Side Encryption
            "none" => {}
            // S3 SSE-S3 encryption (S3 managed keys). https://docs.aws.amazon.com/AmazonS3/latest/dev/UsingServerSideEncryption.html
            "s3" => {
                cfg.server_side_encryption = Some("AES256".to_string());
            }
            // S3 SSE KMS, either using default or custom KMS key. https://docs.aws.amazon.com/AmazonS3/latest/dev/UsingKMSEncryption.html
            "kms" => {
                cfg.server_side_encryption = Some("aws:kms".to_string());
                cfg.server_side_encryption_aws_kms_key_id = s3_sse_key;
            }
            // S3 SSE-C, using customer managed keys. https://docs.aws.amazon.com/AmazonS3/latest/dev/ServerSideEncryptionCustomerKeys.html
            "custom" => {
                cfg.server_side_encryption_customer_algorithm = Some("AES256".to_string());
                cfg.server_side_encryption_customer_key = s3_sse_key;
                cfg.server_side_encryption_customer_key_md5 = m.remove(S3_SSE_MD5);
            }
            _ => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Invalid {S3_SSE_TYPE}: {sse_type}. Expected one of (custom, kms, s3, none)"
                    ),
                ));
            }
        }
    };

    if let Some(allow_anonymous) = m.remove(S3_ALLOW_ANONYMOUS)
        && is_truthy(allow_anonymous.to_lowercase().as_str())
    {
        cfg.allow_anonymous = true;
    }
    if let Some(disable_ec2_metadata) = m.remove(S3_DISABLE_EC2_METADATA)
        && is_truthy(disable_ec2_metadata.to_lowercase().as_str())
    {
        cfg.disable_ec2_metadata = true;
    };
    if let Some(disable_config_load) = m.remove(S3_DISABLE_CONFIG_LOAD)
        && is_truthy(disable_config_load.to_lowercase().as_str())
    {
        cfg.disable_config_load = true;
    };

    Ok(cfg)
}

/// Build new opendal operator from give path.
pub(crate) fn s3_config_build(
    cfg: &S3Config,
    customized_credential_load: &Option<CustomAwsCredentialLoader>,
    path: &str,
) -> Result<Operator> {
    let url = Url::parse(path)?;
    let bucket = url.host_str().ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid s3 url: {}, missing bucket",
                redacted_location(path)
            ),
        )
    })?;

    let mut builder = cfg
        .clone()
        .into_builder()
        // Set bucket name.
        .bucket(bucket);

    if let Some(customized_credential_load) = customized_credential_load {
        builder = builder
            .customized_credential_load(customized_credential_load.clone().into_opendal_loader());
    }

    Ok(Operator::new(builder).map_err(from_opendal_error)?.finish())
}

/// S3 URI scheme aliases that address the same object store.
///
/// Java `S3FileIO` treats `s3`, `s3a`, and `s3n` as equivalent schemes for the
/// same storage, so a location carrying any of them for the configured bucket
/// refers to the same object. This fork's `DeleteOrphanFiles` action encodes the
/// same equivalence in its `equal_schemes` default (`{s3n, s3a → s3}`).
pub(crate) const S3_SCHEME_ALIASES: [&str; 3] = ["s3", "s3a", "s3n"];

/// Resolve an absolute S3 location to its operator-relative key.
///
/// Accepts any of the [`S3_SCHEME_ALIASES`] for `bucket`, regardless of which
/// alias the storage was configured with (Java `S3FileIO` parity): the Glue
/// catalog default configures scheme `s3a` while real Iceberg metadata locations
/// are canonically `s3://`, and both must resolve.
///
/// The relative key is stripped using the length of the **matched** alias's
/// prefix. `s3://` and `s3a://` differ by one character, so stripping a
/// fixed/mismatched length would silently corrupt every key. Returns `None` when
/// the location is for a different bucket or carries a non-S3 scheme, so the
/// caller can reject it loudly.
pub(crate) fn s3_relative_path<'a>(path: &'a str, bucket: &str) -> Result<Option<&'a str>> {
    checked_relative_path(HttpBackend::S3, path, &S3_SCHEME_ALIASES, bucket)
}

pub(crate) fn s3_resolve<'a>(
    location: &'a str,
    configured_scheme: &str,
) -> Result<(String, &'a str)> {
    let bucket = location_bucket(location, "s3", "missing bucket")?;
    let Some(relative_path) = s3_relative_path(location, &bucket)? else {
        let accepted = S3_SCHEME_ALIASES
            .iter()
            .map(|&scheme| format!("{scheme}://{bucket}"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid s3 url: {}, should be one of [{accepted}] or a path under it (storage \
                 configured for scheme {configured_scheme})",
                redacted_location(location)
            ),
        ));
    };
    Ok((bucket, relative_path))
}

/// Custom AWS credential loader.
/// This can be used to load credentials from a custom source, such as the AWS SDK.
///
/// This should be set as an extension on `FileIOBuilder`.
#[derive(Clone)]
pub struct CustomAwsCredentialLoader(Arc<dyn AwsCredentialLoad>);

impl std::fmt::Debug for CustomAwsCredentialLoader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustomAwsCredentialLoader")
            .finish_non_exhaustive()
    }
}

impl CustomAwsCredentialLoader {
    /// Create a new custom AWS credential loader.
    pub fn new(loader: Arc<dyn AwsCredentialLoad>) -> Self {
        Self(loader)
    }

    /// Convert this loader into an opendal compatible loader for customized AWS credentials.
    pub fn into_opendal_loader(self) -> Box<dyn AwsCredentialLoad> {
        Box::new(self)
    }
}

#[async_trait]
impl AwsCredentialLoad for CustomAwsCredentialLoader {
    async fn load_credential(&self, client: Client) -> anyhow::Result<Option<AwsCredential>> {
        self.0.load_credential(client).await
    }
}

#[cfg(test)]
mod tests {
    use super::{S3_SCHEME_ALIASES, s3_config_parse, s3_relative_path};

    /// Element F-A2-1/6: a location whose bucket differs from the operator's
    /// configured bucket must not resolve under ANY alias. `create_operator`
    /// derives the operator bucket from the path, so this wrong-bucket guard is
    /// only observable by exercising the resolver directly with a mismatched
    /// bucket — pinning it here keeps the guard (and its loud rejection) honest.
    #[test]
    fn test_s3_relative_path_rejects_wrong_bucket() {
        for scheme in S3_SCHEME_ALIASES {
            let path = format!("{scheme}://other-bucket/some/key");
            assert_eq!(
                s3_relative_path(&path, "my-bucket").expect("the key has no dot segment"),
                None,
                "{path} must be rejected for configured bucket my-bucket"
            );
        }
    }

    /// Element F-A2-1/8 (the strip-length trap): the alias prefixes differ in
    /// length (`s3://` vs `s3a://`/`s3n://`), so the relative key must be stripped
    /// using the MATCHED alias's prefix length. Every alias must therefore yield
    /// the byte-identical key — asserted on the returned relative path, not merely
    /// "resolved". A fixed/off-by-one strip length would corrupt the key here.
    #[test]
    fn test_s3_relative_path_strips_matched_alias_length_exactly() {
        let expected_key = "db/tbl/metadata/00001-1a2b-uuid.metadata.json";
        for scheme in S3_SCHEME_ALIASES {
            let path = format!("{scheme}://warehouse/{expected_key}");
            assert_eq!(
                s3_relative_path(&path, "warehouse").expect("the key has no dot segment"),
                Some(expected_key),
                "{scheme}:// must strip to the exact key via the matched prefix length"
            );
        }

        // A single-character key makes an off-by-one strip visible as a leading
        // slash rather than a dropped character.
        assert_eq!(
            s3_relative_path("s3://warehouse/k", "warehouse").expect("the key has no dot segment"),
            Some("k")
        );
        assert_eq!(
            s3_relative_path("s3a://warehouse/k", "warehouse").expect("the key has no dot segment"),
            Some("k")
        );
    }

    #[test]
    fn test_s3_relative_path_bucket_root_is_empty_key() {
        for scheme in S3_SCHEME_ALIASES {
            let bare = format!("{scheme}://mybucket");
            assert_eq!(
                s3_relative_path(&bare, "mybucket").expect("the root has no dot segment"),
                Some(""),
                "{bare} must resolve to the empty key"
            );
            let slash = format!("{scheme}://mybucket/");
            assert_eq!(
                s3_relative_path(&slash, "mybucket").expect("the root has no dot segment"),
                Some(""),
                "{slash} must resolve to the empty key"
            );
        }
    }

    #[test]
    fn test_s3_relative_path_bucket_name_is_whole_host() {
        for scheme in S3_SCHEME_ALIASES {
            let longer = format!("{scheme}://mybucketx");
            assert_eq!(
                s3_relative_path(&longer, "mybucket").expect("the key has no dot segment"),
                None,
                "{longer} must not resolve for bucket mybucket"
            );
            let other = format!("{scheme}://mybucket-other/key");
            assert_eq!(
                s3_relative_path(&other, "mybucket").expect("the key has no dot segment"),
                None,
                "{other} must not resolve for bucket mybucket"
            );
        }
    }

    #[test]
    fn test_create_operator_bucket_root_resolves_to_empty_key() {
        use std::collections::HashMap;

        use iceberg::io::{S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_REGION};

        use crate::{OpenDalStorage, OperatorCache};

        for configured in S3_SCHEME_ALIASES {
            let props: HashMap<String, String> = [
                (S3_REGION, "us-east-1"),
                (S3_DISABLE_CONFIG_LOAD, "true"),
                (S3_DISABLE_EC2_METADATA, "true"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
            let storage = OpenDalStorage::S3 {
                configured_scheme: configured.to_string(),
                config: std::sync::Arc::new(
                    s3_config_parse(props).expect("offline s3 config parses"),
                ),
                customized_credential_load: None,
                operator_cache: OperatorCache::default(),
            };
            for scheme in S3_SCHEME_ALIASES {
                let bare = format!("{scheme}://my-bucket");
                let (op, rel) = storage
                    .create_operator(&bare)
                    .unwrap_or_else(|e| panic!("{bare} must resolve: {e}"));
                assert_eq!(rel, "", "{bare}");
                assert_eq!(op.info().name(), "my-bucket");
                let slash = format!("{scheme}://my-bucket/");
                let (op2, rel2) = storage
                    .create_operator(&slash)
                    .unwrap_or_else(|e| panic!("{slash} must resolve: {e}"));
                assert_eq!(rel2, "", "{slash}");
                assert!(
                    std::sync::Arc::ptr_eq(op.inner(), op2.inner()),
                    "{bare} and {slash} must share the bucket operator"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_send_failure_error_text_redacts_an_endpoint_user_info_password() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use iceberg::io::{
            S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT,
            S3_REGION, S3_SECRET_ACCESS_KEY, Storage,
        };
        use opendal::layers::HttpClientLayer;
        use opendal::raw::HttpClient;

        use crate::utils::test_support::{closed_local_port, error_renderings};
        use crate::{OpenDalStorage, OperatorCache};

        let port = closed_local_port();
        let props = HashMap::from([
            (
                S3_ENDPOINT.to_string(),
                format!("http://user:UserInfoPasswordSecret@127.0.0.1:{port}"),
            ),
            (S3_ACCESS_KEY_ID.to_string(), "test-access-key".to_string()),
            (
                S3_SECRET_ACCESS_KEY.to_string(),
                "test-secret-key".to_string(),
            ),
            (S3_REGION.to_string(), "us-east-1".to_string()),
            (S3_DISABLE_CONFIG_LOAD.to_string(), "true".to_string()),
            (S3_DISABLE_EC2_METADATA.to_string(), "true".to_string()),
        ]);
        let operator_cache = OperatorCache::default();
        let storage = OpenDalStorage::S3 {
            configured_scheme: "s3".to_string(),
            config: Arc::new(s3_config_parse(props).expect("s3 properties parse")),
            customized_credential_load: None,
            operator_cache: operator_cache.clone(),
        };
        let location = "s3://bucket/key.parquet";
        let (operator, _) = storage
            .create_operator(&location)
            .expect("the location resolves");
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("the test http client builds");
        for cached_operator in operator_cache
            .inner
            .lock()
            .expect("operator cache lock is not poisoned")
            .values_mut()
        {
            *cached_operator = operator
                .clone()
                .layer(HttpClientLayer::new(HttpClient::with(client.clone())));
        }

        let Err(error) = storage.metadata(location).await else {
            panic!("nothing listens on port {port}, so the stat must fail");
        };

        for rendering in error_renderings(&error) {
            assert!(
                !rendering.contains("UserInfoPasswordSecret"),
                "the endpoint password is in the error text: {rendering}"
            );
        }
        let display = format!("{error}");
        assert!(
            display.contains(&format!(
                "url: http://user:REDACTED@127.0.0.1:{port}/bucket/key.parquet, "
            )),
            "{display}"
        );
        assert_eq!(error.kind(), iceberg::ErrorKind::Unexpected);
    }
}
