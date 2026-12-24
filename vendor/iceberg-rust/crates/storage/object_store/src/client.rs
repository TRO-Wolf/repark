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

use std::fmt::{self, Debug, Formatter};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use object_store::aws::{
    AmazonS3, AmazonS3Builder, AmazonS3ConfigKey, AwsCredential, S3ConditionalPut,
};
use object_store::client::{HttpClient, HttpConnector};
use object_store::{BackoffConfig, ClientOptions, CredentialProvider, RetryConfig};

use crate::location::without_user_info;

pub type AwsCredentialProvider = Arc<dyn CredentialProvider<Credential = AwsCredential>>;

static SHARED_HTTP: LazyLock<reqwest::Client> = LazyLock::new(reqwest::Client::new);

pub(crate) const STORAGE_MAX_RETRIES: usize = 3;

#[derive(Clone)]
pub enum S3Credentials {
    Provider(AwsCredentialProvider),
    Anonymous,
}

impl Debug for S3Credentials {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Provider(_) => f.write_str("Provider"),
            Self::Anonymous => f.write_str("Anonymous"),
        }
    }
}

#[derive(Clone, Default, PartialEq, Eq)]
pub enum S3Encryption {
    #[default]
    None,
    S3,
    Kms {
        key_id: Option<String>,
    },
    Customer {
        key_base64: String,
    },
}

impl Debug for S3Encryption {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::S3 => f.write_str("S3"),
            Self::Kms { key_id } => f.debug_struct("Kms").field("key_id", key_id).finish(),
            Self::Customer { .. } => f.write_str("Customer"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3Transport {
    Engine,
    Storage,
}

#[derive(Clone, Debug)]
pub struct S3ClientSettings {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub virtual_hosted_style: bool,
    pub allow_http: bool,
    pub credentials: S3Credentials,
    pub encryption: S3Encryption,
    pub transport: S3Transport,
}

#[derive(Debug)]
struct SharedConnector;

impl HttpConnector for SharedConnector {
    fn connect(&self, _options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(shared_http())
    }
}

pub(crate) fn shared_http() -> HttpClient {
    HttpClient::new(SHARED_HTTP.clone())
}

pub(crate) fn storage_retry() -> RetryConfig {
    RetryConfig {
        backoff: BackoffConfig {
            init_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            base: 2.0,
        },
        max_retries: STORAGE_MAX_RETRIES,
        retry_timeout: Duration::from_secs(24 * 60 * 60),
    }
}

pub fn build_s3_client(settings: &S3ClientSettings) -> object_store::Result<AmazonS3> {
    let mut builder = AmazonS3Builder::new()
        .with_bucket_name(&settings.bucket)
        .with_region(&settings.region)
        .with_virtual_hosted_style_request(settings.virtual_hosted_style)
        .with_allow_http(settings.allow_http)
        .with_conditional_put(S3ConditionalPut::ETagMatch);
    if let Some(endpoint) = &settings.endpoint {
        builder = builder.with_endpoint(without_user_info(endpoint));
    }
    builder = match &settings.credentials {
        S3Credentials::Provider(provider) => builder.with_credentials(Arc::clone(provider)),
        S3Credentials::Anonymous => builder.with_skip_signature(true),
    };
    builder = match &settings.encryption {
        S3Encryption::None => builder,
        S3Encryption::S3 => builder.with_config(sse_type()?, "AES256"),
        S3Encryption::Kms { key_id } => {
            let builder = builder.with_config(sse_type()?, "aws:kms");
            match key_id {
                Some(key_id) => builder.with_config("aws_sse_kms_key_id".parse()?, key_id),
                None => builder,
            }
        }
        S3Encryption::Customer { key_base64 } => builder.with_ssec_encryption(key_base64),
    };
    if settings.transport == S3Transport::Storage {
        builder = builder
            .with_retry(storage_retry())
            .with_unsigned_payload(true)
            .with_http_connector(SharedConnector);
    }
    builder.build()
}

fn sse_type() -> object_store::Result<AmazonS3ConfigKey> {
    "aws_server_side_encryption".parse()
}
