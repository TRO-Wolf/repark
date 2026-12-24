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
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use aws_config::default_provider::credentials::DefaultCredentialsChain;
use aws_config::ecs::EcsCredentialsProvider;
use aws_config::environment::credentials::EnvironmentVariableCredentialsProvider;
use aws_config::environment::region::EnvironmentVariableRegionProvider;
use aws_config::imds::credentials::ImdsCredentialsProvider;
use aws_config::meta::credentials::CredentialsProviderChain;
use aws_config::meta::region::ProvideRegion;
use aws_config::profile::ProfileFileCredentialsProvider;
use aws_config::profile::region::ProfileFileRegionProvider;
use aws_config::provider_config::ProviderConfig;
use aws_config::web_identity_token::WebIdentityTokenCredentialsProvider;
use aws_config::{BehaviorVersion, Region};
use aws_credential_types::Credentials;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{self, ProvideCredentials, SharedCredentialsProvider, future};
use object_store::CredentialProvider;
use object_store::aws::AwsCredential;
use tokio::sync::Mutex;

const REFRESH_BEFORE_EXPIRY: Duration = Duration::from_secs(5 * 60);

const REREAD_WITHOUT_EXPIRY: Duration = Duration::from_secs(15 * 60);

pub(crate) const DEFAULT_ROLE_SESSION_NAME: &str = "reqsign";

pub struct AwsSdkCredentials {
    provider: SharedCredentialsProvider,
    cached: Mutex<Option<(Arc<AwsCredential>, Instant)>>,
}

impl Debug for AwsSdkCredentials {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsSdkCredentials").finish_non_exhaustive()
    }
}

fn refresh_at(credentials: &Credentials) -> Instant {
    let now = Instant::now();
    match credentials.expiry() {
        Some(expiry) => match expiry.duration_since(SystemTime::now()) {
            Ok(left) => now + left.saturating_sub(REFRESH_BEFORE_EXPIRY),
            Err(_) => now,
        },
        None => now + REREAD_WITHOUT_EXPIRY,
    }
}

fn header_safe(text: &str) -> bool {
    http::HeaderValue::from_str(text).is_ok()
}

fn adapted(credentials: &Credentials) -> object_store::Result<Arc<AwsCredential>> {
    let usable = header_safe(credentials.access_key_id())
        && credentials.session_token().is_none_or(header_safe);
    if !usable {
        return Err(object_store::Error::Generic {
            store: "S3",
            source: Box::new(CredentialsError::invalid_configuration(
                "the access key id or session token holds a character an HTTP header cannot carry",
            )),
        });
    }
    Ok(Arc::new(AwsCredential {
        key_id: credentials.access_key_id().to_string(),
        secret_key: credentials.secret_access_key().to_string(),
        token: credentials.session_token().map(str::to_string),
    }))
}

impl AwsSdkCredentials {
    pub fn new(provider: SharedCredentialsProvider) -> Self {
        Self {
            provider,
            cached: Mutex::new(None),
        }
    }

    pub(crate) fn seeded(provider: SharedCredentialsProvider, credentials: &Credentials) -> Self {
        let cached = adapted(credentials)
            .ok()
            .map(|credential| (credential, refresh_at(credentials)));
        Self {
            provider,
            cached: Mutex::new(cached),
        }
    }
}

#[async_trait]
impl CredentialProvider for AwsSdkCredentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let mut cached = self.cached.lock().await;
        if let Some((credential, refresh)) = cached.as_ref()
            && Instant::now() < *refresh
        {
            return Ok(Arc::clone(credential));
        }
        let credentials = self
            .provider
            .provide_credentials()
            .await
            .map_err(|source| object_store::Error::Generic {
                store: "S3",
                source: Box::new(source),
            })?;
        let credential = adapted(&credentials)?;
        *cached = Some((Arc::clone(&credential), refresh_at(&credentials)));
        Ok(credential)
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ChainOptions {
    pub(crate) config_load: bool,
    pub(crate) ec2_metadata: bool,
    pub(crate) role_arn: Option<String>,
    pub(crate) external_id: Option<String>,
    pub(crate) role_session_name: Option<String>,
}

fn provider_config(region: &str) -> ProviderConfig {
    ProviderConfig::default().with_region(Some(Region::new(region.to_string())))
}

async fn base_chain(options: &ChainOptions, region: &str) -> Option<SharedCredentialsProvider> {
    if options.config_load && options.ec2_metadata {
        let chain = DefaultCredentialsChain::builder()
            .region(Region::new(region.to_string()))
            .build()
            .await;
        return Some(SharedCredentialsProvider::new(chain));
    }
    let config = provider_config(region);
    let mut chain = options.config_load.then(|| {
        CredentialsProviderChain::first_try(
            "Environment",
            EnvironmentVariableCredentialsProvider::new(),
        )
        .or_else(
            "Profile",
            ProfileFileCredentialsProvider::builder()
                .configure(&config)
                .build(),
        )
        .or_else(
            "WebIdentityToken",
            WebIdentityTokenCredentialsProvider::builder()
                .configure(&config)
                .build(),
        )
        .or_else(
            "EcsContainer",
            EcsCredentialsProvider::builder().configure(&config).build(),
        )
    });
    if options.ec2_metadata {
        let instance = ImdsCredentialsProvider::builder()
            .configure(&config)
            .build();
        chain = Some(match chain {
            Some(chain) => chain.or_else("Ec2InstanceMetadata", instance),
            None => CredentialsProviderChain::first_try("Ec2InstanceMetadata", instance),
        });
    }
    chain.map(SharedCredentialsProvider::new)
}

struct AssumedRole {
    client: aws_sdk_sts::Client,
    role_arn: String,
    session_name: String,
    external_id: Option<String>,
}

impl Debug for AssumedRole {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AssumedRole")
            .field("role_arn", &self.role_arn)
            .field("session_name", &self.session_name)
            .finish_non_exhaustive()
    }
}

impl AssumedRole {
    async fn assume(&self) -> provider::Result {
        let mut request = self
            .client
            .assume_role()
            .role_arn(&self.role_arn)
            .role_session_name(&self.session_name);
        if let Some(external_id) = &self.external_id {
            request = request.external_id(external_id);
        }
        let output = request
            .send()
            .await
            .map_err(CredentialsError::provider_error)?;
        let assumed = output
            .credentials()
            .ok_or_else(|| CredentialsError::unhandled("AssumeRole returned no credentials"))?;
        let expiry = SystemTime::try_from(*assumed.expiration()).ok();
        Ok(Credentials::new(
            assumed.access_key_id(),
            assumed.secret_access_key(),
            Some(assumed.session_token().to_string()),
            expiry,
            "AssumeRole",
        ))
    }
}

impl ProvideCredentials for AssumedRole {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(self.assume())
    }
}

#[derive(Debug)]
struct NoCredential;

impl ProvideCredentials for NoCredential {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::ready(Err(CredentialsError::not_loaded(
            "no credential source is enabled",
        )))
    }
}

pub(crate) async fn storage_provider(
    static_keys: Option<Credentials>,
    options: &ChainOptions,
    region: &str,
) -> SharedCredentialsProvider {
    let base = match static_keys {
        Some(keys) => Some(SharedCredentialsProvider::new(keys)),
        None => base_chain(options, region).await,
    };
    let Some(role_arn) = &options.role_arn else {
        return base.unwrap_or_else(|| SharedCredentialsProvider::new(NoCredential));
    };
    let mut loader =
        aws_config::defaults(BehaviorVersion::latest()).region(Region::new(region.to_string()));
    loader = match base {
        Some(base) => loader.credentials_provider(base),
        None => loader.no_credentials(),
    };
    let sdk = loader.load().await;
    SharedCredentialsProvider::new(AssumedRole {
        client: aws_sdk_sts::Client::new(&sdk),
        role_arn: role_arn.clone(),
        session_name: options
            .role_session_name
            .clone()
            .unwrap_or_else(|| DEFAULT_ROLE_SESSION_NAME.to_string()),
        external_id: options.external_id.clone(),
    })
}

pub(crate) async fn configured_region(config_load: bool) -> Option<String> {
    if !config_load {
        return None;
    }
    if let Some(region) = EnvironmentVariableRegionProvider::new().region().await {
        return Some(region.to_string());
    }
    ProfileFileRegionProvider::new()
        .region()
        .await
        .map(|region| region.to_string())
}
