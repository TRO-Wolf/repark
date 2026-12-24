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
use std::fmt::{self, Debug, Formatter};
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use aws_credential_types::Credentials;
use aws_credential_types::provider::ProvideCredentials;
use aws_credential_types::provider::error::CredentialsError;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use md5::{Digest, Md5};
use object_store::aws::AmazonS3;
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
};
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_io::{
    CLIENT_LIST_STAT_CONCURRENCY, DEFAULT_LIST_STAT_CONCURRENCY, FileInfo, FileMetadata, FileRead,
    FileWrite, InputFile, OutputFile, S3Config, Storage, StorageConfig, StorageFactory,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::client::{
    S3ClientSettings, S3Credentials, S3Encryption, S3Transport, STORAGE_MAX_RETRIES,
    build_s3_client,
};
use crate::credentials::{AwsSdkCredentials, ChainOptions, configured_region, storage_provider};
use crate::failure::{
    Failure, build_failure, credential_failure, file_exists, region_missing, request_failure,
    short_read, status_and_body, storage_failure,
};
use crate::location::{
    bucket_endpoint, join_list_location, normalize_key, reject_key_dot_segments, s3_resolve,
    without_user_info,
};
use crate::raw::{DELETE_BATCH, ListedObject, object_url};
use crate::redact::redacted_location;
use crate::writer::S3Writer;

const BUCKET_CONCURRENT_LIMIT: usize = 64;

const RETRIED_STATUSES: [u16; 2] = [409, 499];

type Context = Vec<(&'static str, String)>;

#[derive(Clone, Default)]
struct Settings {
    endpoint: Option<String>,
    region: Option<String>,
    static_keys: Option<Credentials>,
    virtual_host_style: bool,
    encryption: S3Encryption,
    chain: ChainOptions,
    allow_anonymous: bool,
    list_stat_concurrency: usize,
}

impl Debug for Settings {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Settings")
            .field("endpoint", &self.endpoint.as_deref().map(redacted_location))
            .field("region", &self.region)
            .field("static_keys", &self.static_keys.is_some())
            .field("virtual_host_style", &self.virtual_host_style)
            .field("encryption", &self.encryption)
            .field("allow_anonymous", &self.allow_anonymous)
            .finish_non_exhaustive()
    }
}

fn customer_key(key: Option<String>, md5: Option<String>) -> Result<S3Encryption> {
    let key = key.ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            "s3.sse.type custom needs the customer key in s3.sse.key",
        )
    })?;
    if let Some(md5) = md5 {
        let decoded = STANDARD
            .decode(key.as_bytes())
            .map_err(|_| Error::new(ErrorKind::DataInvalid, "s3.sse.key is not valid base64"))?;
        if STANDARD.encode(Md5::digest(&decoded)) != md5 {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "s3.sse.md5 is not the MD5 digest of s3.sse.key",
            ));
        }
    }
    Ok(S3Encryption::Customer { key_base64: key })
}

fn list_stat_concurrency(config: &StorageConfig) -> usize {
    match config
        .get(CLIENT_LIST_STAT_CONCURRENCY)
        .map(|raw| raw.parse::<usize>())
    {
        Some(Ok(0)) => 1,
        Some(Ok(concurrency)) => concurrency,
        _ => DEFAULT_LIST_STAT_CONCURRENCY,
    }
}

impl Settings {
    fn parse(config: &StorageConfig) -> Result<Self> {
        let parsed = S3Config::try_from(config)?;
        let static_keys = match (&parsed.access_key_id, &parsed.secret_access_key) {
            (Some(key), Some(secret)) => Some(Credentials::new(
                key,
                secret,
                parsed.session_token.clone(),
                None,
                "properties",
            )),
            _ => None,
        };
        let encryption = match (
            parsed.server_side_encryption.as_deref(),
            parsed.server_side_encryption_customer_algorithm.is_some(),
        ) {
            (_, true) => customer_key(
                parsed.server_side_encryption_customer_key.clone(),
                parsed.server_side_encryption_customer_key_md5.clone(),
            )?,
            (Some("AES256"), false) => S3Encryption::S3,
            (Some(_), false) => S3Encryption::Kms {
                key_id: parsed.server_side_encryption_aws_kms_key_id.clone(),
            },
            (None, false) => S3Encryption::None,
        };
        Ok(Self {
            endpoint: parsed.endpoint.clone(),
            region: parsed.region.clone(),
            static_keys,
            virtual_host_style: parsed.enable_virtual_host_style,
            encryption,
            chain: ChainOptions {
                config_load: !parsed.disable_config_load,
                ec2_metadata: !parsed.disable_ec2_metadata,
                role_arn: parsed.role_arn.clone(),
                external_id: parsed.external_id.clone(),
                role_session_name: parsed.role_session_name.clone(),
            },
            allow_anonymous: parsed.allow_anonymous,
            list_stat_concurrency: list_stat_concurrency(config),
        })
    }

    fn endpoint(&self) -> Option<String> {
        if self.endpoint.is_some() || !self.chain.config_load {
            return self.endpoint.clone();
        }
        std::env::var("AWS_ENDPOINT_URL").ok()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3StorageFactory {
    configured_scheme: String,
}

impl S3StorageFactory {
    pub fn new(configured_scheme: impl Into<String>) -> Self {
        Self {
            configured_scheme: configured_scheme.into(),
        }
    }

    pub fn configured_scheme(&self) -> &str {
        &self.configured_scheme
    }
}

#[typetag::serde(name = "S3StorageFactory")]
impl StorageFactory for S3StorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(S3Storage {
            configured_scheme: self.configured_scheme.clone(),
            settings: Arc::new(Settings::parse(config)?),
            buckets: Arc::default(),
        }))
    }
}

pub(crate) struct Bucket {
    pub(crate) store: AmazonS3,
    pub(crate) endpoint: String,
    pub(crate) region: String,
    pub(crate) signer: Option<Arc<AwsSdkCredentials>>,
    permits: Arc<Semaphore>,
}

fn retried_status(error: &object_store::Error) -> bool {
    status_and_body(error).is_some_and(|(status, _)| RETRIED_STATUSES.contains(&status))
}

impl Bucket {
    pub(crate) async fn permit(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.permits).acquire_owned().await.ok()
    }

    pub(crate) async fn retried<T, F, Fut>(
        &self,
        operation: &'static str,
        mut attempt: F,
    ) -> object_store::Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = object_store::Result<T>>,
    {
        let mut delay = Duration::from_secs(1);
        let mut retries = 0;
        loop {
            let result = {
                let _permit = self.permit().await;
                attempt().await
            };
            match result {
                Err(error) if retries < STORAGE_MAX_RETRIES && retried_status(&error) => {
                    tracing::warn!(
                        retry_after_seconds = delay.as_secs_f64(),
                        operation,
                        "retrying a storage operation"
                    );
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                    retries += 1;
                }
                other => return other,
            }
        }
    }

    pub(crate) fn url(&self, key: &str) -> String {
        object_url(&self.endpoint, key)
    }
}

#[derive(Default)]
struct Buckets {
    built: Mutex<HashMap<String, Arc<Bucket>>>,
    building: tokio::sync::Mutex<()>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct S3Storage {
    configured_scheme: String,
    #[serde(skip)]
    settings: Arc<Settings>,
    #[serde(skip)]
    buckets: Arc<Buckets>,
}

impl Debug for S3Storage {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Storage")
            .field("configured_scheme", &self.configured_scheme)
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

struct Located {
    bucket: Arc<Bucket>,
    key: String,
}

struct Scope {
    bucket: Arc<Bucket>,
    prefix: String,
    base: String,
    context: Context,
}

fn object_path(location: &str, key: &str) -> Result<Path> {
    Path::parse(key).map_err(|error| {
        Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Location {} is not a valid object key: {error}",
                redacted_location(location)
            ),
        )
    })
}

fn is_directory(key: &str) -> bool {
    key.is_empty() || key.ends_with('/')
}

fn directory_refusal(operation: &'static str, key: &str) -> Error {
    Failure::new(
        "IsADirectory",
        operation,
        format!("{operation} path is a directory"),
    )
    .permanent()
    .with("service", "s3")
    .with("path", key.to_string())
    .into_error()
}

fn prefix_of(relative: &str) -> String {
    if relative.is_empty() || relative.ends_with('/') {
        normalize_key(relative)
    } else {
        normalize_key(&format!("{relative}/"))
    }
}

fn outside_prefix(listed_location: &str, location: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Location {} from the listing of {} is not under that prefix.",
            redacted_location(listed_location),
            redacted_location(location)
        ),
    )
}

fn last_modified_millis(text: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(text)
        .map(|moment| moment.timestamp_millis())
        .unwrap_or(0)
}

impl S3Storage {
    async fn signer(
        &self,
        region: &str,
        operation: &'static str,
        context: &Context,
    ) -> Result<Option<Arc<AwsSdkCredentials>>> {
        let provider = storage_provider(
            self.settings.static_keys.clone(),
            &self.settings.chain,
            region,
        )
        .await;
        if !self.settings.allow_anonymous {
            return Ok(Some(Arc::new(AwsSdkCredentials::new(provider))));
        }
        match provider.provide_credentials().await {
            Ok(credentials) => Ok(Some(Arc::new(AwsSdkCredentials::seeded(
                provider,
                &credentials,
            )))),
            Err(CredentialsError::CredentialsNotLoaded(_)) => Ok(None),
            Err(error) => Err(credential_failure(operation, context, &error)),
        }
    }

    async fn bucket(
        &self,
        name: &str,
        operation: &'static str,
        context: &Context,
    ) -> Result<Arc<Bucket>> {
        if let Some(bucket) = self.cached(name) {
            return Ok(bucket);
        }
        let _building = self.buckets.building.lock().await;
        if let Some(bucket) = self.cached(name) {
            return Ok(bucket);
        }
        let region = match &self.settings.region {
            Some(region) => region.clone(),
            None => configured_region(self.settings.chain.config_load)
                .await
                .ok_or_else(region_missing)?,
        };
        let signer = self.signer(&region, operation, context).await?;
        let endpoint = without_user_info(&bucket_endpoint(
            self.settings.endpoint().as_deref(),
            name,
            &region,
            self.settings.virtual_host_style,
        ));
        if let Err(error) = url::Url::parse(&endpoint) {
            let shown = context
                .iter()
                .find(|(name, _)| *name == "path")
                .map_or_else(|| endpoint.clone(), |(_, key)| object_url(&endpoint, key));
            return Err(
                Failure::new("Unexpected", operation, "request url is invalid")
                    .with("url", shown)
                    .with("called", "http_util::Client::send::fetch")
                    .with("service", "s3")
                    .with_all(context)
                    .with_source(error.to_string())
                    .into_error(),
            );
        }
        let client_settings = S3ClientSettings {
            bucket: name.to_string(),
            region: region.clone(),
            endpoint: Some(endpoint.clone()),
            virtual_hosted_style: true,
            allow_http: endpoint.starts_with("http://"),
            credentials: match &signer {
                Some(signer) => S3Credentials::Provider(Arc::clone(signer) as _),
                None => S3Credentials::Anonymous,
            },
            encryption: self.settings.encryption.clone(),
            transport: S3Transport::Storage,
        };
        let store = build_s3_client(&client_settings).map_err(|error| build_failure(&error))?;
        let bucket = Arc::new(Bucket {
            store,
            endpoint,
            region,
            signer,
            permits: Arc::new(Semaphore::new(BUCKET_CONCURRENT_LIMIT)),
        });
        self.buckets
            .built
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(name.to_string(), Arc::clone(&bucket));
        Ok(bucket)
    }

    fn cached(&self, name: &str) -> Option<Arc<Bucket>> {
        self.buckets
            .built
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(name)
            .cloned()
    }

    async fn locate(
        &self,
        location: &str,
        operation: &'static str,
        context: impl Fn(&str) -> Context,
    ) -> Result<Located> {
        let (bucket, relative) = s3_resolve(location, &self.configured_scheme)?;
        let key = normalize_key(relative);
        let bucket = self.bucket(&bucket, operation, &context(&key)).await?;
        Ok(Located { bucket, key })
    }

    async fn scope(&self, location: &str, operation: &'static str) -> Result<Scope> {
        let (bucket, relative) = s3_resolve(location, &self.configured_scheme)?;
        let prefix = prefix_of(relative);
        let shown = if prefix.is_empty() {
            "/".to_string()
        } else {
            prefix.clone()
        };
        let context = vec![("path", shown), ("listed", "0".to_string())];
        let bucket = self.bucket(&bucket, operation, &context).await?;
        let base = location[..location.len() - relative.len()].to_string();
        Ok(Scope {
            bucket,
            prefix,
            base,
            context,
        })
    }

    async fn head_key(&self, bucket: &Bucket, location: &str, key: &str) -> Result<Option<u64>> {
        let context = vec![("path", key.to_string())];
        let path = object_path(location, key)?;
        match bucket.retried("stat", || bucket.store.head(&path)).await {
            Ok(meta) => Ok(Some(meta.size)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(storage_failure(&error, "stat", &bucket.url(key), &context)),
        }
    }

    async fn head(&self, location: &str) -> Result<Option<u64>> {
        let located = self
            .locate(location, "stat", |key| vec![("path", key.to_string())])
            .await?;
        if located.key.is_empty() {
            return Ok(Some(0));
        }
        if located.key.ends_with('/') {
            let context = vec![("path", located.key.clone())];
            let page = located
                .bucket
                .list_page(&located.key, None, Some(1), "stat", &context)
                .await?;
            return Ok((!page.objects.is_empty()).then_some(0));
        }
        self.head_key(&located.bucket, location, &located.key).await
    }

    async fn put(&self, location: &str, bs: Bytes, mode: PutMode) -> Result<()> {
        let written = bs.len().to_string();
        let context =
            move |key: &str| vec![("path", key.to_string()), ("written", written.clone())];
        let located = self.locate(location, "write", &context).await?;
        if is_directory(&located.key) {
            return Err(directory_refusal("write", &located.key));
        }
        let path = object_path(location, &located.key)?;
        let create = matches!(mode, PutMode::Create);
        let options = PutOptions {
            mode,
            ..PutOptions::default()
        };
        let url = located.bucket.url(&located.key);
        let payload = PutPayload::from(bs);
        let bucket = &located.bucket;
        let sent = bucket
            .retried("write", || {
                bucket
                    .store
                    .put_opts(&path, payload.clone(), options.clone())
            })
            .await;
        match sent {
            Ok(_) => Ok(()),
            Err(
                error @ (object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. }),
            ) if create => Err(file_exists(
                location,
                request_failure(&error, "write", &url, &context(&located.key)),
            )),
            Err(error) => Err(storage_failure(
                &error,
                "write",
                &url,
                &context(&located.key),
            )),
        }
    }

    async fn list_entries(
        &self,
        location: &str,
        scope: &Scope,
    ) -> Result<Vec<(ListedObject, String)>> {
        let mut entries = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let page = scope
                .bucket
                .list_page(
                    &scope.prefix,
                    token.as_deref(),
                    None,
                    "list",
                    &scope.context,
                )
                .await?;
            for object in page.objects {
                let listed_location = join_list_location(&scope.base, &object.key);
                if !scope.prefix.is_empty() && !object.key.starts_with(&scope.prefix) {
                    return Err(outside_prefix(&listed_location, location));
                }
                entries.push((object, listed_location));
            }
            match page.next {
                Some(next) => token = Some(next),
                None => return Ok(entries),
            }
        }
    }
}

#[typetag::serde(name = "S3Storage")]
#[async_trait]
impl Storage for S3Storage {
    async fn exists(&self, path: &str) -> Result<bool> {
        Ok(self.head(path).await?.is_some())
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        if let Some(size) = self.head(path).await? {
            return Ok(FileMetadata { size });
        }
        let located = self
            .locate(path, "stat", |key| vec![("path", key.to_string())])
            .await?;
        Err(Failure::new("NotFound", "stat", "")
            .with("uri", located.bucket.url(&located.key))
            .with(
                "response",
                "Parts { status: 404, version: HTTP/1.1, headers: {} }",
            )
            .with("service", "s3")
            .with("path", located.key)
            .into_error())
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let context = |key: &str| vec![("path", key.to_string()), ("range", "0-".to_string())];
        let located = self.locate(path, "read", context).await?;
        if is_directory(&located.key) {
            return Err(directory_refusal("read", &located.key));
        }
        let object = object_path(path, &located.key)?;
        let bucket = &located.bucket;
        let fetched = bucket.retried("read", || async {
            bucket.store.get(&object).await?.bytes().await
        });
        fetched.await.map_err(|error| {
            storage_failure(
                &error,
                "read",
                &located.bucket.url(&located.key),
                &context(&located.key),
            )
        })
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let located = self
            .locate(path, "read", |key| vec![("path", key.to_string())])
            .await?;
        if is_directory(&located.key) {
            return Err(directory_refusal("read", &located.key));
        }
        let object = object_path(path, &located.key)?;
        Ok(Box::new(S3Reader {
            bucket: located.bucket,
            object,
            key: located.key,
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.put(path, bs, PutMode::Overwrite).await
    }

    async fn write_new(&self, path: &str, bs: Bytes) -> Result<()> {
        self.put(path, bs, PutMode::Create).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let located = self
            .locate(path, "write", |key| vec![("path", key.to_string())])
            .await?;
        if is_directory(&located.key) {
            return Err(directory_refusal("write", &located.key));
        }
        let object = object_path(path, &located.key)?;
        Ok(Box::new(S3Writer::new(located.bucket, object, located.key)))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let located = self
            .locate(path, "delete", |_| vec![("deleted", "0".to_string())])
            .await?;
        located.bucket.delete_keys(&[located.key]).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let scope = self.scope(path, "stat").await?;
        if !scope.prefix.is_empty() {
            let context = vec![("path", scope.prefix.clone())];
            scope
                .bucket
                .list_page(&scope.prefix, None, Some(1), "stat", &context)
                .await?;
        }
        let mut pending: Vec<String> = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let page = scope
                .bucket
                .list_page(
                    &scope.prefix,
                    token.as_deref(),
                    None,
                    "list",
                    &scope.context,
                )
                .await?;
            for object in page.objects {
                let listed_location = join_list_location(&scope.base, &object.key);
                if !scope.prefix.is_empty() && !object.key.starts_with(&scope.prefix) {
                    return Err(outside_prefix(&listed_location, path));
                }
                reject_key_dot_segments(&listed_location, &object.key)?;
                if pending.len() >= DELETE_BATCH {
                    scope
                        .bucket
                        .delete_keys(&std::mem::take(&mut pending))
                        .await?;
                }
                pending.push(object.key);
            }
            match page.next {
                Some(next) => token = Some(next),
                None => break,
            }
        }
        scope.bucket.delete_keys(&pending).await
    }

    async fn list(&self, path: &str) -> Result<Vec<FileInfo>> {
        let scope = self.scope(path, "list").await?;
        let entries = self.list_entries(path, &scope).await?;
        let concurrency = self.settings.list_stat_concurrency;
        let bucket = scope.bucket.as_ref();
        futures::stream::iter(
            entries
                .into_iter()
                .filter(|(object, _)| !object.key.ends_with('/')),
        )
        .map(|(object, listed_location)| async move {
            let created_at = last_modified_millis(&object.last_modified);
            if object.size > 0 {
                return Ok(FileInfo::new(listed_location, object.size, created_at));
            }
            reject_key_dot_segments(&listed_location, &object.key)?;
            let size = self
                .head_key(bucket, &listed_location, &object.key)
                .await?
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::Unexpected,
                        format!(
                            "list stat did not produce metadata for {}",
                            redacted_location(&listed_location)
                        ),
                    )
                })?;
            Ok(FileInfo::new(listed_location, size, created_at))
        })
        .buffered(concurrency)
        .try_collect()
        .await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

struct S3Reader {
    bucket: Arc<Bucket>,
    object: Path,
    key: String,
}

#[async_trait]
impl FileRead for S3Reader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        if range.end <= range.start {
            return Ok(Bytes::new());
        }
        let wanted = range.end - range.start;
        let context = vec![
            ("path", self.key.clone()),
            ("range", format!("{}-{}", range.start, range.end - 1)),
        ];
        let options = GetOptions {
            range: Some(GetRange::Bounded(range)),
            ..GetOptions::default()
        };
        let bucket = &self.bucket;
        let fetched = bucket.retried("read", || async {
            bucket
                .store
                .get_opts(&self.object, options.clone())
                .await?
                .bytes()
                .await
        });
        let bytes = fetched.await.map_err(|error| {
            storage_failure(&error, "read", &self.bucket.url(&self.key), &context)
        })?;
        let got = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        if got < wanted {
            return Err(short_read(wanted, got));
        }
        Ok(bytes)
    }
}
