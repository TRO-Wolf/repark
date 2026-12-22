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

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;

use bytes::Bytes;
use iceberg::ErrorKind;
use iceberg::io::Storage;
use opendal::layers::HttpClientLayer;
use opendal::raw::{HttpBody, HttpClient, HttpFetch};
use opendal::{Buffer, Operator};

use crate::{OpenDalStorage, OperatorCache};

const MULTIPART_CHUNK_BYTES: usize = 6 << 20;

const MULTIPART_CHUNK_COUNT: usize = 3;

const WIRE_LISTENER_STOP: &str = "STOP";

const WIRE_LISTENER_READ_TIMEOUT: Duration = Duration::from_secs(5);

const DOT_SEGMENT_REJECTION: &str = "in its request path. The HTTP client resolves dot segments";

const KEY_TOKENS: [&str; 19] = [
    "a", ".", "..", "...", "%2e", "%2E%2e", ".%2e", "a..b", ".hidden", "x.", "\\", "..\\", "\\..",
    " ..", ".. ", "\t", "?", "#", "..\u{a0}",
];

pub(crate) const BUCKET_TOKENS: [&str; 17] = [
    ".", "..", "%2e", "%2E", ".%2e", "%2e.", "%2e%2e", "%2E%2e", "..\t", "...", "a..b", "%2e%2",
    "..%2f", "%2f", "x.", ".hidden", "bucket",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StorageMethod {
    Exists,
    Metadata,
    Read,
    Reader,
    Write,
    WriteNew,
    Writer,
    MultipartWriter,
    Delete,
    DeletePrefix,
    List,
}

pub(crate) const STORAGE_METHODS: [StorageMethod; 11] = [
    StorageMethod::Exists,
    StorageMethod::Metadata,
    StorageMethod::Read,
    StorageMethod::Reader,
    StorageMethod::Write,
    StorageMethod::WriteNew,
    StorageMethod::Writer,
    StorageMethod::MultipartWriter,
    StorageMethod::Delete,
    StorageMethod::DeletePrefix,
    StorageMethod::List,
];

fn multipart_chunk() -> Bytes {
    static CHUNK: OnceLock<Bytes> = OnceLock::new();
    CHUNK
        .get_or_init(|| Bytes::from(vec![0_u8; MULTIPART_CHUNK_BYTES]))
        .clone()
}

pub(crate) async fn call_storage_method(
    storage: &OpenDalStorage,
    method: StorageMethod,
    location: &str,
) -> iceberg::Result<()> {
    match method {
        StorageMethod::Exists => storage.exists(location).await.map(|_| ()),
        StorageMethod::Metadata => storage.metadata(location).await.map(|_| ()),
        StorageMethod::Read => storage.read(location).await.map(|_| ()),
        StorageMethod::Reader => storage.reader(location).await?.read(0..1).await.map(|_| ()),
        StorageMethod::Write => storage.write(location, Bytes::from_static(b"a")).await,
        StorageMethod::WriteNew => storage.write_new(location, Bytes::from_static(b"a")).await,
        StorageMethod::Writer => {
            let mut writer = storage.writer(location).await?;
            writer.write(Bytes::from_static(b"a")).await?;
            writer.write(Bytes::from_static(b"b")).await?;
            writer.close().await
        }
        StorageMethod::MultipartWriter => {
            let mut writer = storage.writer(location).await?;
            for _ in 0..MULTIPART_CHUNK_COUNT {
                writer.write(multipart_chunk()).await?;
            }
            writer.close().await
        }
        StorageMethod::Delete => storage.delete(location).await,
        StorageMethod::DeletePrefix => storage.delete_prefix(location).await,
        StorageMethod::List => storage.list(location).await.map(|_| ()),
    }
}

fn with_trailing_slash(relative_path: &str) -> String {
    if relative_path.ends_with('/') {
        relative_path.to_string()
    } else {
        format!("{relative_path}/")
    }
}

pub(crate) async fn replay_on_operator(
    operator: &Operator,
    method: StorageMethod,
    relative_path: &str,
) -> opendal::Result<()> {
    match method {
        StorageMethod::Exists => operator.exists(relative_path).await.map(|_| ()),
        StorageMethod::Metadata => operator.stat(relative_path).await.map(|_| ()),
        StorageMethod::Read => operator.read(relative_path).await.map(|_| ()),
        StorageMethod::Reader => operator
            .reader(relative_path)
            .await?
            .read(0..1)
            .await
            .map(|_| ()),
        StorageMethod::Write => operator
            .write(relative_path, Bytes::from_static(b"a"))
            .await
            .map(|_| ()),
        StorageMethod::WriteNew => {
            let created = operator
                .write_with(relative_path, Bytes::from_static(b"a"))
                .if_not_exists(true)
                .await;
            match created {
                Err(error) if error.kind() == opendal::ErrorKind::Unsupported => {
                    operator.exists(relative_path).await?;
                    operator
                        .write(relative_path, Bytes::from_static(b"a"))
                        .await
                        .map(|_| ())
                }
                other => other.map(|_| ()),
            }
        }
        StorageMethod::Writer => {
            let mut writer = operator.writer(relative_path).await?;
            writer.write(Bytes::from_static(b"a")).await?;
            writer.write(Bytes::from_static(b"b")).await?;
            writer.close().await.map(|_| ())
        }
        StorageMethod::MultipartWriter => {
            let mut writer = operator.writer(relative_path).await?;
            for _ in 0..MULTIPART_CHUNK_COUNT {
                writer.write(multipart_chunk()).await?;
            }
            writer.close().await.map(|_| ())
        }
        StorageMethod::Delete => operator.delete(relative_path).await,
        StorageMethod::DeletePrefix => {
            operator
                .remove_all(&with_trailing_slash(relative_path))
                .await
        }
        StorageMethod::List => {
            let list_root = if relative_path.is_empty() {
                String::new()
            } else {
                with_trailing_slash(relative_path)
            };
            operator
                .list_with(&list_root)
                .recursive(true)
                .await
                .map(|_| ())
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RecordedRequest {
    pub(crate) method: String,
    pub(crate) uri: String,
    pub(crate) built_path: String,
}

impl RecordedRequest {
    pub(crate) fn wire_path(&self) -> String {
        match url::Url::parse(&self.uri) {
            Ok(url) => url.path().to_string(),
            Err(error) => format!("<the http client cannot parse the uri: {error}>"),
        }
    }

    pub(crate) fn is_path_sent_unchanged(&self) -> bool {
        self.wire_path() == self.built_path
    }
}

#[derive(Clone, Default)]
pub(crate) struct RequestRecorder {
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
}

impl HttpFetch for RequestRecorder {
    async fn fetch(
        &self,
        request: http::Request<Buffer>,
    ) -> opendal::Result<http::Response<HttpBody>> {
        self.requests
            .lock()
            .expect("request recorder lock is not poisoned")
            .push(RecordedRequest {
                method: request.method().to_string(),
                uri: request.uri().to_string(),
                built_path: request.uri().path().to_string(),
            });
        Err(opendal::Error::new(
            opendal::ErrorKind::NotFound,
            "the request recorder sends no request",
        ))
    }
}

impl RequestRecorder {
    pub(crate) fn client(&self) -> HttpClient {
        HttpClient::with(self.clone())
    }

    pub(crate) fn take(&self) -> Vec<RecordedRequest> {
        std::mem::take(
            &mut *self
                .requests
                .lock()
                .expect("request recorder lock is not poisoned"),
        )
    }
}

pub(crate) fn route_cached_operators<K: Eq + std::hash::Hash>(
    operator_cache: &OperatorCache<K>,
    client: &HttpClient,
) -> usize {
    let mut cached = operator_cache
        .inner
        .lock()
        .expect("operator cache lock is not poisoned");
    for operator in cached.values_mut() {
        *operator = operator.clone().layer(HttpClientLayer::new(client.clone()));
    }
    cached.len()
}

pub(crate) fn is_dot_segment_rejection(error: &iceberg::Error) -> bool {
    error.kind() == ErrorKind::DataInvalid && error.message().contains(DOT_SEGMENT_REJECTION)
}

pub(crate) fn generated_keys() -> Vec<String> {
    let mut sequences: Vec<String> = KEY_TOKENS.iter().map(|token| token.to_string()).collect();
    for first in KEY_TOKENS {
        for second in KEY_TOKENS {
            sequences.push(format!("{first}/{second}"));
        }
    }
    sequences
        .into_iter()
        .flat_map(|sequence| {
            [
                sequence.clone(),
                format!("{sequence}/"),
                format!("a/{sequence}/b.parquet"),
            ]
        })
        .collect()
}

fn describe_requests(requests: &[RecordedRequest]) -> String {
    requests
        .iter()
        .map(|request| {
            format!(
                "{} {} built {:?} sent {:?}",
                request.method,
                request.uri,
                request.built_path,
                request.wire_path()
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

pub(crate) enum LocationOutcome {
    Rejected,
    Accepted { request_count: usize },
}

pub(crate) async fn check_location_is_rejected_or_sent_unchanged(
    storage: &OpenDalStorage,
    recorder: &RequestRecorder,
    location: &str,
    violations: &mut Vec<String>,
) -> LocationOutcome {
    let mut rejected_methods = Vec::new();
    let mut request_count = 0;
    for method in STORAGE_METHODS {
        recorder.take();
        let result = call_storage_method(storage, method, location).await;
        let requests = recorder.take();
        request_count += requests.len();
        if result.as_ref().is_err_and(is_dot_segment_rejection) {
            rejected_methods.push(method);
        }
        if !requests.iter().all(RecordedRequest::is_path_sent_unchanged) {
            violations.push(format!(
                "{location:?} {method:?} sent a changed path: {}",
                describe_requests(&requests)
            ));
        }
    }
    if rejected_methods.is_empty() {
        return LocationOutcome::Accepted { request_count };
    }
    if rejected_methods.len() != STORAGE_METHODS.len() || request_count != 0 {
        violations.push(format!(
            "{location:?} was rejected only by {rejected_methods:?}, with {request_count} requests"
        ));
    }
    LocationOutcome::Rejected
}

pub(crate) async fn check_replay_changes_a_path(
    operator: &Operator,
    recorder: &RequestRecorder,
    location: &str,
    relative_path: &str,
    violations: &mut Vec<String>,
) {
    let mut requests = Vec::new();
    for method in STORAGE_METHODS {
        recorder.take();
        let _ = replay_on_operator(operator, method, relative_path).await;
        requests.extend(recorder.take());
    }
    if requests.iter().all(RecordedRequest::is_path_sent_unchanged) {
        violations.push(format!(
            "{location:?} was rejected, but every request keeps its path: {}",
            describe_requests(&requests)
        ));
    }
}

pub(crate) fn assert_no_violations(violations: &[String], checked_locations: usize) {
    assert!(
        violations.is_empty(),
        "{} violations in {checked_locations} locations, first ones: {:#?}",
        violations.len(),
        violations.iter().take(8).collect::<Vec<_>>()
    );
}

pub(crate) async fn check_generated_keys<K: Eq + std::hash::Hash>(
    storage: &OpenDalStorage,
    operator_cache: &OperatorCache<K>,
    location_root: &str,
    unchecked_relative_path: impl Fn(&str) -> String,
) -> usize {
    let recorder = RequestRecorder::default();
    let seed_location = format!("{location_root}/seed.parquet");
    storage
        .create_operator(&seed_location)
        .expect("the seed location resolves");
    assert_eq!(
        route_cached_operators(operator_cache, &recorder.client()),
        1
    );
    let (operator, _) = storage
        .create_operator(&seed_location)
        .expect("the seed location resolves");
    let keys = generated_keys();
    let mut violations = Vec::new();
    let mut rejected = 0;
    for key in &keys {
        let location = format!("{location_root}/{key}");
        let outcome = check_location_is_rejected_or_sent_unchanged(
            storage,
            &recorder,
            &location,
            &mut violations,
        )
        .await;
        match outcome {
            LocationOutcome::Rejected => {
                rejected += 1;
                let relative_path = unchecked_relative_path(&location);
                check_replay_changes_a_path(
                    &operator,
                    &recorder,
                    &location,
                    &relative_path,
                    &mut violations,
                )
                .await;
            }
            LocationOutcome::Accepted { request_count: 0 } => {
                violations.push(format!("{location:?} was accepted but sent no request"));
            }
            LocationOutcome::Accepted { .. } => {}
        }
    }
    assert_no_violations(&violations, keys.len());
    assert!(
        rejected > 0 && rejected < keys.len(),
        "{rejected} of {} generated keys are rejected",
        keys.len()
    );
    rejected
}

pub(crate) async fn check_generated_buckets<K: Eq + std::hash::Hash>(
    new_storage: impl Fn() -> (OpenDalStorage, OperatorCache<K>),
    location_with_bucket: impl Fn(&str) -> String,
    unchecked_operator_and_relative_path: impl Fn(&str) -> (Operator, String),
) -> usize {
    let mut violations = Vec::new();
    let mut rejected = 0;
    let mut accepted_with_requests = 0;
    for bucket_token in BUCKET_TOKENS {
        let location = location_with_bucket(bucket_token);
        let recorder = RequestRecorder::default();
        let (storage, operator_cache) = new_storage();
        let _ = storage.create_operator(&location);
        route_cached_operators(&operator_cache, &recorder.client());
        let outcome = check_location_is_rejected_or_sent_unchanged(
            &storage,
            &recorder,
            &location,
            &mut violations,
        )
        .await;
        match outcome {
            LocationOutcome::Rejected => {
                rejected += 1;
                let (operator, relative_path) = unchecked_operator_and_relative_path(&location);
                let operator = operator.layer(HttpClientLayer::new(recorder.client()));
                check_replay_changes_a_path(
                    &operator,
                    &recorder,
                    &location,
                    &relative_path,
                    &mut violations,
                )
                .await;
            }
            LocationOutcome::Accepted { request_count: 0 } => {}
            LocationOutcome::Accepted { .. } => accepted_with_requests += 1,
        }
    }
    assert_no_violations(&violations, BUCKET_TOKENS.len());
    assert!(
        accepted_with_requests > 0,
        "no accepted bucket sent a request"
    );
    rejected
}

pub(crate) async fn assert_every_method_rejects_before_any_request(
    storage: &OpenDalStorage,
    recorder: &RequestRecorder,
    location: &str,
    segment: &str,
) {
    for method in STORAGE_METHODS {
        recorder.take();
        let result = call_storage_method(storage, method, location).await;
        let requests = recorder.take();
        assert!(
            requests.is_empty(),
            "{method:?} sent a request for {location:?}: {}",
            describe_requests(&requests)
        );
        let Err(error) = result else {
            panic!("{method:?} accepted {location:?}");
        };
        assert!(is_dot_segment_rejection(&error), "{method:?}: {error}");
        assert!(
            error.message().starts_with("Location ")
                && error.message().contains(&format!(
                    " has the dot segment {segment:?} in its request path."
                )),
            "{method:?}: {error}"
        );
    }
}

pub(crate) type ListingResponder = fn(&str) -> Option<(&'static str, String)>;

pub(crate) struct WireListener {
    address: SocketAddr,
    request_lines: Arc<Mutex<Vec<String>>>,
    accept_thread: Option<JoinHandle<()>>,
}

fn read_request_line(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        match stream.read(&mut byte) {
            Ok(0) | Err(_) => break,
            Ok(_) => head.push(byte[0]),
        }
    }
    let head = String::from_utf8_lossy(&head).to_string();
    let body_length = head
        .lines()
        .find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .and_then(|length| length.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let mut body = vec![0_u8; body_length];
    let _ = stream.read_exact(&mut body);
    head.lines().next().unwrap_or_default().to_string()
}

fn wire_response(request_line: &str, listing: ListingResponder) -> String {
    match listing(request_line) {
        Some((content_type, body)) => format!(
            "HTTP/1.1 200 OK\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        ),
        None => {
            "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string()
        }
    }
}

fn no_listing(_request_line: &str) -> Option<(&'static str, String)> {
    None
}

impl WireListener {
    pub(crate) fn start() -> Self {
        Self::start_with(no_listing)
    }

    pub(crate) fn start_with(listing: ListingResponder) -> Self {
        let listener =
            TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind the wire listener port");
        let address = listener
            .local_addr()
            .expect("the wire listener has a local address");
        let request_lines = Arc::new(Mutex::new(Vec::new()));
        let recorded_lines = request_lines.clone();
        let accept_thread = std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else {
                    continue;
                };
                let _ = stream.set_read_timeout(Some(WIRE_LISTENER_READ_TIMEOUT));
                let request_line = read_request_line(&mut stream);
                if request_line == WIRE_LISTENER_STOP {
                    break;
                }
                let response = wire_response(&request_line, listing);
                recorded_lines
                    .lock()
                    .expect("wire listener lock is not poisoned")
                    .push(request_line);
                let _ = stream.write_all(response.as_bytes());
            }
        });
        Self {
            address,
            request_lines,
            accept_thread: Some(accept_thread),
        }
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    pub(crate) fn request_lines(&self) -> Vec<String> {
        self.request_lines
            .lock()
            .expect("wire listener lock is not poisoned")
            .clone()
    }

    pub(crate) fn take_request_lines(&self) -> Vec<String> {
        std::mem::take(
            &mut *self
                .request_lines
                .lock()
                .expect("wire listener lock is not poisoned"),
        )
    }
}

impl Drop for WireListener {
    fn drop(&mut self) {
        if let Ok(mut stream) = TcpStream::connect(self.address) {
            let _ = stream.write_all(format!("{WIRE_LISTENER_STOP}\r\n\r\n").as_bytes());
        }
        if let Some(accept_thread) = self.accept_thread.take() {
            let _ = accept_thread.join();
        }
    }
}

pub(crate) const ESCAPING_LISTED_KEY: &str = "warehouse/t/../../../other/victim.parquet";

pub(crate) const CLEAN_LISTED_KEY: &str = "warehouse/u/clean.parquet";

#[cfg(any(feature = "opendal-s3", feature = "opendal-oss"))]
pub(crate) const OUTSIDE_LISTED_KEY: &str = "other/secret.parquet";

#[cfg(any(feature = "opendal-s3", feature = "opendal-oss"))]
pub(crate) const SIBLING_LISTED_KEY: &str = "warehouse/wx/secret.parquet";

#[cfg(feature = "opendal-azdls")]
pub(crate) const OUTSIDE_LISTED_DIRECTORY: &str = "warehouse/v/../../other";

fn listed_directory(request_line: &str, prefix_marker: &str) -> Option<&'static str> {
    let lists = |directory: &str| {
        request_line.contains(&format!("{prefix_marker}{directory} "))
            || request_line.contains(&format!("{prefix_marker}{directory}&"))
            || request_line.contains(&format!("{prefix_marker}{directory}/"))
            || request_line.contains(&format!("{prefix_marker}{directory}%2F"))
    };
    [
        "warehouse/v/../../other",
        "warehouse/t",
        "warehouse/u",
        "warehouse/v",
        "warehouse/w",
        "warehouse%2Ft",
        "warehouse%2Fu",
        "warehouse%2Fv",
        "warehouse%2Fw",
    ]
    .into_iter()
    .find(|directory| lists(directory))
    .map(|directory| match directory {
        "warehouse%2Ft" => "warehouse/t",
        "warehouse%2Fu" => "warehouse/u",
        "warehouse%2Fv" => "warehouse/v",
        "warehouse%2Fw" => "warehouse/w",
        other => other,
    })
}

fn listed_key(directory: &str) -> Option<&'static str> {
    match directory {
        "warehouse/t" => Some(ESCAPING_LISTED_KEY),
        "warehouse/u" => Some(CLEAN_LISTED_KEY),
        _ => None,
    }
}

#[cfg(any(feature = "opendal-s3", feature = "opendal-oss"))]
pub(crate) fn object_store_listing(request_line: &str) -> Option<(&'static str, String)> {
    if !request_line.starts_with("GET ") || !request_line.contains("list-type=2") {
        return None;
    }
    let directory = listed_directory(request_line, "prefix=")?;
    let key = match directory {
        "warehouse/v" => OUTSIDE_LISTED_KEY,
        "warehouse/w" => SIBLING_LISTED_KEY,
        other => listed_key(other)?,
    };
    Some((
        "application/xml",
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>bucket</Name>\
             <KeyCount>1</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>\
             <Contents><Key>{key}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
             <ETag>&quot;e&quot;</ETag><Size>0</Size></Contents></ListBucketResult>"
        ),
    ))
}

#[cfg(feature = "opendal-gcs")]
pub(crate) fn gcs_listing(request_line: &str) -> Option<(&'static str, String)> {
    if !request_line.starts_with("GET /storage/v1/b/bucket/o?") {
        return None;
    }
    let name = listed_key(listed_directory(request_line, "prefix=")?)?;
    Some((
        "application/json",
        format!(
            "{{\"items\":[{{\"name\":\"{name}\",\"size\":\"0\",\
             \"updated\":\"2026-01-01T00:00:00Z\",\"generation\":\"1\"}}]}}"
        ),
    ))
}

#[cfg(feature = "opendal-azdls")]
fn azdls_paths(entries: &[(&str, bool)]) -> String {
    let paths: Vec<String> = entries
        .iter()
        .map(|(name, is_directory)| {
            format!(
                "{{\"contentLength\":\"0\",\"etag\":\"e\",\"isDirectory\":\"{is_directory}\",\
                 \"lastModified\":\"Thu, 01 Jan 2026 00:00:00 GMT\",\"name\":\"{name}\"}}"
            )
        })
        .collect();
    format!("{{\"paths\":[{}]}}", paths.join(","))
}

#[cfg(feature = "opendal-azdls")]
pub(crate) fn azdls_listing(request_line: &str) -> Option<(&'static str, String)> {
    if !request_line.starts_with("GET ") || !request_line.contains("resource=filesystem") {
        return None;
    }
    let body = match listed_directory(request_line, "directory=")? {
        OUTSIDE_LISTED_DIRECTORY => azdls_paths(&[
            ("other/secret1.parquet", false),
            ("other/secret2.parquet", false),
        ]),
        "warehouse/v" => azdls_paths(&[(OUTSIDE_LISTED_DIRECTORY, true)]),
        other => azdls_paths(&[(listed_key(other)?, false)]),
    };
    Some(("application/json", body))
}

pub(crate) async fn check_listed_path_is_rejected_before_it_reaches_the_wire(
    storage: &OpenDalStorage,
    listener: &WireListener,
    method: StorageMethod,
    prefix_root: &str,
    listed_directory: &str,
    expected_message: &str,
    clean_request_line: &str,
) {
    check_listing_is_rejected_before_it_reaches_the_wire(
        storage,
        listener,
        method,
        &format!("{prefix_root}/{listed_directory}/"),
        expected_message,
        &format!("{prefix_root}/u/"),
        clean_request_line,
    )
    .await;
}

pub(crate) async fn check_listing_is_rejected_before_it_reaches_the_wire(
    storage: &OpenDalStorage,
    listener: &WireListener,
    method: StorageMethod,
    rejected_prefix: &str,
    expected_message: &str,
    clean_prefix: &str,
    clean_request_line: &str,
) {
    let result = call_storage_method(storage, method, rejected_prefix).await;

    let request_lines = listener.take_request_lines();
    assert!(
        !request_lines
            .iter()
            .any(|line| line.contains("victim") || line.contains("secret")),
        "{method:?} of {rejected_prefix} sent a request for a listed path: {request_lines:?}"
    );
    let Err(error) = result else {
        panic!("{method:?} of {rejected_prefix} accepted the listing: {request_lines:?}");
    };
    assert_eq!(error.kind(), ErrorKind::DataInvalid, "{error}");
    assert!(error.message().starts_with(expected_message), "{error}");

    let _ = call_storage_method(storage, method, clean_prefix).await;
    let request_lines = listener.take_request_lines();
    assert!(
        request_lines
            .iter()
            .any(|line| line.starts_with(clean_request_line)),
        "the clean listed key did not reach the listener as {clean_request_line:?}: {request_lines:?}"
    );
}

pub(crate) const REFUSED_TEST_HOST: &str = "the test HTTP client refuses host";

struct HostGuardedClient {
    allowed_hosts: Vec<String>,
    client: reqwest::Client,
}

impl HttpFetch for HostGuardedClient {
    async fn fetch(
        &self,
        request: http::Request<Buffer>,
    ) -> opendal::Result<http::Response<HttpBody>> {
        let host = request.uri().host().unwrap_or_default();
        let is_loopback_address = host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback());
        if !is_loopback_address && !self.allowed_hosts.iter().any(|allowed| allowed == host) {
            return Err(opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                format!(
                    "{REFUSED_TEST_HOST} {host:?}; it routes only {:?} and loopback addresses",
                    self.allowed_hosts
                ),
            ));
        }
        HttpFetch::fetch(&self.client, request).await
    }
}

pub(crate) fn plain_http_client(resolved_hosts: &[&str], address: SocketAddr) -> HttpClient {
    let builder = resolved_hosts.iter().fold(
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none()),
        |builder, host| builder.resolve(host, address),
    );
    HttpClient::with(HostGuardedClient {
        allowed_hosts: resolved_hosts.iter().map(|host| host.to_string()).collect(),
        client: builder.build().expect("the test http client builds"),
    })
}
