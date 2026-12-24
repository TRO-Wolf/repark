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

use std::collections::{BTreeMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const RECORDED_HEADERS: [&str; 17] = [
    "range",
    "if-none-match",
    "if-match",
    "content-length",
    "content-md5",
    "content-type",
    "transfer-encoding",
    "expect",
    "x-amz-content-sha256",
    "x-amz-server-side-encryption",
    "x-amz-server-side-encryption-aws-kms-key-id",
    "x-amz-server-side-encryption-customer-algorithm",
    "x-amz-server-side-encryption-customer-key-md5",
    "x-amz-checksum-crc32c",
    "x-amz-checksum-crc32",
    "x-amz-checksum-sha256",
    "x-amz-request-payer",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seen {
    pub method: String,
    pub path: String,
    pub query: String,
    pub headers: BTreeMap<String, String>,
    pub signed_with: Option<String>,
    pub signed_region: Option<String>,
    pub token: bool,
    pub body_len: usize,
}

impl Seen {
    pub fn line(&self) -> String {
        let mut text = format!("{} {}", self.method, self.path);
        if !self.query.is_empty() {
            text.push('?');
            text.push_str(&self.query);
        }
        for (name, value) in &self.headers {
            if name == "content-length" || name == "x-amz-content-sha256" {
                continue;
            }
            text.push_str(&format!(" [{name}: {value}]"));
        }
        text
    }
}

#[derive(Clone, Debug)]
pub enum Action {
    Status(u16, String),
    Reset,
    LostReply,
    Hang(Duration),
}

#[derive(Clone, Debug)]
pub struct Fault {
    pub method: &'static str,
    pub path_has: String,
    pub query_has: &'static str,
    pub times: usize,
    pub action: Action,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Vec<u8>>,
    uploads: BTreeMap<String, BTreeMap<u32, Vec<u8>>>,
    seen: Vec<Seen>,
    faults: VecDeque<Fault>,
    once_buckets: Vec<String>,
    next_upload: u64,
    sts: Vec<String>,
}

pub struct FakeS3 {
    pub address: SocketAddr,
    state: Arc<Mutex<State>>,
}

struct Request {
    method: String,
    path: String,
    query: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let Ok(value) = u8::from_str_radix(&text[index + 1..index + 3], 16)
        {
            out.push(value);
            index += 3;
            continue;
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_value(query: &str, name: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        (key == name).then(|| decode(value))
    })
}

fn has_query(query: &str, name: &str) -> bool {
    query
        .split('&')
        .any(|pair| pair == name || pair.split_once('=').map_or(pair, |(key, _)| key) == name)
}

fn read_request(reader: &mut BufReader<TcpStream>) -> Option<Request> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let mut words = line.split_whitespace();
    let method = words.next()?.to_string();
    let target = words.next()?.to_string();
    let mut headers = BTreeMap::new();
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).ok()? == 0 {
            return None;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let mut body = Vec::new();
    if headers
        .get("transfer-encoding")
        .is_some_and(|value| value.contains("chunked"))
    {
        loop {
            let mut size = String::new();
            reader.read_line(&mut size).ok()?;
            let length = usize::from_str_radix(size.trim().split(';').next()?, 16).ok()?;
            let mut chunk = vec![0_u8; length + 2];
            reader.read_exact(&mut chunk).ok()?;
            if length == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..length]);
        }
    } else if let Some(length) = headers.get("content-length") {
        let length: usize = length.parse().ok()?;
        body = vec![0_u8; length];
        reader.read_exact(&mut body).ok()?;
    }
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    Some(Request {
        method,
        path: path.to_string(),
        query: query.to_string(),
        headers,
        body,
    })
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn xml_unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn error_body(code: &str, message: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message><Resource>/r</Resource><RequestId>REQ1</RequestId></Error>"
    )
}

pub fn s3_error(status: u16, code: &str, message: &str) -> Action {
    Action::Status(status, error_body(code, message))
}

struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

fn reply(status: u16, body: impl Into<Vec<u8>>) -> Reply {
    Reply {
        status,
        headers: Vec::new(),
        body: body.into(),
    }
}

const STS_CREDENTIALS: &str = "<Credentials><AccessKeyId>{key}</AccessKeyId><SecretAccessKey>sts-secret</SecretAccessKey><SessionToken>sts-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials>";

impl State {
    fn security_token(&mut self, body: &[u8]) -> Reply {
        let form = String::from_utf8_lossy(body).into_owned();
        self.sts.push(form.clone());
        let (action, key) = if has_query(&form, "Action=AssumeRoleWithWebIdentity") {
            ("AssumeRoleWithWebIdentity", "probe-web-identity-key")
        } else if has_query(&form, "Action=AssumeRole") {
            ("AssumeRole", "probe-assumed-role-key")
        } else {
            return reply(400, error_body("InvalidAction", "unknown STS action"));
        };
        let credentials = STS_CREDENTIALS.replace("{key}", key);
        reply(
            200,
            format!(
                "<{action}Response xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><{action}Result>{credentials}<AssumedRoleUser><Arn>arn:aws:sts::000000000000:assumed-role/probe-role/probe</Arn><AssumedRoleId>AROAPROBE:probe</AssumedRoleId></AssumedRoleUser></{action}Result></{action}Response>"
            ),
        )
    }

    fn answer(&mut self, request: &Request) -> Reply {
        let decoded = decode(&request.path);
        let trimmed = decoded.trim_start_matches('/');
        let (bucket, key) = trimmed.split_once('/').unwrap_or((trimmed, ""));
        let full = format!("{bucket}/{key}");
        if trimmed.is_empty() && request.method == "POST" {
            return self.security_token(&request.body);
        }
        if key.is_empty() {
            if request.method == "GET" && has_query(&request.query, "list-type") {
                return self.listing(bucket, &request.query);
            }
            if request.method == "POST" && has_query(&request.query, "delete") {
                return self.delete_batch(bucket, &request.body);
            }
            return reply(501, error_body("NotImplemented", "bucket request"));
        }
        if request.method == "POST" && has_query(&request.query, "uploads") {
            self.next_upload += 1;
            let id = format!("upload-{}", self.next_upload);
            self.uploads.insert(id.clone(), BTreeMap::new());
            return reply(
                200,
                format!(
                    "<InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>",
                    xml_escape(key)
                ),
            );
        }
        if let Some(id) = query_value(&request.query, "uploadId") {
            return self.multipart(&request.method, &id, &full, &request.query, &request.body);
        }
        match request.method.as_str() {
            "HEAD" => match self.objects.get(&full) {
                Some(object) => Reply {
                    status: 200,
                    headers: described(object.len()),
                    body: Vec::new(),
                },
                None => reply(404, Vec::new()),
            },
            "GET" => self.get(&full, request.headers.get("range")),
            "PUT" => {
                let once = request
                    .headers
                    .get("if-none-match")
                    .is_some_and(|value| value == "*")
                    || self.once_buckets.iter().any(|once| once == bucket);
                if once && self.objects.contains_key(&full) {
                    return reply(
                        412,
                        error_body(
                            "PreconditionFailed",
                            "At least one of the preconditions you specified did not hold",
                        ),
                    );
                }
                self.objects.insert(full, request.body.clone());
                Reply {
                    status: 200,
                    headers: vec![("etag".to_string(), "\"e\"".to_string())],
                    body: Vec::new(),
                }
            }
            "DELETE" => {
                self.objects.remove(&full);
                reply(204, Vec::new())
            }
            _ => reply(501, error_body("NotImplemented", "method")),
        }
    }

    fn get(&self, full: &str, range: Option<&String>) -> Reply {
        let Some(object) = self.objects.get(full) else {
            return reply(
                404,
                error_body("NoSuchKey", "The specified key does not exist."),
            );
        };
        let Some(range) = range else {
            return Reply {
                status: 200,
                headers: described(object.len()),
                body: object.clone(),
            };
        };
        let length = object.len();
        let (first, last) = range
            .trim_start_matches("bytes=")
            .split_once('-')
            .unwrap_or(("", ""));
        let start = if first.is_empty() {
            length.saturating_sub(last.parse().unwrap_or(0))
        } else {
            first.parse().unwrap_or(0)
        };
        if start >= length {
            return reply(
                416,
                error_body("InvalidRange", "The requested range is not satisfiable"),
            );
        }
        let end = if !first.is_empty() && !last.is_empty() {
            last.parse::<usize>().unwrap_or(length - 1).min(length - 1)
        } else {
            length - 1
        };
        let mut headers = described(end + 1 - start);
        headers.push((
            "content-range".to_string(),
            format!("bytes {start}-{end}/{length}"),
        ));
        Reply {
            status: 206,
            headers,
            body: object[start..=end].to_vec(),
        }
    }

    fn multipart(&mut self, method: &str, id: &str, full: &str, query: &str, body: &[u8]) -> Reply {
        match method {
            "PUT" => {
                let number: u32 = query_value(query, "partNumber")
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(0);
                match self.uploads.get_mut(id) {
                    Some(parts) => {
                        parts.insert(number, body.to_vec());
                        Reply {
                            status: 200,
                            headers: vec![("etag".to_string(), format!("\"part-{number}\""))],
                            body: Vec::new(),
                        }
                    }
                    None => reply(404, error_body("NoSuchUpload", "no upload")),
                }
            }
            "POST" => match self.uploads.remove(id) {
                Some(parts) => {
                    let joined: Vec<u8> = parts.into_values().flatten().collect();
                    self.objects.insert(full.to_string(), joined);
                    reply(
                        200,
                        "<CompleteMultipartUploadResult><ETag>\"m\"</ETag></CompleteMultipartUploadResult>",
                    )
                }
                None => reply(404, error_body("NoSuchUpload", "no upload")),
            },
            "DELETE" => {
                self.uploads.remove(id);
                reply(204, Vec::new())
            }
            _ => reply(501, error_body("NotImplemented", "multipart")),
        }
    }

    fn listing(&self, bucket: &str, query: &str) -> Reply {
        let prefix = query_value(query, "prefix").unwrap_or_default();
        let after = query_value(query, "continuation-token")
            .or_else(|| query_value(query, "start-after"))
            .unwrap_or_default();
        let page: usize = query_value(query, "max-keys")
            .and_then(|n| n.parse().ok())
            .unwrap_or(1000)
            .min(1000);
        let root = format!("{bucket}/");
        let keys: Vec<(&String, &Vec<u8>)> = self
            .objects
            .iter()
            .filter_map(|(full, object)| full.strip_prefix(&root).map(|key| (full, object, key)))
            .filter(|(_, _, key)| key.starts_with(&prefix) && key.as_bytes() > after.as_bytes())
            .map(|(full, object, _)| (full, object))
            .collect();
        let shown = &keys[..keys.len().min(page)];
        let truncated = keys.len() > page;
        let mut body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult><Name>{bucket}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{page}</MaxKeys><IsTruncated>{truncated}</IsTruncated>",
            xml_escape(&prefix),
            shown.len()
        );
        if truncated {
            let last = shown
                .last()
                .map(|(full, _)| full.strip_prefix(&root).unwrap_or(full))
                .unwrap_or_default();
            body.push_str(&format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                xml_escape(last)
            ));
        }
        for (full, object) in shown {
            let key = full.strip_prefix(&root).unwrap_or(full);
            body.push_str(&format!(
                "<Contents><Key>{}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>\"e\"</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                xml_escape(key),
                object.len()
            ));
        }
        body.push_str("</ListBucketResult>");
        reply(200, body)
    }

    fn delete_batch(&mut self, bucket: &str, body: &[u8]) -> Reply {
        let text = String::from_utf8_lossy(body);
        let mut deleted = String::new();
        for piece in text.split("<Key>").skip(1) {
            let key = xml_unescape(piece.split("</Key>").next().unwrap_or_default());
            self.objects.remove(&format!("{bucket}/{key}"));
            deleted.push_str(&format!(
                "<Deleted><Key>{}</Key></Deleted>",
                xml_escape(&key)
            ));
        }
        reply(200, format!("<DeleteResult>{deleted}</DeleteResult>"))
    }

    fn fault_for(&mut self, request: &Request) -> Option<Action> {
        let index = self.faults.iter().position(|fault| {
            fault.method == request.method
                && decode(&request.path).contains(&fault.path_has)
                && (fault.query_has.is_empty() || has_query(&request.query, fault.query_has))
        })?;
        let fault = self.faults.get_mut(index)?;
        let action = fault.action.clone();
        fault.times -= 1;
        if fault.times == 0 {
            self.faults.remove(index);
        }
        Some(action)
    }
}

fn described(length: usize) -> Vec<(String, String)> {
    vec![
        ("etag".to_string(), "\"e\"".to_string()),
        (
            "last-modified".to_string(),
            "Thu, 01 Jan 2026 00:00:00 GMT".to_string(),
        ),
        ("content-length".to_string(), length.to_string()),
        ("accept-ranges".to_string(), "bytes".to_string()),
    ]
}

fn write_reply(stream: &mut TcpStream, method: &str, reply: &Reply) -> std::io::Result<()> {
    let mut head = format!("HTTP/1.1 {} X\r\n", reply.status);
    let mut has_length = false;
    for (name, value) in &reply.headers {
        has_length |= name == "content-length";
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if !has_length {
        head.push_str(&format!("content-length: {}\r\n", reply.body.len()));
    }
    if reply.status >= 400 && !reply.body.is_empty() {
        head.push_str("content-type: application/xml\r\n");
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes())?;
    if method != "HEAD" {
        stream.write_all(&reply.body)?;
    }
    stream.flush()
}

fn serve(stream: TcpStream, state: Arc<Mutex<State>>) {
    let Ok(read_half) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(read_half);
    let mut stream = stream;
    while let Some(request) = read_request(&mut reader) {
        if request
            .headers
            .get("expect")
            .is_some_and(|value| value.eq_ignore_ascii_case("100-continue"))
        {
            let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        }
        let (fault, answer) = {
            let mut state = state.lock().expect("fake s3 state");
            let authorization = request
                .headers
                .get("authorization")
                .cloned()
                .unwrap_or_default();
            let signed_with = authorization
                .split("Credential=")
                .nth(1)
                .and_then(|rest| rest.split('/').next())
                .map(str::to_string);
            let signed_region = authorization
                .split("Credential=")
                .nth(1)
                .and_then(|rest| rest.split('/').nth(2))
                .map(str::to_string);
            let headers = RECORDED_HEADERS
                .iter()
                .filter_map(|name| {
                    request
                        .headers
                        .get(*name)
                        .map(|value| (name.to_string(), value.clone()))
                })
                .collect();
            state.seen.push(Seen {
                method: request.method.clone(),
                path: request.path.clone(),
                query: request.query.clone(),
                headers,
                signed_with,
                signed_region,
                token: request.headers.contains_key("x-amz-security-token"),
                body_len: request.body.len(),
            });
            let fault = state.fault_for(&request);
            let answer = match &fault {
                Some(Action::Status(status, body)) => Some(reply(*status, body.clone())),
                Some(Action::LostReply) => {
                    let _ = state.answer(&request);
                    None
                }
                Some(Action::Reset) | Some(Action::Hang(_)) => None,
                None => Some(state.answer(&request)),
            };
            (fault, answer)
        };
        match (fault, answer) {
            (Some(Action::Hang(time)), _) => {
                std::thread::sleep(time);
                return;
            }
            (_, Some(answer)) => {
                if write_reply(&mut stream, &request.method, &answer).is_err() {
                    return;
                }
            }
            _ => {
                let _ = stream.shutdown(std::net::Shutdown::Both);
                return;
            }
        }
    }
}

impl FakeS3 {
    pub fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind the fake s3");
        let address = listener.local_addr().expect("fake s3 address");
        let state = Arc::new(Mutex::new(State::default()));
        let served = Arc::clone(&state);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let _ = stream.set_nodelay(true);
                let state = Arc::clone(&served);
                std::thread::spawn(move || serve(stream, state));
            }
        });
        Self { address, state }
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.address)
    }

    pub fn put_object(&self, bucket: &str, key: &str, body: &[u8]) {
        self.state
            .lock()
            .expect("state")
            .objects
            .insert(format!("{bucket}/{key}"), body.to_vec());
    }

    pub fn object(&self, bucket: &str, key: &str) -> Option<Vec<u8>> {
        self.state
            .lock()
            .expect("state")
            .objects
            .get(&format!("{bucket}/{key}"))
            .cloned()
    }

    pub fn keys(&self, bucket: &str) -> Vec<String> {
        let root = format!("{bucket}/");
        self.state
            .lock()
            .expect("state")
            .objects
            .keys()
            .filter_map(|full| full.strip_prefix(&root).map(str::to_string))
            .collect()
    }

    pub fn take_once_bucket(&self, bucket: &str) {
        self.state
            .lock()
            .expect("state")
            .once_buckets
            .push(bucket.to_string());
    }

    pub fn fault(
        &self,
        method: &'static str,
        path_has: &str,
        query_has: &'static str,
        times: usize,
        action: Action,
    ) {
        self.state.lock().expect("state").faults.push_back(Fault {
            method,
            path_has: path_has.to_string(),
            query_has,
            times,
            action,
        });
    }

    pub fn clear_faults(&self) {
        self.state.lock().expect("state").faults.clear();
    }

    pub fn take_seen(&self) -> Vec<Seen> {
        std::mem::take(&mut self.state.lock().expect("state").seen)
    }

    pub fn take_sts(&self) -> Vec<String> {
        std::mem::take(&mut self.state.lock().expect("state").sts)
    }

    pub fn open_uploads(&self) -> usize {
        self.state.lock().expect("state").uploads.len()
    }
}
