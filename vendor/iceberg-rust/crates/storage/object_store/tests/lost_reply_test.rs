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

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use iceberg::io::{
    FileIOBuilder, S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT,
    S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
};
use iceberg::memory::{
    MEMORY_CATALOG_METADATA_NAMING, MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder,
};
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableCreation};
use iceberg_storage_object_store::S3StorageFactory;

const VERSION_FILE: &str = "/bucket/warehouse/ns/t/metadata/v2.metadata.json";

#[derive(Default)]
struct Bucket {
    objects: BTreeMap<String, Vec<u8>>,
    replies: Vec<(String, u16)>,
    cut_one_reply: bool,
}

struct ObjectStore {
    address: SocketAddr,
    bucket: Arc<Mutex<Bucket>>,
}

struct Request {
    method: String,
    path: String,
    only_if_absent: bool,
    body: Vec<u8>,
}

fn read_request(stream: &mut TcpStream) -> Option<Request> {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        match stream.read(&mut byte) {
            Ok(0) | Err(_) => return None,
            Ok(_) => head.push(byte[0]),
        }
    }
    let head = String::from_utf8_lossy(&head).to_lowercase();
    let header = |name: &str| {
        head.lines().find_map(|line| {
            line.strip_prefix(name)
                .map(|value| value.trim().to_string())
        })
    };
    let length = header("content-length:").map_or(0, |text| text.parse().expect("length"));
    let mut body = vec![0_u8; length];
    stream.read_exact(&mut body).ok()?;
    let mut words = head.split_whitespace();
    let method = words.next()?.to_string();
    let target = words.next()?.to_string();
    Some(Request {
        method,
        path: target.split('?').next()?.to_string(),
        only_if_absent: header("if-none-match:").is_some_and(|value| value == "*"),
        body,
    })
}

fn answer(bucket: &mut Bucket, request: Request) -> Option<(u16, Vec<u8>)> {
    let path = request.path;
    let (status, body) = match request.method.as_str() {
        "put" if request.only_if_absent && bucket.objects.contains_key(&path) => (
            412,
            b"<Error><Code>PreconditionFailed</Code></Error>".to_vec(),
        ),
        "put" => {
            bucket.objects.insert(path.clone(), request.body);
            if request.only_if_absent && std::mem::take(&mut bucket.cut_one_reply) {
                bucket.replies.push((path, 0));
                return None;
            }
            (200, Vec::new())
        }
        "get" | "head" => match bucket.objects.get(&path) {
            Some(object) => (200, object.clone()),
            None => (404, Vec::new()),
        },
        _ => (204, Vec::new()),
    };
    if request.only_if_absent {
        bucket.replies.push((path, status));
    }
    Some((status, body))
}

impl ObjectStore {
    fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
        let address = listener.local_addr().expect("address");
        let bucket = Arc::new(Mutex::new(Bucket::default()));
        let served = Arc::clone(&bucket);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let Some(request) = read_request(&mut stream) else {
                    continue;
                };
                let is_head = request.method == "head";
                let reply = answer(&mut served.lock().expect("bucket"), request);
                let Some((status, body)) = reply else {
                    continue;
                };
                let length = body.len();
                let head = format!(
                    "HTTP/1.1 {status} X\r\netag: \"e\"\r\ncontent-length: {length}\r\n\
                     last-modified: Thu, 01 Jan 2026 00:00:00 GMT\r\nconnection: close\r\n\r\n"
                );
                let _ = stream.write_all(head.as_bytes());
                if !is_head {
                    let _ = stream.write_all(&body);
                }
            }
        });
        Self { address, bucket }
    }

    fn properties(&self) -> HashMap<String, String> {
        let endpoint = format!("http://{}", self.address);
        [
            (S3_REGION, "us-east-1"),
            (S3_ACCESS_KEY_ID, "test-access-key"),
            (S3_SECRET_ACCESS_KEY, "test-secret-key"),
            (S3_DISABLE_CONFIG_LOAD, "true"),
            (S3_DISABLE_EC2_METADATA, "true"),
            (S3_PATH_STYLE_ACCESS, "true"),
            (S3_ENDPOINT, endpoint.as_str()),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
    }

    fn cut_the_next_reply(&self) {
        self.bucket.lock().expect("bucket").cut_one_reply = true;
    }

    fn conditional_puts(&self, path: &str) -> Vec<u16> {
        let bucket = self.bucket.lock().expect("bucket");
        let replies = bucket.replies.iter().filter(|(put, _)| put == path);
        replies.map(|(_, status)| *status).collect()
    }
}

fn factory() -> Arc<S3StorageFactory> {
    Arc::new(S3StorageFactory::new("s3"))
}

#[tokio::test]
async fn a_put_that_landed_is_sent_again_when_its_reply_is_lost() {
    let store = ObjectStore::start();
    let file_io = FileIOBuilder::new(factory())
        .with_props(store.properties())
        .build();
    store.cut_the_next_reply();
    let error = file_io
        .write_new("s3://bucket/a.json", Bytes::from_static(b"mine"))
        .await
        .expect_err("the second send meets the first");
    assert_eq!(error.kind(), ErrorKind::PreconditionFailed, "{error}");
    assert_eq!(store.conditional_puts("/bucket/a.json"), [0, 412]);
    let stored = file_io.new_input("s3://bucket/a.json").expect("input");
    assert_eq!(stored.read().await.expect("read"), "mine");
}

#[tokio::test]
async fn a_commit_whose_version_file_was_sent_twice_succeeds() {
    let store = ObjectStore::start();
    let mut properties = store.properties();
    properties.extend([
        (
            MEMORY_CATALOG_WAREHOUSE.to_string(),
            "s3://bucket/warehouse".to_string(),
        ),
        (
            MEMORY_CATALOG_METADATA_NAMING.to_string(),
            "hadoop".to_string(),
        ),
    ]);
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(factory())
        .load("memory", properties)
        .await
        .expect("catalog");
    let namespace = NamespaceIdent::new("ns".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .expect("schema");
    let creation = TableCreation::builder()
        .name("t".to_string())
        .schema(schema)
        .properties(HashMap::from([(
            "commit.retry.num-retries".to_string(),
            "0".to_string(),
        )]))
        .build();
    let table = catalog
        .create_table(&namespace, creation)
        .await
        .expect("table");

    store.cut_the_next_reply();
    let tx = Transaction::new(&table);
    let action = tx.update_table_properties().set("k".into(), "v".into());
    let committed = action
        .apply(tx)
        .expect("property")
        .commit(&catalog)
        .await
        .expect("the version file holds this commit");
    assert_eq!(store.conditional_puts(VERSION_FILE), [0, 412]);
    let location = "s3://bucket/warehouse/ns/t/metadata/v2.metadata.json";
    assert_eq!(committed.metadata_location(), Some(location));
    let loaded = catalog
        .load_table(table.identifier())
        .await
        .expect("the pointer follows the directory");
    assert_eq!(loaded.metadata_location(), Some(location));
}
