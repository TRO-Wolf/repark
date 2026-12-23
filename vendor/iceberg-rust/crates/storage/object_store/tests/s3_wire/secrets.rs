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
use std::error::Error as StdError;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use bytes::Bytes;
use iceberg_storage_object_store::{
    S3ClientSettings, S3Credentials, S3Encryption, S3Transport, build_s3_client,
};
use object_store::aws::AwsCredential;
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutPayload, StaticCredentialProvider};

use crate::fake_s3::{Action, FakeS3, s3_error};
use crate::{BUCKET, base_props, file_io, location, run, write_with};

const PLANTED_KEY: &str = "AKIAPLANTEDKEY000001";
const PLANTED_SECRET: &str = "PlantedSecretKey0000000000000000000000001";
const PLANTED_TOKEN: &str = "PlantedSessionToken000000000001";
const PLANTED_PASSWORD: &str = "PlantedEndpointPassword1";
const PLANTED: [&str; 4] = [PLANTED_KEY, PLANTED_SECRET, PLANTED_TOKEN, PLANTED_PASSWORD];

static CAPTURED: Mutex<Vec<String>> = Mutex::new(Vec::new());
static INSTALL: Once = Once::new();

struct Capture;

struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, " {}={:?}", field.name(), value);
    }
}

fn keep(line: String) {
    CAPTURED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(line);
}

impl tracing::Subscriber for Capture {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        let mut fields = Fields(String::new());
        span.record(&mut fields);
        keep(format!("span {}{}", span.metadata().name(), fields.0));
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, values: &tracing::span::Record<'_>) {
        let mut fields = Fields(String::new());
        values.record(&mut fields);
        keep(format!("record{}", fields.0));
    }

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        keep(format!(
            "{} {}{}",
            event.metadata().level(),
            event.metadata().target(),
            fields.0
        ));
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

struct LogCapture;

impl log::Log for LogCapture {
    fn enabled(&self, _metadata: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        keep(format!(
            "log {} {} {}",
            record.level(),
            record.target(),
            record.args()
        ));
    }

    fn flush(&self) {}
}

fn renderings(error: &(dyn StdError + 'static)) -> Vec<String> {
    let mut texts = vec![
        format!("{error}"),
        format!("{error:?}"),
        format!("{error:#?}"),
    ];
    let mut level = error.source();
    while let Some(source) = level {
        texts.push(format!("{source}"));
        texts.push(format!("{source:?}"));
        level = source.source();
    }
    texts
}

fn planted_props(server: &FakeS3) -> HashMap<String, String> {
    let mut props = base_props(server);
    props.insert(
        "s3.endpoint".to_string(),
        format!("http://probeuser:{PLANTED_PASSWORD}@{}", server.address),
    );
    props.insert("s3.access-key-id".to_string(), PLANTED_KEY.to_string());
    props.insert(
        "s3.secret-access-key".to_string(),
        PLANTED_SECRET.to_string(),
    );
    props.insert("s3.session-token".to_string(), PLANTED_TOKEN.to_string());
    props
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planted_credentials_reach_no_error_and_no_log_line_at_any_level() {
    INSTALL.call_once(|| {
        let _ = tracing::subscriber::set_global_default(Capture);
        let _ = log::set_logger(&LogCapture);
        log::set_max_level(log::LevelFilter::Trace);
    });
    let server = FakeS3::start();
    let io = file_io(planted_props(&server));
    server.put_object(BUCKET, "f.bin", &[7_u8; 100]);
    let input = io.new_input(location("f.bin")).expect("input");
    let mut texts: Vec<String> = Vec::new();
    let mut checked = 0;
    let faults: Vec<(&'static str, &str, &'static str, usize, Action)> = vec![
        (
            "GET",
            "f.bin",
            "",
            1,
            s3_error(403, "AccessDenied", "Access Denied"),
        ),
        (
            "GET",
            "f.bin",
            "",
            30,
            s3_error(503, "SlowDown", "Please reduce your request rate."),
        ),
        ("GET", "f.bin", "", 30, Action::Reset),
        ("HEAD", "f.bin", "", 1, Action::Status(404, String::new())),
        (
            "PUT",
            "o.bin",
            "",
            1,
            s3_error(
                412,
                "PreconditionFailed",
                "At least one of the preconditions you specified did not hold",
            ),
        ),
        ("PUT", "o.bin", "", 1, Action::Reset),
        (
            "DELETE",
            "f.bin",
            "",
            1,
            s3_error(403, "AccessDenied", "Access Denied"),
        ),
        (
            "GET",
            "bucket",
            "list-type",
            1,
            s3_error(405, "MethodNotAllowed", "not allowed"),
        ),
        (
            "PUT",
            "mp.bin",
            "partNumber=2",
            1,
            s3_error(500, "InternalError", "We encountered an internal error."),
        ),
    ];
    for (method, path, query, times, action) in faults {
        server.fault(method, path, query, times, action);
        let errors = match (method, path) {
            ("GET", "f.bin") => run(&server, input.read()).await.result.err(),
            ("HEAD", _) => run(&server, async {
                input.metadata().await.map(|meta| meta.size)
            })
            .await
            .result
            .err(),
            ("PUT", "o.bin") => run(
                &server,
                io.write_new(location("o.bin"), Bytes::from_static(b"x")),
            )
            .await
            .result
            .err(),
            ("PUT", _) => run(
                &server,
                write_with(&io, &location("mp.bin"), &[6 << 20, 6 << 20]),
            )
            .await
            .result
            .err(),
            ("DELETE", _) => run(&server, io.delete(location("f.bin")))
                .await
                .result
                .err(),
            _ => run(&server, io.list(location(""))).await.result.err(),
        };
        if let Some(error) = errors {
            texts.extend(renderings(&error));
            checked += 1;
        }
        server.clear_faults();
    }
    let unreachable = file_io(
        planted_props(&server)
            .into_iter()
            .chain([(
                "s3.endpoint".to_string(),
                format!("http://probeuser:{PLANTED_PASSWORD}@127.0.0.1:1"),
            )])
            .collect(),
    );
    let refused = tokio::time::timeout(
        Duration::from_secs(60),
        unreachable.exists(location("f.bin")),
    )
    .await
    .expect("an unreachable endpoint answers within a minute");
    if let Err(error) = refused {
        texts.extend(renderings(&error));
        checked += 1;
    }
    let engine = build_s3_client(&S3ClientSettings {
        bucket: BUCKET.to_string(),
        region: "us-east-1".to_string(),
        endpoint: Some(format!(
            "http://probeuser:{PLANTED_PASSWORD}@{}",
            server.address
        )),
        virtual_hosted_style: false,
        allow_http: true,
        credentials: S3Credentials::Provider(Arc::new(StaticCredentialProvider::new(
            AwsCredential {
                key_id: PLANTED_KEY.to_string(),
                secret_key: PLANTED_SECRET.to_string(),
                token: Some(PLANTED_TOKEN.to_string()),
            },
        ))),
        encryption: S3Encryption::None,
        transport: S3Transport::Engine,
    })
    .expect("engine client");
    engine
        .put(&Path::from("engine.bin"), PutPayload::from_static(b"e"))
        .await
        .expect("engine put");
    let fetched = engine
        .get(&Path::from("engine.bin"))
        .await
        .expect("engine get")
        .bytes()
        .await
        .expect("engine body");
    assert_eq!(&fetched[..], b"e");
    let absent = engine
        .get(&Path::from("absent.bin"))
        .await
        .expect_err("an absent object");
    texts.extend(renderings(&absent));
    let captured = std::mem::take(
        &mut *CAPTURED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
    assert!(checked >= 7, "only {checked} operations failed");
    assert!(
        !captured.is_empty(),
        "the capture saw no tracing or log line"
    );
    assert!(
        captured.iter().any(|line| line.contains("retry")),
        "no retry line was captured"
    );
    texts.extend(captured);
    let leaked: Vec<&str> = PLANTED
        .iter()
        .copied()
        .filter(|secret| texts.iter().any(|text| text.contains(secret)))
        .collect();
    let holders: Vec<&String> = texts
        .iter()
        .filter(|text| PLANTED.iter().any(|secret| text.contains(secret)))
        .collect();
    assert!(
        leaked.is_empty(),
        "planted values reached the output: {leaked:?} in {holders:?}"
    );
}
