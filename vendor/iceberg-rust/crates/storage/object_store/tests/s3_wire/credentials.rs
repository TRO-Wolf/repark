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
use std::process::Command;
use std::sync::Arc;

use bytes::Bytes;
use iceberg_storage_object_store::S3StorageFactory;
use repark_iceberg_io::FileIOBuilder;

use crate::BUCKET;
use crate::fake_s3::{FakeS3, Seen};

const CHILD: &str = "credentials::requests_signed_by_the_environment";
const ENDPOINT: &str = "S3_WIRE_CHILD_ENDPOINT";
const ASSUMED: &str = "S3_WIRE_CHILD_ASSUME_ROLE";
const ROLE: &str = "arn:aws:iam::000000000000:role/probe-role";

fn run_child(server: &FakeS3, environment: &[(&str, String)]) {
    let mut command = Command::new(std::env::current_exe().expect("test binary"));
    command
        .args([CHILD, "--exact", "--ignored", "--test-threads", "1"])
        .env_clear()
        .env("AWS_CONFIG_FILE", "/dev/null")
        .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_ENDPOINT_URL_STS", server.endpoint())
        .env(ENDPOINT, server.endpoint());
    for (name, value) in environment {
        command.env(name, value);
    }
    let output = command.output().expect("run the child test");
    let shown = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{shown}");
    assert!(shown.contains("1 passed"), "{shown}");
}

fn storage_requests(seen: &[Seen]) -> Vec<&Seen> {
    seen.iter().filter(|request| request.path != "/").collect()
}

#[test]
fn a_web_identity_role_from_the_environment_signs_every_request() {
    let server = FakeS3::start();
    server.put_object(BUCKET, "f.bin", b"held");
    let token = std::env::temp_dir().join(format!("s3-wire-token-{}", std::process::id()));
    std::fs::write(&token, "probe-web-identity-token").expect("token file");
    run_child(
        &server,
        &[
            ("AWS_ROLE_ARN", ROLE.to_string()),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", token.display().to_string()),
            ("AWS_ROLE_SESSION_NAME", "probe-session".to_string()),
        ],
    );
    let _ = std::fs::remove_file(&token);
    let seen = server.take_seen();
    let sts: Vec<&Seen> = seen.iter().filter(|request| request.path == "/").collect();
    assert_eq!(sts.len(), 1, "{seen:?}");
    assert_eq!(sts[0].method, "POST");
    assert_eq!(sts[0].signed_with, None);
    let forms = server.take_sts();
    assert_eq!(forms.len(), 1);
    for part in [
        "Action=AssumeRoleWithWebIdentity",
        "RoleArn=arn%3Aaws%3Aiam%3A%3A000000000000%3Arole%2Fprobe-role",
        "RoleSessionName=probe-session",
        "WebIdentityToken=probe-web-identity-token",
    ] {
        assert!(forms[0].split('&').any(|pair| pair == part), "{part}");
    }
    let storage = storage_requests(&seen);
    assert_eq!(storage.len(), 2, "{seen:?}");
    for request in storage {
        assert_eq!(
            request.signed_with.as_deref(),
            Some("probe-web-identity-key")
        );
        assert_eq!(request.signed_region.as_deref(), Some("us-east-1"));
        assert!(request.token);
    }
    assert_eq!(server.object(BUCKET, "w.bin").as_deref(), Some(&b"w"[..]));
}

#[test]
fn an_assumed_role_is_asked_for_with_the_static_keys_and_signs_every_request() {
    let server = FakeS3::start();
    server.put_object(BUCKET, "f.bin", b"held");
    run_child(&server, &[(ASSUMED, ROLE.to_string())]);
    let seen = server.take_seen();
    let sts: Vec<&Seen> = seen.iter().filter(|request| request.path == "/").collect();
    assert_eq!(sts.len(), 1, "{seen:?}");
    assert_eq!(sts[0].signed_with.as_deref(), Some("probe-key"));
    let forms = server.take_sts();
    for part in [
        "Action=AssumeRole",
        "RoleArn=arn%3Aaws%3Aiam%3A%3A000000000000%3Arole%2Fprobe-role",
        "RoleSessionName=reqsign",
        "ExternalId=probe-external-id",
    ] {
        assert!(forms[0].split('&').any(|pair| pair == part), "{part}");
    }
    let storage = storage_requests(&seen);
    assert_eq!(storage.len(), 2, "{seen:?}");
    for request in storage {
        assert_eq!(
            request.signed_with.as_deref(),
            Some("probe-assumed-role-key")
        );
        assert!(request.token);
    }
}

#[tokio::test]
#[ignore = "run in a process of its own by the tests above"]
async fn requests_signed_by_the_environment() {
    let endpoint = std::env::var(ENDPOINT).expect("the fake server");
    let mut props: HashMap<String, String> = [
        ("s3.endpoint", endpoint),
        ("s3.region", "us-east-1".to_string()),
        ("s3.path-style-access", "true".to_string()),
        ("s3.disable-ec2-metadata", "true".to_string()),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect();
    if let Ok(role) = std::env::var(ASSUMED) {
        props.extend(
            [
                ("client.assume-role.arn", role),
                (
                    "client.assume-role.external-id",
                    "probe-external-id".to_string(),
                ),
                ("s3.access-key-id", "probe-key".to_string()),
                ("s3.secret-access-key", "probe-secret".to_string()),
            ]
            .map(|(key, value)| (key.to_string(), value)),
        );
    }
    let io = FileIOBuilder::new(Arc::new(S3StorageFactory::new("s3")))
        .with_props(props)
        .build();
    let read = io
        .new_input(format!("s3://{BUCKET}/f.bin"))
        .expect("input")
        .read()
        .await
        .expect("read");
    assert_eq!(read, Bytes::from_static(b"held"));
    io.new_output(format!("s3://{BUCKET}/w.bin"))
        .expect("output")
        .write(Bytes::from_static(b"w"))
        .await
        .expect("write");
}
