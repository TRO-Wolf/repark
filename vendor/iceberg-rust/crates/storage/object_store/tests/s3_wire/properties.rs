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

use bytes::Bytes;
use repark_iceberg_error::ErrorKind;

use crate::fake_s3::FakeS3;
use crate::{BUCKET, Outcome, base_props, file_io, location, run, shown, write_with};

struct Exercised {
    read: Outcome<Bytes>,
    write: Outcome<()>,
    head: Outcome<u64>,
    writer: Outcome<()>,
}

async fn exercise(server: &FakeS3, set: &[(&str, String)], removed: &[&str]) -> Exercised {
    let mut props = base_props(server);
    for key in removed {
        props.remove(*key);
    }
    for (key, value) in set {
        props.insert((*key).to_string(), value.clone());
    }
    let io = file_io(props);
    let input = io.new_input(location("f.bin")).expect("input");
    let output = io.new_output(location("w.bin")).expect("output");
    Exercised {
        read: run(server, input.read()).await,
        write: run(server, output.write(Bytes::from_static(b"w"))).await,
        head: run(server, async {
            input.metadata().await.map(|meta| meta.size)
        })
        .await,
        writer: run(
            server,
            write_with(&io, &location("mp.bin"), &[6 << 20, 6 << 20]),
        )
        .await,
    }
}

fn header_lines(outcome: &[String]) -> Vec<String> {
    outcome
        .iter()
        .map(|line| {
            let method = line.split(' ').next().unwrap_or_default();
            let headers: Vec<String> = line
                .split(" [")
                .skip(1)
                .filter(|part| part.starts_with("x-amz-server-side"))
                .map(|part| format!("[{part}"))
                .collect();
            format!("{method} {}", headers.join(" "))
                .trim_end()
                .to_string()
        })
        .collect()
}

#[tokio::test]
async fn a_session_token_and_the_region_reach_every_request() {
    let server = FakeS3::start();
    server.put_object(BUCKET, "f.bin", &[7_u8; 10]);
    let token = exercise(
        &server,
        &[("s3.session-token", "probe-token".to_string())],
        &[],
    )
    .await;
    for lines in [
        &token.read.lines,
        &token.write.lines,
        &token.head.lines,
        &token.writer.lines,
    ] {
        assert!(
            lines
                .iter()
                .all(|line| line.contains("[signed by probe-key] [token]")),
            "{lines:?}"
        );
    }
    assert_eq!(token.read.value().len(), 10);

    server.take_seen();
    let regional = exercise(
        &server,
        &[("client.region", "eu-west-1".to_string())],
        &["s3.region"],
    )
    .await;
    assert_eq!(regional.head.value(), 10);
    let both = exercise(
        &server,
        &[
            ("client.region", "eu-west-1".to_string()),
            ("s3.region", "us-east-2".to_string()),
        ],
        &[],
    )
    .await;
    both.read.value();
    server.take_seen();
    let io = file_io(
        [("client.region", "ap-south-1")]
            .into_iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .chain(base_props(&server))
            .filter(|(key, _)| key != "s3.region")
            .collect(),
    );
    io.exists(location("f.bin")).await.expect("exists");
    let regions: Vec<Option<String>> = server
        .take_seen()
        .into_iter()
        .map(|seen| seen.signed_region)
        .collect();
    assert_eq!(regions, [Some("ap-south-1".to_string())]);

    let missing = exercise(&server, &[], &["s3.region"]).await;
    let expected = "Unexpected => Failure in doing io operation, source: ConfigInvalid (permanent) \
                    at Builder::build, context: { service: s3 } => region is missing. Please find \
                    it by S3::detect_region() or set them in env.";
    assert_eq!(missing.read.error_text(), expected);
    assert_eq!(missing.write.error_text(), expected);
    assert_eq!(missing.head.error_text(), expected);
    assert_eq!(missing.writer.error_text(), expected);
    assert!(missing.read.lines.is_empty());
}

#[tokio::test]
async fn server_side_encryption_sends_the_headers_of_its_type() {
    let server = FakeS3::start();
    server.put_object(BUCKET, "f.bin", &[7_u8; 10]);
    let none = exercise(&server, &[("s3.sse.type", "none".to_string())], &[]).await;
    assert!(
        header_lines(&none.writer.lines)
            .iter()
            .all(|line| !line.contains('['))
    );
    let aes = "[x-amz-server-side-encryption: AES256]";
    let s3 = exercise(&server, &[("s3.sse.type", "s3".to_string())], &[]).await;
    assert_eq!(header_lines(&s3.read.lines), ["GET"]);
    assert_eq!(header_lines(&s3.write.lines), [format!("PUT {aes}")]);
    assert_eq!(
        header_lines(&s3.writer.lines),
        [
            format!("POST {aes}"),
            "PUT".to_string(),
            "PUT".to_string(),
            "POST".to_string()
        ]
    );

    let key = "arn:aws:kms:us-east-1:000000000000:key/probe";
    let kms = exercise(
        &server,
        &[
            ("s3.sse.type", "kms".to_string()),
            ("s3.sse.key", key.to_string()),
        ],
        &[],
    )
    .await;
    let kms_headers = format!(
        "[x-amz-server-side-encryption: aws:kms] [x-amz-server-side-encryption-aws-kms-key-id: {key}]"
    );
    assert_eq!(
        header_lines(&kms.write.lines),
        [format!("PUT {kms_headers}")]
    );
    assert_eq!(
        header_lines(&kms.writer.lines)[0],
        format!("POST {kms_headers}")
    );
    assert_eq!(header_lines(&kms.head.lines), ["HEAD"]);
    let bare = exercise(&server, &[("s3.sse.type", "kms".to_string())], &[]).await;
    assert_eq!(
        header_lines(&bare.write.lines),
        ["PUT [x-amz-server-side-encryption: aws:kms]"]
    );
    let capitals = exercise(
        &server,
        &[
            ("s3.sse.type", "KMS".to_string()),
            ("s3.sse.key", "probe-key-id".to_string()),
        ],
        &[],
    )
    .await;
    assert_eq!(
        header_lines(&capitals.write.lines),
        [
            "PUT [x-amz-server-side-encryption: aws:kms] [x-amz-server-side-encryption-aws-kms-key-id: probe-key-id]"
        ]
    );

    let customer_key = "MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI=";
    let customer = "[x-amz-server-side-encryption-customer-algorithm: AES256] \
                    [x-amz-server-side-encryption-customer-key-md5: dnF5x6K/8ZZRzpfSlMMM+w==]";
    for md5 in [None, Some("dnF5x6K/8ZZRzpfSlMMM+w==")] {
        let mut set = vec![
            ("s3.sse.type", "custom".to_string()),
            ("s3.sse.key", customer_key.to_string()),
        ];
        if let Some(md5) = md5 {
            set.push(("s3.sse.md5", md5.to_string()));
        }
        server.put_object(BUCKET, "f.bin", &[7_u8; 10]);
        let custom = exercise(&server, &set, &[]).await;
        assert_eq!(
            header_lines(&custom.read.lines),
            [format!("GET {customer}")]
        );
        assert_eq!(
            header_lines(&custom.write.lines),
            [format!("PUT {customer}")]
        );
        assert_eq!(
            header_lines(&custom.head.lines),
            [format!("HEAD {customer}")]
        );
        assert_eq!(
            header_lines(&custom.writer.lines)[1],
            format!("PUT {customer}")
        );
    }
    let io = file_io(
        base_props(&server)
            .into_iter()
            .chain([
                ("s3.sse.type".to_string(), "custom".to_string()),
                ("s3.sse.key".to_string(), customer_key.to_string()),
                (
                    "s3.sse.md5".to_string(),
                    "ufOVjaGKUQ0B7smEJ3y8Kg==".to_string(),
                ),
            ])
            .collect(),
    );
    let mismatch = io
        .new_input(location("f.bin"))
        .expect_err("a wrong MD5 is refused");
    assert_eq!(mismatch.kind(), ErrorKind::DataInvalid);
    assert_eq!(
        mismatch.to_string(),
        "DataInvalid => s3.sse.md5 is not the MD5 digest of s3.sse.key"
    );
    let io = file_io(
        base_props(&server)
            .into_iter()
            .chain([("s3.sse.type".to_string(), "rot13".to_string())])
            .collect(),
    );
    let unknown = io
        .new_input(location("f.bin"))
        .expect_err("an unknown type is refused");
    assert_eq!(
        unknown.to_string(),
        "DataInvalid => Invalid s3.sse.type: rot13. Expected one of (custom, kms, s3, none)"
    );
}

#[tokio::test]
async fn anonymous_access_is_unsigned_only_when_allowed() {
    let server = FakeS3::start();
    server.put_object(BUCKET, "f.bin", &[7_u8; 10]);
    let anonymous = exercise(
        &server,
        &[("s3.allow-anonymous", "true".to_string())],
        &["s3.access-key-id", "s3.secret-access-key"],
    )
    .await;
    for lines in [
        &anonymous.read.lines,
        &anonymous.write.lines,
        &anonymous.head.lines,
        &anonymous.writer.lines,
    ] {
        assert!(
            lines.iter().all(|line| line.contains("[unsigned]")),
            "{lines:?}"
        );
    }
    anonymous.writer.value();
    for removed in [
        &["s3.access-key-id", "s3.secret-access-key"][..],
        &["s3.secret-access-key"][..],
    ] {
        let refused = exercise(&server, &[], removed).await;
        let tail = "=> no valid credential found and anonymous access is not allowed";
        assert_eq!(
            refused.read.error_text(),
            format!(
                "Unexpected => Failure in doing io operation, source: PermissionDenied (persistent) at read, context: {{ service: s3, path: f.bin, range: 0- }} {tail}"
            )
        );
        assert_eq!(
            refused.write.error_text(),
            format!(
                "Unexpected => Failure in doing io operation, source: PermissionDenied (persistent) at write, context: {{ service: s3, path: w.bin, written: 1 }} {tail}"
            )
        );
        assert_eq!(
            refused.head.error_text(),
            format!(
                "Unexpected => Failure in doing io operation, source: PermissionDenied (persistent) at stat, context: {{ service: s3, path: f.bin }} {tail}"
            )
        );
        assert_eq!(
            refused.writer.error_text(),
            format!(
                "Unexpected => Failure in doing io operation, source: PermissionDenied (persistent) at write, context: {{ service: s3, path: mp.bin, size: 6291456, written: 6291456 }} {tail}"
            )
        );
        assert!(refused.read.lines.is_empty() && refused.writer.lines.is_empty());
    }
}

#[tokio::test]
async fn the_endpoint_forms_reach_the_bucket_path() {
    let server = FakeS3::start();
    server.put_object(BUCKET, "f.bin", &[7_u8; 10]);
    for endpoint in [
        format!("{}/", server.endpoint()),
        format!("http://{BUCKET}.{}", server.address),
    ] {
        let exercised = exercise(&server, &[("s3.endpoint", endpoint.clone())], &[]).await;
        assert_eq!(
            exercised.read.lines,
            ["GET /bucket/f.bin [signed by probe-key]"],
            "{endpoint}"
        );
        assert_eq!(exercised.head.value(), 10);
        exercised.writer.value();
    }
    let upper = exercise(
        &server,
        &[("s3.path-style-access", "TRUE".to_string())],
        &[],
    )
    .await;
    assert_eq!(
        upper.read.lines,
        ["GET /bucket/f.bin [signed by probe-key]"]
    );
    let hosted = exercise(
        &server,
        &[("s3.path-style-access", "false".to_string())],
        &[],
    )
    .await;
    assert_eq!(
        shown(&server, &hosted.read.error_text()),
        "Unexpected => Failure in doing io operation, source: Unexpected (persistent) at read, \
         context: { url: http://bucket.HOST/f.bin, called: http_util::Client::send::fetch, \
         service: s3, path: f.bin, range: 0- } => request url is invalid, source: invalid IPv4 \
         address"
    );
    assert!(hosted.read.lines.is_empty());
    let schemeless = exercise(&server, &[("s3.endpoint", server.address.to_string())], &[]).await;
    assert_eq!(
        shown(&server, &schemeless.head.error_text()),
        "Unexpected => Failure in doing io operation, source: Unexpected (persistent) at stat, \
         context: { url: https://HOST/bucket/f.bin, called: http_util::Client::send, service: s3, \
         path: f.bin } => send http request, source: error sending request for url \
         (https://HOST/bucket/f.bin)"
    );
}

#[tokio::test]
async fn a_session_token_reaches_the_list_and_both_kinds_of_delete() {
    let server = FakeS3::start();
    for key in ["d/a.bin", "d/b.bin", "x.bin"] {
        server.put_object(BUCKET, key, b"held");
    }
    let mut props = base_props(&server);
    props.insert("s3.session-token".to_string(), "probe-token".to_string());
    let io = file_io(props);
    let swept = run(&server, io.delete_prefix(location("d"))).await;
    let single = run(&server, io.delete(location("x.bin"))).await;
    for lines in [&swept.lines, &single.lines] {
        assert!(
            lines
                .iter()
                .all(|line| line.contains("[signed by probe-key] [token]")),
            "{lines:?}"
        );
    }
    assert!(
        swept
            .lines
            .iter()
            .any(|line| line.starts_with("GET /bucket?list-type=2&prefix=d%2F")),
        "{:?}",
        swept.lines
    );
    assert!(
        swept
            .lines
            .iter()
            .any(|line| line.starts_with("POST /bucket/?delete")),
        "{:?}",
        swept.lines
    );
    assert_eq!(single.lines.len(), 1, "{:?}", single.lines);
    assert!(
        single.lines[0].starts_with("DELETE /bucket/x.bin"),
        "{:?}",
        single.lines
    );
    swept.value();
    single.value();
    assert!(server.keys(BUCKET).is_empty());
}
