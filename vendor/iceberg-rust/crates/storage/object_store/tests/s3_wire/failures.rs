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

use std::time::Duration;

use bytes::Bytes;
use repark_iceberg_error::ErrorKind;

use crate::fake_s3::{Action, FakeS3, s3_error};
use crate::{BUCKET, base_props, file_io, location, run, shown, write_with};

fn failure(status: &str, at: &str, context: &str, message: &str) -> String {
    format!(
        "Unexpected => Failure in doing io operation, source: {status} (persistent) at {at}, \
         context: {{ {context} }}{message}"
    )
}

#[tokio::test]
async fn refusals_keep_the_kind_and_text_opendal_gave() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    server.put_object(BUCKET, "f.bin", &[7_u8; 100]);
    let input = io.new_input(location("f.bin")).expect("input");
    let response = |status: u16| {
        format!("response: Parts {{ status: {status}, version: HTTP/1.1, headers: {{}} }}")
    };

    server.fault(
        "GET",
        "f.bin",
        "",
        1,
        s3_error(403, "AccessDenied", "Access Denied"),
    );
    let denied = run(&server, input.read()).await;
    assert_eq!(
        shown(&server, &denied.error_text()),
        failure(
            "PermissionDenied",
            "read",
            &format!(
                "uri: http://HOST/bucket/f.bin, {}, service: s3, path: f.bin, range: 0-",
                response(403)
            ),
            " => S3Error { code: \"AccessDenied\", message: \"Access Denied\", resource: \"/r\", request_id: \"REQ1\" }"
        )
    );
    server.fault(
        "GET",
        "f.bin",
        "",
        1,
        s3_error(404, "NoSuchBucket", "The specified bucket does not exist"),
    );
    let no_bucket = run(&server, input.read()).await;
    assert!(
        no_bucket
            .error_text()
            .contains("source: ConfigInvalid (persistent) at read")
    );
    assert!(
        no_bucket
            .error_text()
            .contains("S3Error { code: \"NoSuchBucket\"")
    );

    for (status, kind) in [(403, "PermissionDenied"), (404, "NotFound")] {
        server.fault(
            "HEAD",
            "f.bin",
            "",
            1,
            Action::Status(status, String::new()),
        );
        let stat = run(&server, async {
            input.metadata().await.map(|meta| meta.size)
        })
        .await;
        assert_eq!(
            shown(&server, &stat.error_text()),
            failure(
                kind,
                "stat",
                &format!(
                    "uri: http://HOST/bucket/f.bin, {}, service: s3, path: f.bin",
                    response(status)
                ),
                ""
            )
        );
    }
    server.fault(
        "PUT",
        "o.bin",
        "",
        1,
        s3_error(403, "AccessDenied", "Access Denied"),
    );
    let put = run(
        &server,
        io.new_output(location("o.bin"))
            .expect("output")
            .write(Bytes::from_static(b"x")),
    )
    .await;
    assert!(
        put.error_text()
            .contains("PermissionDenied (persistent) at write")
    );
    assert!(
        put.error_text()
            .contains("path: o.bin, written: 1 } => S3Error { code: \"AccessDenied\"")
    );
    server.fault(
        "DELETE",
        "f.bin",
        "",
        1,
        s3_error(403, "AccessDenied", "Access Denied"),
    );
    let delete = run(&server, io.delete(location("f.bin"))).await;
    assert_eq!(
        shown(&server, &delete.error_text()),
        failure(
            "PermissionDenied",
            "delete",
            &format!(
                "uri: http://HOST/bucket/f.bin, {}, service: s3, deleted: 0",
                response(403)
            ),
            " => S3Error { code: \"AccessDenied\", message: \"Access Denied\", resource: \"/r\", request_id: \"REQ1\" }"
        )
    );
    server.fault(
        "GET",
        "bucket",
        "list-type",
        1,
        s3_error(
            405,
            "MethodNotAllowed",
            "The specified method is not allowed against this resource.",
        ),
    );
    let list = run(&server, io.list(location(""))).await;
    assert_eq!(
        shown(&server, &list.error_text()),
        failure(
            "Unexpected",
            "list",
            &format!(
                "uri: http://HOST/bucket?list-type=REDACTED, {}, service: s3, path: /, listed: 0",
                response(405)
            ),
            " => S3Error { code: \"MethodNotAllowed\", message: \"The specified method is not allowed against this resource.\", resource: \"/r\", request_id: \"REQ1\" }"
        )
    );
}

#[tokio::test]
async fn throttling_server_errors_and_broken_connections_are_retried_three_times() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    server.put_object(BUCKET, "f.bin", &[7_u8; 100]);
    let input = io.new_input(location("f.bin")).expect("input");
    for (action, times, sends) in [
        (
            s3_error(503, "SlowDown", "Please reduce your request rate."),
            2,
            3,
        ),
        (s3_error(429, "TooManyRequests", "slow"), 2, 3),
        (
            s3_error(500, "InternalError", "We encountered an internal error."),
            1,
            2,
        ),
        (Action::Reset, 1, 2),
        (Action::Hang(Duration::from_secs(3)), 1, 2),
    ] {
        server.fault("GET", "f.bin", "", times, action.clone());
        let read = run(&server, input.read()).await;
        assert_eq!(read.lines.len(), sends, "{action:?}: {:?}", read.lines);
        assert_eq!(read.value().len(), 100, "{action:?}");
        server.clear_faults();
    }
    server.fault(
        "GET",
        "f.bin",
        "",
        30,
        s3_error(503, "SlowDown", "Please reduce your request rate."),
    );
    let throttled = run(&server, input.read()).await;
    assert_eq!(throttled.lines.len(), 4);
    assert!(
        throttled.elapsed < Duration::from_secs(8),
        "{:?}",
        throttled.elapsed
    );
    assert!(
        throttled
            .error_text()
            .contains("source: RateLimited (persistent) at read")
    );
    assert!(
        throttled
            .error_text()
            .contains("S3Error { code: \"SlowDown\"")
    );
    server.clear_faults();
    server.fault("GET", "f.bin", "", 30, Action::Reset);
    let broken = run(&server, input.read()).await;
    assert_eq!(broken.lines.len(), 4);
    assert_eq!(
        shown(&server, &broken.error_text()),
        failure(
            "Unexpected",
            "read",
            "url: http://HOST/bucket/f.bin, called: http_util::Client::send, service: s3, path: f.bin, range: 0-",
            " => send http request, source: error sending request for url (http://HOST/bucket/f.bin)"
        )
    );
    server.clear_faults();

    let output = io.new_output(location("o.bin")).expect("output");
    for action in [
        s3_error(500, "InternalError", "We encountered an internal error."),
        Action::Reset,
    ] {
        server.fault("PUT", "o.bin", "", 1, action);
        let put = run(&server, output.write(Bytes::from_static(b"x"))).await;
        assert_eq!(put.lines.len(), 2);
        put.value();
        server.clear_faults();
    }
}

#[tokio::test]
async fn a_conflict_answer_is_retried_and_a_failed_upload_is_never_aborted() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    server.fault(
        "PUT",
        "c.bin",
        "",
        1,
        s3_error(409, "ConditionalRequestConflict", "conflict"),
    );
    let created = run(
        &server,
        io.write_new(location("c.bin"), Bytes::from_static(b"x")),
    )
    .await;
    assert_eq!(created.lines.len(), 2, "{:?}", created.lines);
    assert!(created.elapsed >= Duration::from_secs(1));
    created.value();
    server.clear_faults();
    server.fault(
        "PUT",
        "c.bin",
        "",
        1,
        s3_error(
            412,
            "PreconditionFailed",
            "At least one of the preconditions you specified did not hold",
        ),
    );
    let refused = run(
        &server,
        io.write_new(location("c.bin"), Bytes::from_static(b"x")),
    )
    .await;
    assert_eq!(refused.lines.len(), 1);
    assert_eq!(refused.error().kind(), ErrorKind::PreconditionFailed);
    server.clear_faults();

    server.fault(
        "PUT",
        "big.bin",
        "partNumber=2",
        1,
        s3_error(403, "AccessDenied", "Access Denied"),
    );
    let failed = run(
        &server,
        write_with(&io, &location("big.bin"), &[6 << 20, 6 << 20]),
    )
    .await;
    assert!(
        failed
            .error_text()
            .contains("PermissionDenied (persistent) at write")
    );
    assert_eq!(server.open_uploads(), 1);
    assert!(
        failed.lines.iter().all(|line| !line.starts_with("DELETE")),
        "{:?}",
        failed.lines
    );
    assert!(server.object(BUCKET, "big.bin").is_none());
}

#[tokio::test]
async fn a_part_answered_with_a_conflict_is_sent_again_under_its_own_number() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    server.fault(
        "PUT",
        "parts.bin",
        "partNumber=1",
        1,
        s3_error(409, "OperationAborted", "conflict"),
    );
    let written = run(
        &server,
        write_with(&io, &location("parts.bin"), &[6 << 20, 6 << 20]),
    )
    .await;
    let numbers: Vec<&str> = written
        .lines
        .iter()
        .filter_map(|line| line.split_once("partNumber=")?.1.split('&').next())
        .collect();
    assert_eq!(numbers, ["1", "1", "2"], "{:?}", written.lines);
    written.value();
    let stored = server.object(BUCKET, "parts.bin").expect("the object");
    assert_eq!(stored.len(), 12 << 20);
    assert!(stored[..6 << 20].iter().all(|byte| *byte == 0));
    assert!(stored[6 << 20..].iter().all(|byte| *byte == 1));
    assert_eq!(server.open_uploads(), 0);
}

#[tokio::test]
async fn a_batch_delete_reports_a_refused_key_and_an_answer_it_cannot_read() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    let refused = |key: &str| {
        format!(
            "<Error><Key>{key}</Key><Code>AccessDenied</Code><Message>Access Denied</Message>\
             </Error>"
        )
    };
    let interleaved = format!(
        "<DeleteResult>{}<Deleted><Key>p/b</Key></Deleted>{}</DeleteResult>",
        refused("p/a"),
        refused("p/c")
    );
    for (answer, expected) in [
        (interleaved, "PermissionDenied"),
        (
            "<DeleteResult><Error>".to_string(),
            "delete response is invalid",
        ),
    ] {
        for key in ["p/a", "p/b", "p/c"] {
            server.put_object(BUCKET, key, b"x");
        }
        server.fault("POST", "", "delete", 1, Action::Status(200, answer));
        let outcome = run(&server, io.delete_prefix(location("p/"))).await;
        let text = outcome.error_text();
        assert!(text.contains(expected), "{text}");
        server.clear_faults();
    }
}
