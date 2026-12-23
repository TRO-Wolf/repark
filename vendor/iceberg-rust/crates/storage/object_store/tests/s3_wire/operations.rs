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

use crate::fake_s3::{Action, FakeS3};
use crate::{BUCKET, base_props, file_io, location, run, shown, write_with};

const SIGNED: &str = "[signed by probe-key]";

#[tokio::test]
async fn stat_read_and_ranged_reads_send_one_request_each() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    server.put_object(BUCKET, "present.bin", &[7_u8; 100]);

    let exists = run(&server, io.exists(location("present.bin"))).await;
    assert_eq!(exists.lines, [format!("HEAD /bucket/present.bin {SIGNED}")]);
    assert!(exists.value());
    let absent = run(&server, io.exists(location("absent.bin"))).await;
    assert_eq!(absent.lines, [format!("HEAD /bucket/absent.bin {SIGNED}")]);
    assert!(!absent.value());

    let input = io.new_input(location("present.bin")).expect("input");
    let missing = io.new_input(location("absent.bin")).expect("input");
    let size = run(&server, async {
        input.metadata().await.map(|meta| meta.size)
    })
    .await;
    assert_eq!(size.value(), 100);
    let gone = run(&server, async {
        missing.metadata().await.map(|meta| meta.size)
    })
    .await;
    assert_eq!(
        shown(&server, &gone.error_text()),
        "Unexpected => Failure in doing io operation, source: NotFound (persistent) at stat, \
         context: { uri: http://HOST/bucket/absent.bin, response: Parts { status: 404, version: \
         HTTP/1.1, headers: {} }, service: s3, path: absent.bin }"
    );

    let read = run(&server, input.read()).await;
    assert_eq!(read.lines, [format!("GET /bucket/present.bin {SIGNED}")]);
    assert_eq!(read.value().len(), 100);
    let unread = run(&server, missing.read()).await;
    assert_eq!(
        shown(&server, &unread.error_text()),
        "Unexpected => Failure in doing io operation, source: NotFound (persistent) at read, \
         context: { uri: http://HOST/bucket/absent.bin, response: Parts { status: 404, version: \
         HTTP/1.1, headers: {} }, service: s3, path: absent.bin, range: 0- } => S3Error { code: \
         \"NoSuchKey\", message: \"The specified key does not exist.\", resource: \"/r\", \
         request_id: \"REQ1\" }"
    );

    let opened = run(&server, input.reader()).await;
    assert!(opened.lines.is_empty());
    let reader = opened.value();
    let first = run(&server, reader.read(0..10)).await;
    assert_eq!(
        first.lines,
        [format!(
            "GET /bucket/present.bin [range: bytes=0-9] {SIGNED}"
        )]
    );
    assert_eq!(first.value().len(), 10);
    let whole = run(&server, reader.read(0..100)).await;
    assert_eq!(
        whole.lines,
        [format!(
            "GET /bucket/present.bin [range: bytes=0-99] {SIGNED}"
        )]
    );
    let empty = run(&server, reader.read(5..5)).await;
    assert!(empty.lines.is_empty());
    assert!(empty.value().is_empty());
    let short = run(&server, reader.read(90..110)).await;
    assert_eq!(
        short.lines,
        [format!(
            "GET /bucket/present.bin [range: bytes=90-109] {SIGNED}"
        )]
    );
    assert_eq!(
        short.error_text(),
        "Unexpected => Failure in doing io operation, source: Unexpected (persistent) at , \
         context: { expect: 20, actual: 10 } => reader got too little data"
    );
    let past = run(&server, reader.read(100..110)).await;
    assert_eq!(
        shown(&server, &past.error_text()),
        "Unexpected => Failure in doing io operation, source: Unexpected (persistent) at read, \
         context: { uri: http://HOST/bucket/present.bin, response: Parts { status: 416, version: \
         HTTP/1.1, headers: {} }, service: s3, path: present.bin, range: 100-109 } => S3Error { \
         code: \"InvalidRange\", message: \"The requested range is not satisfiable\", resource: \
         \"/r\", request_id: \"REQ1\" }"
    );
    let dropped = missing
        .reader()
        .await
        .expect("a reader opens without a request");
    drop(dropped);
    let absent_range = run(&server, async { missing.reader().await?.read(0..10).await }).await;
    assert!(
        absent_range
            .error_text()
            .contains("NotFound (persistent) at read, context: { uri: ")
    );
    assert!(absent_range.error_text().contains("range: 0-9 }"));
}

#[tokio::test]
async fn a_writer_sends_one_put_until_a_second_chunk_starts_a_multipart_upload() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    let put = |key: &str, bytes: usize| format!("PUT /bucket/{key} {SIGNED} [body {bytes} bytes]");
    let write = run(
        &server,
        io.new_output(location("small.bin"))
            .expect("output")
            .write(Bytes::from(vec![1_u8; 1024])),
    )
    .await;
    assert_eq!(write.lines, [put("small.bin", 1024)]);
    for (chunks, expected) in [
        (vec![1024_usize], vec![put("w.bin", 1024)]),
        (vec![], vec![put("w.bin", 0)]),
        (vec![2 << 20, 2 << 20, 2 << 20], vec![put("w.bin", 6 << 20)]),
        (vec![12 << 20], vec![put("w.bin", 12 << 20)]),
    ] {
        let outcome = run(&server, write_with(&io, &location("w.bin"), &chunks)).await;
        assert_eq!(outcome.lines, expected, "{chunks:?}");
        outcome.value();
    }
    for (chunks, second) in [
        (vec![6_usize << 20, 6 << 20], 6_usize << 20),
        (vec![4 << 20, 2 << 20, 1024], 1024),
        (vec![6 << 20, 1024], 1024),
    ] {
        let outcome = run(&server, write_with(&io, &location("mp.bin"), &chunks)).await;
        let lines = &outcome.lines;
        assert_eq!(lines.len(), 4, "{lines:?}");
        assert_eq!(
            lines[0],
            format!("POST /bucket/mp.bin?uploads= {SIGNED} [body 0 bytes]")
        );
        assert!(
            lines[1].starts_with("PUT /bucket/mp.bin?partNumber=1&uploadId="),
            "{lines:?}"
        );
        assert!(
            lines[1].ends_with(&format!("{SIGNED} [body {} bytes]", 6 << 20)),
            "{lines:?}"
        );
        assert!(
            lines[2].starts_with("PUT /bucket/mp.bin?partNumber=2&uploadId="),
            "{lines:?}"
        );
        assert!(
            lines[2].ends_with(&format!("{SIGNED} [body {second} bytes]")),
            "{lines:?}"
        );
        assert!(
            lines[3].starts_with("POST /bucket/mp.bin?uploadId="),
            "{lines:?}"
        );
        outcome.value();
        let stored = server.object(BUCKET, "mp.bin").expect("stored");
        assert_eq!(stored.len(), chunks.iter().sum::<usize>());
    }
    assert_eq!(server.open_uploads(), 0);
}

#[tokio::test]
async fn write_new_refuses_a_present_file_and_a_lost_reply_meets_its_own_put() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    let created = run(
        &server,
        io.write_new(location("new.json"), Bytes::from_static(b"one")),
    )
    .await;
    assert_eq!(
        created.lines,
        [format!(
            "PUT /bucket/new.json [if-none-match: *] {SIGNED} [body 3 bytes]"
        )]
    );
    created.value();
    let refused = run(
        &server,
        io.write_new(location("new.json"), Bytes::from_static(b"two")),
    )
    .await;
    assert_eq!(refused.error().kind(), ErrorKind::PreconditionFailed);
    assert_eq!(
        shown(&server, &refused.error_text()),
        "PreconditionFailed => Cannot create s3://bucket/new.json: file already exists, source: \
         ConditionNotMatch (persistent) at write, context: { uri: http://HOST/bucket/new.json, \
         response: Parts { status: 412, version: HTTP/1.1, headers: {} }, service: s3, path: \
         new.json, written: 3 } => S3Error { code: \"PreconditionFailed\", message: \"At least \
         one of the preconditions you specified did not hold\", resource: \"/r\", request_id: \
         \"REQ1\" }"
    );
    assert_eq!(
        server.object(BUCKET, "new.json").as_deref(),
        Some(&b"one"[..])
    );

    server.fault("PUT", "lost.json", "", 1, Action::LostReply);
    let lost = run(
        &server,
        io.write_new(location("lost.json"), Bytes::from_static(b"one")),
    )
    .await;
    assert_eq!(lost.lines.len(), 2, "{:?}", lost.lines);
    assert!(
        lost.lines
            .iter()
            .all(|line| line.contains("[if-none-match: *]"))
    );
    assert_eq!(lost.error().kind(), ErrorKind::PreconditionFailed);
    assert_eq!(
        server.object(BUCKET, "lost.json").as_deref(),
        Some(&b"one"[..])
    );

    server.take_once_bucket("tables--table-s3");
    let table = "s3://tables--table-s3/m/k.json";
    let first = run(
        &server,
        io.new_output(table)
            .expect("output")
            .write(Bytes::from_static(b"one")),
    )
    .await;
    assert_eq!(
        first.lines,
        [format!(
            "PUT /tables--table-s3/m/k.json {SIGNED} [body 3 bytes]"
        )]
    );
    first.value();
    let second = run(
        &server,
        io.new_output(table)
            .expect("output")
            .write(Bytes::from_static(b"two")),
    )
    .await;
    assert_eq!(second.error().kind(), ErrorKind::Unexpected);
    assert!(
        second.error_text().starts_with(
            "Unexpected => Failure in doing io operation, source: ConditionNotMatch (persistent) \
             at write, context: { uri: "
        ),
        "{}",
        second.error_text()
    );
}

#[tokio::test]
async fn list_and_delete_prefix_page_through_more_than_a_thousand_keys() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    for index in 0..2500 {
        server.put_object(BUCKET, &format!("t/data/{index:05}.parquet"), &[1_u8; 10]);
    }
    server.put_object(BUCKET, "t/data/empty.parquet", &[]);
    server.put_object(BUCKET, "t/data/marker/", &[]);
    server.put_object(BUCKET, "t/datasibling.parquet", &[1_u8; 3]);
    server.put_object(BUCKET, "t2/x.parquet", &[1_u8; 3]);

    let listed = run(&server, io.list(location("t/data"))).await;
    assert_eq!(
        listed.lines,
        [
            format!("GET /bucket?list-type=2&prefix=t%2Fdata%2F {SIGNED}"),
            format!(
                "GET /bucket?continuation-token=t%2Fdata%2F00999.parquet&list-type=2&prefix=t%2Fdata%2F {SIGNED}"
            ),
            format!(
                "GET /bucket?continuation-token=t%2Fdata%2F01999.parquet&list-type=2&prefix=t%2Fdata%2F {SIGNED}"
            ),
            format!("HEAD /bucket/t/data/empty.parquet {SIGNED}"),
        ]
    );
    let files = listed.value();
    assert_eq!(files.len(), 2501);
    assert!(
        files
            .iter()
            .all(|file| file.location.starts_with("s3://bucket/t/data/"))
    );
    assert!(
        files
            .iter()
            .any(|file| file.location == "s3://bucket/t/data/empty.parquet" && file.size == 0)
    );
    assert!(!files.iter().any(|file| file.location.ends_with('/')));
    let nothing = run(&server, io.list(location("nothing"))).await;
    assert_eq!(
        nothing.lines,
        [format!(
            "GET /bucket?list-type=2&prefix=nothing%2F {SIGNED}"
        )]
    );
    assert!(nothing.value().is_empty());
    let root = run(&server, io.list(format!("s3://{BUCKET}"))).await;
    assert_eq!(root.lines[0], format!("GET /bucket?list-type=2 {SIGNED}"));
    assert_eq!(root.value().len(), 2503);

    let deleted = run(&server, io.delete_prefix(location("t/data"))).await;
    let shape: Vec<String> = deleted
        .lines
        .iter()
        .map(|line| match line.split_once(" [content-md5: ") {
            Some((head, rest)) => format!(
                "{head} [content-md5]{}",
                &rest[rest.find(']').unwrap_or(0) + 1..]
            ),
            None => line.clone(),
        })
        .collect();
    let batch = |bytes: usize| {
        format!(
            "POST /bucket/?delete [content-md5] [content-type: application/xml] {SIGNED} [body {bytes} bytes]"
        )
    };
    assert_eq!(
        shape,
        [
            format!("GET /bucket?list-type=2&max-keys=1&prefix=t%2Fdata%2F {SIGNED}"),
            format!("GET /bucket?list-type=2&prefix=t%2Fdata%2F {SIGNED}"),
            format!(
                "GET /bucket?continuation-token=t%2Fdata%2F00999.parquet&list-type=2&prefix=t%2Fdata%2F {SIGNED}"
            ),
            batch(48017),
            format!(
                "GET /bucket?continuation-token=t%2Fdata%2F01999.parquet&list-type=2&prefix=t%2Fdata%2F {SIGNED}"
            ),
            batch(48017),
            batch(24107),
        ]
    );
    deleted.value();
    let left: Vec<String> = server
        .keys(BUCKET)
        .into_iter()
        .filter(|key| key.starts_with('t'))
        .collect();
    assert_eq!(left, ["t/datasibling.parquet", "t2/x.parquet"]);

    let one = run(&server, io.delete(location("t2/x.parquet"))).await;
    assert_eq!(one.lines, [format!("DELETE /bucket/t2/x.parquet {SIGNED}")]);
    one.value();
    let again = run(&server, io.delete(location("t2/x.parquet"))).await;
    assert_eq!(
        again.lines,
        [format!("DELETE /bucket/t2/x.parquet {SIGNED}")]
    );
    again.value();
}

#[tokio::test]
async fn locations_keep_their_spelling_and_a_dot_segment_sends_nothing() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    for (key, path) in [
        ("a//b.json", "/bucket/a/b.json"),
        ("a/%2e/b.json", "/bucket/a/%252e/b.json"),
        ("a/b#c?d=e.json", "/bucket/a/b%23c%3Fd%3De.json"),
        ("a/b c.json", "/bucket/a/b%20c.json"),
    ] {
        let written = run(
            &server,
            io.new_output(location(key))
                .expect("output")
                .write(Bytes::from_static(b"x")),
        )
        .await;
        assert_eq!(
            written.lines,
            [format!("PUT {path} {SIGNED} [body 1 bytes]")],
            "{key}"
        );
        written.value();
    }
    for key in ["a/../b.json", "a/./b.json"] {
        let refused = run(
            &server,
            io.new_output(location(key))
                .expect("output")
                .write(Bytes::from_static(b"x")),
        )
        .await;
        assert!(refused.lines.is_empty());
        assert_eq!(refused.error().kind(), ErrorKind::DataInvalid);
        assert!(
            refused
                .error_text()
                .contains("in its request path. The HTTP client resolves dot segments")
        );
    }
    let refused = run(&server, io.exists("s3://bucket/a/../b.json")).await;
    assert_eq!(
        refused.error_text(),
        "DataInvalid => Location s3://bucket/a/../b.json has the dot segment \"..\" in its request \
         path. The HTTP client resolves dot segments, so the request goes to a different path."
    );
    server.put_object(BUCKET, "present.bin", &[1]);
    for scheme in ["s3", "s3a", "s3n"] {
        let found = run(&server, io.exists(format!("{scheme}://bucket/present.bin"))).await;
        assert_eq!(found.lines, [format!("HEAD /bucket/present.bin {SIGNED}")]);
        assert!(found.value());
    }
    let other = run(&server, io.exists("gs://bucket/present.bin")).await;
    assert_eq!(
        other.error_text(),
        "DataInvalid => Invalid s3 url: gs://bucket/present.bin, should be one of [s3://bucket, \
         s3a://bucket, s3n://bucket] or a path under it (storage configured for scheme s3)"
    );
    let listed_dot = {
        server.put_object(BUCKET, "w/t/../../../other/victim.parquet", &[]);
        server.put_object(BUCKET, "w/u/clean.parquet", &[1]);
        run(&server, io.delete_prefix(location("w"))).await
    };
    assert!(
        listed_dot
            .error_text()
            .contains("has the dot segment \"..\"")
    );
    assert!(
        listed_dot
            .lines
            .iter()
            .all(|line| !line.starts_with("POST") && !line.starts_with("DELETE"))
    );
}

fn listing_of(key: &str) -> Action {
    Action::Status(
        200,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>bucket</Name>\
             <KeyCount>1</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>\
             <Contents><Key>{key}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
             <ETag>&quot;e&quot;</ETag><Size>0</Size></Contents></ListBucketResult>"
        ),
    )
}

#[tokio::test]
async fn a_listed_key_outside_its_prefix_or_with_a_dot_segment_is_refused_before_any_other_request()
{
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    let cases = [
        (
            "warehouse/v/",
            "other/secret.parquet",
            "Location s3://bucket/other/secret.parquet from the listing of \
             s3://bucket/warehouse/v/ is not under that prefix.",
        ),
        (
            "warehouse/w",
            "warehouse/wx/secret.parquet",
            "Location s3://bucket/warehouse/wx/secret.parquet from the listing of \
             s3://bucket/warehouse/w is not under that prefix.",
        ),
        (
            "warehouse/d/",
            "warehouse/d/../../other/secret.parquet",
            "has the dot segment \"..\" in its request path.",
        ),
    ];
    for (prefix, listed, text) in cases {
        server.fault("GET", "", "list-type", 1, listing_of(listed));
        let list = run(&server, io.list(location(prefix))).await;
        assert_eq!(list.error().kind(), ErrorKind::DataInvalid, "{prefix}");
        assert!(list.error_text().contains(text), "{}", list.error_text());
        assert_eq!(list.lines.len(), 1, "{:?}", list.lines);
        server.fault("GET", "", "list-type", 2, listing_of(listed));
        let deleted = run(&server, io.delete_prefix(location(prefix))).await;
        assert_eq!(deleted.error().kind(), ErrorKind::DataInvalid, "{prefix}");
        assert!(
            deleted.error_text().contains(text),
            "{}",
            deleted.error_text()
        );
        assert!(
            deleted.lines.iter().all(|line| line.starts_with("GET ")),
            "{:?}",
            deleted.lines
        );
        server.clear_faults();
    }
}

#[tokio::test]
async fn two_hundred_writers_and_readers_open_at_once_all_finish() {
    let server = FakeS3::start();
    let io = file_io(base_props(&server));
    let opened = run(&server, async {
        let mut writers = Vec::new();
        for index in 0..200 {
            let mut writer = io
                .new_output(location(&format!("many/{index:03}.bin")))?
                .writer()
                .await?;
            writer.write(Bytes::from(vec![1_u8; 10])).await?;
            writers.push(writer);
        }
        for writer in &mut writers {
            writer.close().await?;
        }
        let mut readers = Vec::new();
        for index in 0..200 {
            let input = io.new_input(location(&format!("many/{index:03}.bin")))?;
            readers.push(input.reader().await?);
        }
        let mut read = 0;
        for reader in &readers {
            read += reader.read(0..10).await?.len();
        }
        Ok(read)
    })
    .await;
    assert_eq!(opened.value(), 2000);
    assert_eq!(server.keys(BUCKET).len(), 200);
}
