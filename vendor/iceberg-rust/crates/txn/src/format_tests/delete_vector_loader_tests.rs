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

use repark_iceberg_error::ErrorKind;
use repark_iceberg_format::delete_vector::load_delete_vector;
use repark_iceberg_format::spec::{DataFile, DataFileFormat};
use repark_iceberg_io::FileIO;
use repark_iceberg_write::writer::base_writer::deletion_vector_writer::DVFileWriter;
use tempfile::TempDir;

/// Writes one DV over `s3://b/d.parquet` and returns the FileIO to read it back through.
async fn written_dv(dir: &TempDir, positions: &[u64]) -> (FileIO, DataFile) {
    let file_io = FileIO::new_with_fs();
    let path = dir.path().join("deletes.puffin");
    let output = file_io
        .new_output(path.to_str().expect("utf-8 temp path"))
        .expect("create output file");
    let mut writer = DVFileWriter::new(output).unpartitioned();
    for position in positions {
        writer
            .delete("s3://b/d.parquet", *position, None)
            .expect("delete");
    }
    let mut files = writer.close().await.expect("close");
    assert_eq!(files.len(), 1, "one DeleteFile per referenced data file");
    (file_io, files.remove(0))
}

#[tokio::test]
async fn round_trips_a_written_dv() {
    let dir = TempDir::new().expect("temp dir");
    let (file_io, delete_file) = written_dv(&dir, &[0, 3, (1u64 << 32) + 1]).await;

    let loaded = load_delete_vector(&file_io, &delete_file)
        .await
        .expect("a DV this writer just wrote must load back");
    assert_eq!(loaded.iter().collect::<Vec<_>>(), vec![
        0,
        3,
        (1u64 << 32) + 1
    ]);
}

#[tokio::test]
async fn rejects_a_file_that_is_not_a_dv() {
    let dir = TempDir::new().expect("temp dir");
    let (file_io, mut delete_file) = written_dv(&dir, &[1]).await;
    delete_file.file_format = DataFileFormat::Parquet;

    let error = load_delete_vector(&file_io, &delete_file)
        .await
        .expect_err("a Parquet position-delete file is not a DV");
    assert_eq!(error.kind(), ErrorKind::DataInvalid);
    assert!(
        error
            .message()
            .contains("expected a Puffin position-delete"),
        "got: {}",
        error.message()
    );
}

#[tokio::test]
async fn rejects_a_missing_referenced_data_file() {
    let dir = TempDir::new().expect("temp dir");
    let (file_io, mut delete_file) = written_dv(&dir, &[1]).await;
    // Only a decoded manifest entry can carry this shape; `DataFileBuilder` refuses it.
    delete_file.referenced_data_file = None;

    let error = load_delete_vector(&file_io, &delete_file)
        .await
        .expect_err("a DV with no referenced data file cannot be keyed");
    assert_eq!(error.kind(), ErrorKind::DataInvalid);
    assert!(
        error.message().contains("missing referenced_data_file"),
        "got: {}",
        error.message()
    );
}

#[tokio::test]
async fn rejects_a_negative_content_offset() {
    let dir = TempDir::new().expect("temp dir");
    let (file_io, mut delete_file) = written_dv(&dir, &[1]).await;
    delete_file.content_offset = Some(-1);

    let error = load_delete_vector(&file_io, &delete_file)
        .await
        .expect_err("a negative offset is not a readable coordinate");
    assert_eq!(error.kind(), ErrorKind::DataInvalid);
    assert!(
        error
            .message()
            .ends_with("content_offset must be a non-negative integer, got Some(-1)"),
        "the exact text is pinned: these literals were once hand-wrapped with no `\\` \
         continuation, so the message carried 22 literal spaces and no test noticed. got: {}",
        error.message()
    );
}

#[tokio::test]
async fn rejects_a_size_over_two_gigabytes() {
    let dir = TempDir::new().expect("temp dir");
    let (file_io, mut delete_file) = written_dv(&dir, &[1]).await;
    delete_file.content_size_in_bytes = Some(i64::from(i32::MAX) + 1);

    let error = load_delete_vector(&file_io, &delete_file)
        .await
        .expect_err("Java refuses to read a DV larger than 2GB");
    assert_eq!(error.kind(), ErrorKind::DataInvalid);
    assert!(
        error.message().contains("content_size_in_bytes must be"),
        "got: {}",
        error.message()
    );
}

/// Risk pinned: the manifest and the blob disagree about how many rows are deleted. A silent
/// accept resurrects or over-deletes rows.
#[tokio::test]
async fn rejects_a_cardinality_mismatch() {
    let dir = TempDir::new().expect("temp dir");
    let (file_io, mut delete_file) = written_dv(&dir, &[0, 3]).await;
    delete_file.record_count = 99;

    let error = load_delete_vector(&file_io, &delete_file)
        .await
        .expect_err("a record_count that disagrees with the blob must be rejected");
    assert_eq!(error.kind(), ErrorKind::DataInvalid);
    assert!(
        error
            .message()
            .contains("Invalid deletion vector cardinality"),
        "got: {}",
        error.message()
    );
}
