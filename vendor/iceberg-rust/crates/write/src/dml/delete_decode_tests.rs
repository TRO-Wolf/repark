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

use std::sync::Arc;

use arrow_array::Int32Array;

use super::*;

// Arrow's `value()` on a NULL slot returns a well-formed lie: `""` for a string, `0` for an i64.
// Both feed a position-delete tuple, so a NULL `_file` deletes against an empty path and a NULL
// `_pos` deletes ROW 0 of a real data file.

#[test]
fn test_decode_file_path_rejects_a_null_path() {
    let col: ArrayRef = Arc::new(StringArray::from(vec![Some("s3://b/a.parquet"), None]));
    assert!(
        decode_file_path(&col, 0).is_ok(),
        "the live row must still decode"
    );
    let err = decode_file_path(&col, 1).expect_err("a NULL _file must not decode to \"\"");
    assert!(err.to_string().contains("_file"), "unexpected error: {err}");
}

#[test]
fn test_decode_file_paths_batch_rejects_a_null_path() {
    let col: ArrayRef = Arc::new(StringArray::from(vec![Some("s3://b/a.parquet"), None]));
    let err = decode_file_paths_batch(&col).expect_err("a NULL _file must not decode to \"\"");
    assert!(err.to_string().contains("_file"), "unexpected error: {err}");
}

#[test]
fn test_decode_file_path_rejects_a_null_ree_value() {
    // The REE shape the COW scan actually produces, with a NULL in the run VALUES.
    let run_ends = Int32Array::from(vec![2, 4]);
    let values = StringArray::from(vec![Some("f/a.parquet"), None]);
    let ree = RunArray::<Int32Type>::try_new(&run_ends, &values).expect("build REE");
    let col: ArrayRef = Arc::new(ree);
    assert!(decode_file_path(&col, 0).is_ok(), "run 0 is live");
    let err = decode_file_path(&col, 3).expect_err("a NULL REE _file value must not decode");
    assert!(err.to_string().contains("_file"), "unexpected error: {err}");
    let err = decode_file_paths_batch(&col).expect_err("batch decode must reject it too");
    assert!(err.to_string().contains("_file"), "unexpected error: {err}");
}

#[test]
fn test_decode_position_rejects_a_null_position() {
    let col = Int64Array::from(vec![Some(7), None]);
    assert_eq!(
        decode_position(&col, 0).expect("the live row must decode"),
        7
    );
    let err = decode_position(&col, 1).expect_err("a NULL _pos must not decode to 0");
    assert!(err.to_string().contains("_pos"), "unexpected error: {err}");
}

/// `decode_file_paths_batch` must produce, for every row, EXACTLY the string `decode_file_path`
/// would: plain, run-end-encoded, and sliced REE. Byte-identical per-row results are the
/// correctness contract for COW affected-file detection and keep-masks.
fn assert_batch_matches_per_row(col: &ArrayRef) {
    let batch = decode_file_paths_batch(col).expect("batch decode");
    assert_eq!(batch.len(), col.len(), "one decoded path per row");
    for (row, decoded) in batch.iter().enumerate() {
        let per_row = decode_file_path(col, row).expect("per-row decode");
        assert_eq!(
            *decoded, per_row,
            "row {row}: batch decode must equal per-row decode"
        );
    }
}

#[test]
fn test_decode_file_paths_batch_plain_string_array() {
    let col: ArrayRef = Arc::new(StringArray::from(vec![
        "s3://b/a.parquet",
        "s3://b/a.parquet",
        "s3://b/c.parquet",
    ]));
    assert_batch_matches_per_row(&col);
}

#[test]
fn test_decode_file_paths_batch_ree_with_runs() {
    let run_ends = Int32Array::from(vec![3, 4, 6]);
    let values = StringArray::from(vec!["f/a.parquet", "f/b.parquet", "f/a.parquet"]);
    let ree = RunArray::<Int32Type>::try_new(&run_ends, &values).expect("build REE");
    let col: ArrayRef = Arc::new(ree);
    assert_eq!(col.len(), 6);
    assert_batch_matches_per_row(&col);
}

#[test]
fn test_decode_file_paths_batch_ree_single_run() {
    let run_ends = Int32Array::from(vec![5]);
    let values = StringArray::from(vec!["only/file.parquet"]);
    let ree = RunArray::<Int32Type>::try_new(&run_ends, &values).expect("build REE");
    let col: ArrayRef = Arc::new(ree);
    assert_batch_matches_per_row(&col);
}

#[test]
fn test_decode_file_paths_batch_sliced_ree_offset_fallback() {
    // offset != 0 exercises the `get_physical_index` fallback branch.
    let run_ends = Int32Array::from(vec![3, 4, 7]);
    let values = StringArray::from(vec!["f/a.parquet", "f/b.parquet", "f/c.parquet"]);
    let ree = RunArray::<Int32Type>::try_new(&run_ends, &values).expect("build REE");
    let sliced = ree.slice(2, 3);
    let col: ArrayRef = Arc::new(sliced);
    assert_eq!(col.len(), 3);
    assert_batch_matches_per_row(&col);
}
