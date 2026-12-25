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

use super::*;

fn numbered_pairs(count: usize, path_len: usize) -> Vec<(String, i64)> {
    let mut pairs = Vec::with_capacity(count);
    for index in 0..count {
        let pos = i64::try_from(index).expect("test row count fits i64");
        pairs.push(("p".repeat(path_len), pos));
    }
    pairs
}

fn pair_path_bytes(pairs: &[(String, i64)]) -> usize {
    pairs.iter().map(|(path, _)| path.len()).sum()
}

#[test]
fn chunker_splits_twenty_five_rows_by_ten() {
    let pairs = numbered_pairs(25, 8);
    let chunks = chunk_position_delete_pairs(&pairs, 10, usize::MAX);
    assert_eq!(chunks, vec![0..10, 10..20, 20..25]);
}

#[test]
fn chunker_emits_single_pairs_when_two_paths_exceed_bytes() {
    let pairs = numbered_pairs(5, 100);
    let chunks = chunk_position_delete_pairs(&pairs, usize::MAX, 150);
    assert_eq!(chunks, vec![0..1, 1..2, 2..3, 3..4, 4..5]);
}

#[test]
fn chunker_enumerates_ranges_only_past_two_gibibytes() {
    let pairs = numbered_pairs(30, 8);
    let chunks = chunk_position_delete_pairs(&pairs, 1, usize::MAX);
    assert_eq!(chunks.len(), 30);
    for (index, range) in chunks.iter().enumerate() {
        assert_eq!(*range, index..index + 1);
    }
    let uniform = numbered_pairs(30, 10);
    let mut varied = Vec::with_capacity(30);
    for index in 0..30 {
        let pos = i64::from(index);
        varied.push((format!("v{pos:09}"), pos));
    }
    let uniform_chunks = chunk_position_delete_pairs(&uniform, usize::MAX, 25);
    let varied_chunks = chunk_position_delete_pairs(&varied, usize::MAX, 25);
    assert_eq!(uniform_chunks, varied_chunks);
    assert_eq!(uniform_chunks.len(), 15);
    for (nth, range) in uniform_chunks.iter().enumerate() {
        assert_eq!(*range, 2 * nth..2 * nth + 2);
    }
}

#[test]
fn batch_rows_default_applies_when_unset() {
    let rows = position_delete_batch_rows(&HashMap::new()).expect("default applies");
    assert_eq!(rows, 1_048_576);
    assert_eq!(
        rows,
        TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS_DEFAULT
    );
}

#[test]
fn batch_rows_accepts_positive_value() {
    let props = HashMap::from([(
        TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS.to_string(),
        "10".to_string(),
    )]);
    let rows = position_delete_batch_rows(&props).expect("positive value parses");
    assert_eq!(rows, 10);
}

#[test]
fn batch_rows_rejects_zero_and_non_numeric() {
    for value in ["0", "abc"] {
        let props = HashMap::from([(
            TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS.to_string(),
            value.to_string(),
        )]);
        let key = TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS;
        assert!(
            matches!(
                position_delete_batch_rows(&props),
                Err(DmlError::InvalidProperty(message)) if message.contains(key)
            ),
            "value `{value}` must refuse with a plan error naming the property"
        );
    }
}

#[test]
#[ignore]
fn chunk_batch_refuses_path_bytes_past_i32_max() {
    let chunk = vec![("p".repeat(2_200_000_000), 0)];
    let config = PositionDeleteWriterConfig::new().expect("test config builds");
    assert!(
        matches!(
            position_delete_chunk_batch(&config, &chunk),
            Err(DmlError::Invariant(message))
                if message.contains("1 rows") && message.contains("2200000000")
        ),
        "a chunk past i32::MAX path bytes must fail, never panic"
    );
}

#[test]
#[ignore]
fn chunk_batch_one_chunk_past_i32_max_returns_internal() {
    let pairs = numbered_pairs(3000, 819_200);
    assert!(
        pair_path_bytes(&pairs) > 2_147_483_647,
        "the fixture must hold more path bytes than i32::MAX"
    );
    let config = PositionDeleteWriterConfig::new().expect("test config builds");
    assert!(
        matches!(
            position_delete_chunk_batch(&config, &pairs),
            Err(DmlError::Invariant(message))
                if message.contains("3000 rows") && message.contains("2457600000")
        ),
        "one chunk past i32::MAX path bytes must fail, never panic"
    );
}

#[test]
#[ignore]
fn stress_chunked_batches_cover_partition_past_i32_max() {
    let pairs = numbered_pairs(3000, 819_200);
    assert!(
        pair_path_bytes(&pairs) > 2_147_483_647,
        "the fixture must hold more path bytes than i32::MAX"
    );
    let chunks = chunk_position_delete_pairs(
        &pairs,
        TableProperties::PROPERTY_WRITE_DELETE_POSITION_DELETE_BATCH_ROWS_DEFAULT,
        POSITION_DELETE_BATCH_BYTE_BOUND,
    );
    assert!(
        chunks.len() >= 10,
        "the byte bound implies at least 10 chunks"
    );
    let config = PositionDeleteWriterConfig::new().expect("test config builds");
    let mut rows = 0;
    for range in &chunks {
        let chunk = &pairs[range.clone()];
        assert!(
            pair_path_bytes(chunk) <= POSITION_DELETE_BATCH_BYTE_BOUND,
            "chunk {range:?} exceeds the byte bound"
        );
        let batch = position_delete_chunk_batch(&config, chunk).expect("chunk batch builds");
        assert_eq!(batch.num_rows(), chunk.len());
        rows += chunk.len();
    }
    assert_eq!(rows, 3000);
    assert_eq!(rows, pairs.len());
}

/// `sort_position_delete_pairs` MUST produce ascending `(file_path, pos)` order for ANY input.
/// The concurrent scan interleaves files, so an integration test cannot pin the spec order
/// deterministically.
///
/// MUTATION PROOF: make `sort_position_delete_pairs` a no-op (delete the `pairs.sort()`) and this
/// test goes RED, because the deliberately-unsorted input stays unsorted.
#[test]
fn test_sort_position_delete_pairs_orders_by_path_then_pos() {
    // Files interleaved, positions descending within a file: the shape a concurrent scan gives.
    let mut pairs: Vec<(String, i64)> = vec![
        ("s3://b/file_b.parquet".to_string(), 5),
        ("s3://b/file_a.parquet".to_string(), 2),
        ("s3://b/file_b.parquet".to_string(), 1),
        ("s3://b/file_a.parquet".to_string(), 0),
        ("s3://b/file_a.parquet".to_string(), 10),
    ];
    sort_position_delete_pairs(&mut pairs);
    let expected: Vec<(String, i64)> = vec![
        ("s3://b/file_a.parquet".to_string(), 0),
        ("s3://b/file_a.parquet".to_string(), 2),
        ("s3://b/file_a.parquet".to_string(), 10),
        ("s3://b/file_b.parquet".to_string(), 1),
        ("s3://b/file_b.parquet".to_string(), 5),
    ];
    assert_eq!(
        pairs, expected,
        "position-delete pairs must be sorted ascending by (file_path, pos) — spec order"
    );
    // Form-agnostic: catch any sort that is not a true ascending `(path, pos)` order.
    for window in pairs.windows(2) {
        assert!(
            window[0] <= window[1],
            "pairs must be non-decreasing by (file_path, pos): {:?} then {:?}",
            window[0],
            window[1]
        );
    }
}

// BUG-001 — the unpartitioned fast-path predicate (mutation-proven).

#[test]
fn test_pos_delete_fast_path_only_for_single_empty_spec() {
    // A never-evolved empty partition type.
    assert!(position_delete_unpartitioned_fast_path(1, 0));
    // Partitioned or all-Void: always walk the manifests.
    assert!(!position_delete_unpartitioned_fast_path(1, 1));
    // Evolved: multi-spec with an empty default MUST NOT fast-path.
    assert!(
        !position_delete_unpartitioned_fast_path(2, 0),
        "BUG-001: multi-spec with empty default must take the manifest walk"
    );
    assert!(!position_delete_unpartitioned_fast_path(2, 1));
    // Zero specs is not a real table shape; refuse the fast path.
    assert!(!position_delete_unpartitioned_fast_path(0, 0));
}

/// Mutation twin: weakening the rule to "the default is empty" alone fails this assert.
#[test]
fn test_pos_delete_fast_path_mutation_field_count_only_is_wrong() {
    let evolved_empty_default = position_delete_unpartitioned_fast_path(2, 0);
    assert!(
        !evolved_empty_default,
        "mutation RED: field_count-only condition would take the fast path here"
    );
}

/// C1-L-002: an all-Void spec is unpartitioned but has fields, so it must NOT fast-path.
#[test]
fn test_pos_delete_fast_path_rejects_all_void_single_spec() {
    // One void field.
    assert!(
        !position_delete_unpartitioned_fast_path(1, 1),
        "all-Void needs a null-tuple PartitionKey, not the empty fast path"
    );
}

// The grouping resolves every pair's real partition, instead of fabricating an empty tuple.

/// `path → (spec_id, partition)` for two files of a one-field partitioned spec.
fn partition_map() -> std::collections::HashMap<String, (i32, repark_iceberg_format::spec::Struct)>
{
    use repark_iceberg_format::spec::{Literal, Struct};

    let mut map = std::collections::HashMap::new();
    map.insert(
        "s3://b/x0.parquet".to_string(),
        (1, Struct::from_iter([Some(Literal::long(0))])),
    );
    map.insert(
        "s3://b/x1.parquet".to_string(),
        (1, Struct::from_iter([Some(Literal::long(1))])),
    );
    map
}

/// The normal path: pairs are grouped by their data file's own `(spec_id, partition)`, so each
/// delete file is stamped with the spec + partition of the file it deletes from.
#[test]
fn test_group_pairs_by_partition_groups_by_the_target_files_partition() {
    let map = partition_map();
    let pairs = vec![
        ("s3://b/x0.parquet".to_string(), 3),
        ("s3://b/x1.parquet".to_string(), 7),
        ("s3://b/x0.parquet".to_string(), 1),
    ];

    let groups = group_pairs_by_partition(&pairs, &map).expect("every pair resolves");
    assert_eq!(
        groups.len(),
        2,
        "one group per distinct partition: {groups:?}"
    );
    let x0 = groups
        .get(&map["s3://b/x0.parquet"])
        .expect("the x=0 group must exist");
    assert_eq!(x0.len(), 2, "both x=0 pairs land in the same group");
    assert_eq!(
        groups
            .get(&map["s3://b/x1.parquet"])
            .expect("the x=1 group must exist")
            .len(),
        1
    );
}

/// A pair whose data file is not live in the map's snapshot must FAIL. The old fallback paired
/// a partitioned spec with an empty tuple, writing a delete file under a `field=null` path that
/// no reader matches — a silent under-delete, so the rows come back.
///
/// MUTATION: restore the `unwrap_or_else(|| (default_spec.spec_id(), Struct::empty()))` fallback
/// and this test goes RED.
#[test]
fn test_group_pairs_by_partition_rejects_an_unmatched_data_file() {
    let map = partition_map();
    let pairs = vec![
        ("s3://b/x0.parquet".to_string(), 3),
        ("s3://b/ghost.parquet".to_string(), 0),
    ];

    let err = group_pairs_by_partition(&pairs, &map)
        .expect_err("an unresolvable data file must fail loudly");
    assert!(
        err.to_string().contains("s3://b/ghost.parquet")
            && err.to_string().contains("is not a live file"),
        "the error must name the offending file: {err}"
    );
}
