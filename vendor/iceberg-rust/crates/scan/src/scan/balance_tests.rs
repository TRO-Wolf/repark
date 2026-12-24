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

use std::collections::BTreeMap;
use std::sync::Arc;

use repark_iceberg_format::spec::{DataContentType, NestedField, PrimitiveType, Schema, Type};
use repark_iceberg_read::scan::FileScanTaskDeleteFile;

use super::*;

const OPEN_FILE_COST: u64 = 4 * 1024 * 1024;

fn task(path: &str, size: u64, offsets: Option<Vec<i64>>) -> FileScanTask {
    FileScanTask {
        file_size_in_bytes: size,
        start: 0,
        length: size,
        record_count: Some(1000),
        file_record_count: Some(1000),
        data_file_path: Arc::from(path),
        data_file_format: DataFileFormat::Parquet,
        schema: Arc::new(
            Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .expect("schema"),
        ),
        project_field_ids: Arc::from(vec![1]),
        predicate: None,
        deletes: Arc::from(vec![]),
        partition: None,
        partition_spec: None,
        name_mapping: None,
        case_sensitive: true,
        split_offsets: offsets,
        first_row_id: None,
        file_sequence_number: None,
    }
}

fn even_offsets(size: u64, groups: u64) -> Vec<i64> {
    (0..groups)
        .map(|g| i64::try_from(4 + g * (size / groups)).expect("offset"))
        .collect()
}

fn windows(groups: &[CombinedScanTask]) -> BTreeMap<String, Vec<(u64, u64)>> {
    let mut found: BTreeMap<String, Vec<(u64, u64)>> = BTreeMap::new();
    for member in groups.iter().flat_map(|group| group.tasks().iter()) {
        found
            .entry(member.data_file_path.to_string())
            .or_default()
            .push((member.start, member.length));
    }
    found
}

fn assert_cover(tasks: &[FileScanTask], groups: &[CombinedScanTask]) {
    let found = windows(groups);
    assert_eq!(found.len(), tasks.len());
    for task in tasks {
        let mut spans = found[task.data_file_path.as_ref()].clone();
        spans.sort_unstable();
        let mut next = 0;
        for (start, length) in spans {
            assert_eq!(start, next, "{}", task.data_file_path);
            assert!(length > 0);
            next = start + length;
        }
        assert_eq!(next, task.length, "{}", task.data_file_path);
    }
}

fn starts_at_row_group(task: &FileScanTask, start: u64) -> bool {
    start == 0
        || task.split_offsets.as_ref().is_some_and(|offsets| {
            offsets
                .iter()
                .any(|offset| u64::try_from(*offset) == Ok(start))
        })
}

fn group_weights(groups: &[CombinedScanTask]) -> Vec<u64> {
    groups
        .iter()
        .map(|group| {
            group
                .tasks()
                .iter()
                .map(|member| member.weight(OPEN_FILE_COST))
                .sum()
        })
        .collect()
}

#[test]
fn one_file_splits_only_at_its_row_groups() {
    let file = task("a.parquet", 400, Some(vec![4, 100, 200, 300]));
    let groups = balanced_groups(std::slice::from_ref(&file), 2, 1);
    assert_eq!(groups.len(), 2);
    assert_eq!(windows(&groups)["a.parquet"], vec![(0, 200), (200, 200)]);
    assert_cover(std::slice::from_ref(&file), &groups);
}

#[test]
fn a_file_kept_in_one_partition_keeps_its_task() {
    let first = task("a.parquet", 64 << 20, Some(even_offsets(64 << 20, 4)));
    let second = task("b.parquet", 64 << 20, Some(even_offsets(64 << 20, 4)));
    let groups = balanced_groups(&[first.clone(), second.clone()], 2, OPEN_FILE_COST);
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].tasks(), std::slice::from_ref(&first));
    assert_eq!(groups[1].tasks(), std::slice::from_ref(&second));
}

#[test]
fn pieces_of_one_file_in_one_partition_merge_into_one_task() {
    let file = task("a.parquet", 1600, Some(even_offsets(1600, 16)));
    let groups = balanced_groups(std::slice::from_ref(&file), 4, 1);
    assert_eq!(groups.len(), 4);
    for group in &groups {
        assert_eq!(group.tasks().len(), 1);
        assert!(starts_at_row_group(&file, group.tasks()[0].start));
    }
    assert_eq!(
        windows(&groups)["a.parquet"],
        vec![(0, 404), (404, 400), (804, 400), (1204, 396)]
    );
}

#[test]
fn equal_files_deal_out_evenly_in_planner_order() {
    let tasks: Vec<FileScanTask> = (0..20)
        .map(|i| task(&format!("f{i:02}.parquet"), 1 << 20, Some(vec![4])))
        .collect();
    let groups = balanced_groups(&tasks, 4, OPEN_FILE_COST);
    assert_eq!(groups.len(), 4);
    let flattened: Vec<FileScanTask> = groups
        .iter()
        .flat_map(|group| group.tasks().iter().cloned())
        .collect();
    assert_eq!(flattened, tasks);
    for group in &groups {
        assert_eq!(group.tasks().len(), 5);
    }
}

#[test]
fn fewer_pieces_than_partitions_leave_no_empty_group() {
    let tasks = vec![
        task("a.parquet", 1000, Some(vec![4, 500])),
        task("b.parquet", 1000, None),
    ];
    let groups = balanced_groups(&tasks, 16, 1);
    assert_eq!(groups.len(), 3);
    assert!(groups.iter().all(|group| !group.tasks().is_empty()));
    assert_cover(&tasks, &groups);
}

#[test]
fn offsets_that_cannot_be_trusted_keep_the_file_whole() {
    let cases = vec![
        task("descending.parquet", 1000, Some(vec![4, 600, 300])),
        task("repeated.parquet", 1000, Some(vec![4, 300, 300])),
        task("negative.parquet", 1000, Some(vec![-4, 300])),
        task("past-end.parquet", 1000, Some(vec![4, 300, 1000])),
        task("first-past-end.parquet", 1000, Some(vec![1000])),
        task("empty.parquet", 1000, Some(vec![])),
        task("absent.parquet", 1000, None),
    ];
    for case in cases {
        let groups = balanced_groups(std::slice::from_ref(&case), 8, 1);
        assert_eq!(groups.len(), 1, "{}", case.data_file_path);
        assert_eq!(groups[0].tasks(), std::slice::from_ref(&case));
    }
}

#[test]
fn ranged_avro_and_position_tasks_stay_whole() {
    let mut ranged = task("ranged.parquet", 1000, Some(vec![4, 300, 600]));
    ranged.start = 300;
    ranged.length = 700;
    let mut avro = task("avro.avro", 1000, Some(vec![4, 300, 600]));
    avro.data_file_format = DataFileFormat::Avro;
    let mut position = task("pos.parquet", 1000, Some(vec![4, 300, 600]));
    position.project_field_ids = Arc::from(vec![1, RESERVED_FIELD_ID_POS]);
    let mut sentinel = task("sentinel.parquet", 1000, Some(vec![4, 300, 600]));
    sentinel.length = 0;
    for case in [ranged, avro, position, sentinel] {
        let groups = balanced_groups(std::slice::from_ref(&case), 8, 1);
        assert_eq!(groups.len(), 1, "{}", case.data_file_path);
        assert_eq!(groups[0].tasks(), std::slice::from_ref(&case));
    }
}

#[test]
fn every_piece_of_a_split_file_keeps_its_deletes_and_lineage() {
    let mut file = task("a.parquet", 1000, Some(vec![4, 250, 500, 750]));
    file.first_row_id = Some(77);
    file.file_sequence_number = Some(5);
    file.deletes = Arc::from(vec![FileScanTaskDeleteFile {
        file_path: "a-deletes.parquet".to_string(),
        file_size_in_bytes: 10,
        file_type: DataContentType::PositionDeletes,
        partition_spec_id: 0,
        equality_ids: None,
        file_format: DataFileFormat::Parquet,
        referenced_data_file: None,
        content_offset: None,
        content_size_in_bytes: None,
        record_count: None,
    }]);
    let groups = balanced_groups(std::slice::from_ref(&file), 4, 1);
    assert_eq!(groups.len(), 4);
    for member in groups.iter().flat_map(|group| group.tasks().iter()) {
        assert_eq!(member.deletes, file.deletes);
        assert_eq!(member.first_row_id, Some(77));
        assert_eq!(member.file_sequence_number, Some(5));
        assert_eq!(member.file_record_count, Some(1000));
    }
    assert_cover(std::slice::from_ref(&file), &groups);
}

#[test]
fn balances_only_when_a_split_can_be_read() {
    assert!(balances(2, true, &[1]));
    assert!(!balances(1, true, &[1]));
    assert!(!balances(4, false, &[1]));
    assert!(!balances(4, true, &[]));
    assert!(!balances(4, true, &[1, RESERVED_FIELD_ID_POS]));
    assert!(!balances(4, true, &[1, RESERVED_FIELD_ID_ROW_ID]));
}

#[test]
fn generated_layouts_cover_every_byte_once_and_stay_within_one_piece_of_even() {
    let mut state: u64 = 0x005e_ed0f_ba1a_u64;
    let mut next = move |bound: u64| {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % bound.max(1)
    };
    for _ in 0..300 {
        let files = 1 + next(40);
        let tasks: Vec<FileScanTask> = (0..files)
            .map(|f| {
                let groups = 1 + next(12);
                let mut offsets = vec![4i64];
                let mut at = 4u64;
                for _ in 1..groups {
                    at += 1 + next(64 << 20);
                    offsets.push(i64::try_from(at).expect("offset"));
                }
                let size = at + 1 + next(64 << 20);
                task(&format!("g{f}.parquet"), size, Some(offsets))
            })
            .collect();
        let target = usize::try_from(1 + next(32)).expect("target");
        let groups = balanced_groups(&tasks, target, OPEN_FILE_COST);
        assert!(groups.len() <= target);
        assert_cover(&tasks, &groups);
        for member in groups.iter().flat_map(|group| group.tasks().iter()) {
            let source = tasks
                .iter()
                .find(|candidate| candidate.data_file_path == member.data_file_path)
                .expect("source");
            assert!(starts_at_row_group(source, member.start));
        }
        let pieces: Vec<u64> = tasks
            .iter()
            .flat_map(row_group_pieces)
            .map(|piece| piece.weight(OPEN_FILE_COST))
            .collect();
        let total: u64 = pieces.iter().sum();
        let largest = pieces.iter().copied().max().unwrap_or(0);
        let fair = total.div_ceil(u64::try_from(target).expect("target"));
        for weight in group_weights(&groups) {
            assert!(weight <= fair + largest, "{weight} > {fair} + {largest}");
        }
    }
}
