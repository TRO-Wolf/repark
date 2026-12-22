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

//! Planner predicates for [`super::RewriteDataFiles`]. Java `BinPackRewriteFilePlanner`.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;

use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::spec::{DataContentType, Literal, Map, Struct, TableProperties};
use repark_iceberg_read::scan::{FileScanTask, FileScanTaskDeleteFile};

use crate::maintenance::rewrite_data_files_sort::ResolvedStrategy;

/// Java `SizeBasedFileRewritePlanner.MIN_FILE_SIZE_DEFAULT_RATIO`.
pub(super) const MIN_FILE_SIZE_DEFAULT_RATIO: f64 = 0.75;

/// Java `SizeBasedFileRewritePlanner.MAX_FILE_SIZE_DEFAULT_RATIO`.
pub(super) const MAX_FILE_SIZE_DEFAULT_RATIO: f64 = 1.80;

/// Java `SizeBasedFileRewritePlanner.MIN_INPUT_FILES_DEFAULT`.
pub(super) const MIN_INPUT_FILES_DEFAULT: usize = 5;

/// Java `SizeBasedFileRewritePlanner.MAX_FILE_GROUP_SIZE_BYTES_DEFAULT`.
pub(super) const MAX_FILE_GROUP_SIZE_BYTES_DEFAULT: u64 = 100 * 1024 * 1024 * 1024;

/// Java `BinPackRewriteFilePlanner.DELETE_FILE_THRESHOLD_DEFAULT`. Disables the delete-count
/// clause.
pub(super) const DELETE_FILE_THRESHOLD_DEFAULT: usize = usize::MAX;

/// Java `BinPackRewriteFilePlanner.DELETE_RATIO_THRESHOLD_DEFAULT`.
pub(super) const DELETE_RATIO_THRESHOLD_DEFAULT: f64 = 0.3;

pub(super) const MAX_OPEN_PARTITION_WRITERS_DEFAULT: usize = 64;

pub(super) const PARTIAL_PROGRESS_MAX_COMMITS_DEFAULT: usize = 10;

/// Thresholds after defaults and preconditions.
pub(super) struct ResolvedConfig {
    pub(super) target_file_size_bytes: u64,
    pub(super) min_file_size_bytes: u64,
    pub(super) max_file_size_bytes: u64,
    pub(super) min_input_files: usize,
    pub(super) delete_file_threshold: usize,
    pub(super) delete_ratio_threshold: f64,
    pub(super) max_file_group_size_bytes: u64,
    pub(super) max_open_partition_writers: usize,
    pub(super) rewrite_all: bool,
    pub(super) file_scoped_delete_paths: HashSet<String>,
    pub(super) strategy: ResolvedStrategy,
    pub(super) sort_memory_budget_bytes: u64,
}

/// Rewrite group order (Java `RewriteDataFilesSparkAction.RewriteJobOrder`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RewriteJobOrder {
    /// Plan order.
    #[default]
    None,
    /// Ascending total input bytes.
    BytesAsc,
    /// Descending total input bytes.
    BytesDesc,
    /// Ascending input file count.
    FilesAsc,
    /// Descending input file count.
    FilesDesc,
}

impl FromStr for RewriteJobOrder {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().replace('-', "_").as_str() {
            "none" => Ok(RewriteJobOrder::None),
            "bytes_asc" => Ok(RewriteJobOrder::BytesAsc),
            "bytes_desc" => Ok(RewriteJobOrder::BytesDesc),
            "files_asc" => Ok(RewriteJobOrder::FilesAsc),
            "files_desc" => Ok(RewriteJobOrder::FilesDesc),
            _ => Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Invalid rewrite job order name: {name}"),
            )),
        }
    }
}

pub(crate) fn order_groups(groups: &mut [Vec<FileScanTask>], order: RewriteJobOrder) {
    let group_bytes = |group: &Vec<FileScanTask>| {
        group.iter().fold(0u64, |sum, task| {
            sum.saturating_add(task.file_size_in_bytes)
        })
    };
    match order {
        RewriteJobOrder::None => {}
        RewriteJobOrder::BytesAsc => groups.sort_by_key(group_bytes),
        RewriteJobOrder::BytesDesc => {
            groups.sort_by_key(|group| std::cmp::Reverse(group_bytes(group)));
        }
        RewriteJobOrder::FilesAsc => groups.sort_by_key(Vec::len),
        RewriteJobOrder::FilesDesc => {
            groups.sort_by_key(|group| std::cmp::Reverse(group.len()));
        }
    }
}

pub(crate) fn plan_commit_batches(
    group_count: usize,
    partial_progress: bool,
    max_commits: usize,
) -> Vec<usize> {
    if group_count == 0 {
        return Vec::new();
    }
    if !partial_progress {
        return vec![group_count];
    }
    let per_commit = group_count.div_ceil(max_commits.max(1));
    let mut batches = Vec::new();
    let mut remaining = group_count;
    while remaining > 0 {
        let take = remaining.min(per_commit);
        batches.push(take);
        remaining -= take;
    }
    batches
}

pub(crate) fn format_java_double(value: f64) -> String {
    if value.is_nan() {
        String::from("NaN")
    } else if value.is_infinite() {
        if value.is_sign_negative() {
            String::from("-Infinity")
        } else {
            String::from("Infinity")
        }
    } else if value.fract() == 0.0 && value.abs() < 1e15 {
        format!("{value:.1}")
    } else {
        format!("{value}")
    }
}

pub(super) fn plan_file_groups_for_table(
    table: &repark_iceberg_scan::table::Table,
    tasks: Vec<FileScanTask>,
    config: &ResolvedConfig,
) -> Vec<Vec<FileScanTask>> {
    plan_file_groups(tasks, config, table.metadata().default_partition_spec())
}

/// Groups scan tasks by partition, filters candidates, bin-packs, and filters groups. Java
/// `BinPackRewriteFilePlanner.planFileGroups`.
pub(super) fn plan_file_groups(
    tasks: Vec<FileScanTask>,
    config: &ResolvedConfig,
    grouping_spec: &repark_iceberg_format::spec::PartitionSpecRef,
) -> Vec<Vec<FileScanTask>> {
    let grouping_spec_id = grouping_spec.spec_id();

    // Java `groupByPartition` keys on the file's partition only when its spec id is the
    // table's current default spec. Anything else goes in the unpartitioned bucket.
    let mut by_partition: HashMap<Struct, Vec<FileScanTask>> = HashMap::new();
    for task in tasks {
        let key = match (&task.partition, task_spec_id(&task)) {
            (Some(partition), Some(spec_id)) if spec_id == grouping_spec_id => partition.clone(),
            _ => Struct::empty(),
        };
        by_partition.entry(key).or_default().push(task);
    }

    let mut partitions: Vec<(Struct, Vec<FileScanTask>)> = by_partition.into_iter().collect();
    partitions.sort_by(|left, right| cmp_partition(&left.0, &right.0));

    let mut groups: Vec<Vec<FileScanTask>> = Vec::new();
    for (_partition, partition_tasks) in partitions {
        let candidates: Vec<FileScanTask> = if config.rewrite_all {
            partition_tasks
        } else {
            partition_tasks
                .into_iter()
                .filter(|task| is_candidate(task, config))
                .collect()
        };
        if candidates.is_empty() {
            continue;
        }

        let bins = pack_bins(
            candidates,
            |task| task.file_size_in_bytes,
            config.max_file_group_size_bytes,
        );

        for bin in bins {
            if config.rewrite_all || group_qualifies(&bin, config) {
                groups.push(bin);
            }
        }
    }
    groups
}

fn task_spec_id(task: &FileScanTask) -> Option<i32> {
    task.partition_spec.as_ref().map(|spec| spec.spec_id())
}

fn cmp_partition(left: &Struct, right: &Struct) -> Ordering {
    cmp_field_sequence(left.fields(), right.fields())
}

fn cmp_field_sequence(left: &[Option<Literal>], right: &[Option<Literal>]) -> Ordering {
    for (left_field, right_field) in left.iter().zip(right.iter()) {
        let ordering = cmp_field(left_field.as_ref(), right_field.as_ref());
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    left.len().cmp(&right.len())
}

fn cmp_field(left: Option<&Literal>, right: Option<&Literal>) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(left), Some(right)) => cmp_literal(left, right),
    }
}

fn cmp_literal(left: &Literal, right: &Literal) -> Ordering {
    match (left, right) {
        (Literal::Primitive(left), Literal::Primitive(right)) => {
            left.partial_cmp(right).unwrap_or(Ordering::Equal)
        }
        (Literal::Struct(left), Literal::Struct(right)) => cmp_partition(left, right),
        (Literal::List(left), Literal::List(right)) => cmp_field_sequence(left, right),
        (Literal::Map(left), Literal::Map(right)) => cmp_map(left, right),
        _ => cmp_literal_tag(left).cmp(&cmp_literal_tag(right)),
    }
}

fn cmp_literal_tag(literal: &Literal) -> u8 {
    match literal {
        Literal::Primitive(_) => 0,
        Literal::Struct(_) => 1,
        Literal::List(_) => 2,
        Literal::Map(_) => 3,
    }
}

fn cmp_map(left: &Map, right: &Map) -> Ordering {
    let left_pairs = left.pairs();
    let right_pairs = right.pairs();
    for ((left_key, left_value), (right_key, right_value)) in
        left_pairs.iter().zip(right_pairs.iter())
    {
        let ordering = cmp_map_pair(
            (left_key, left_value.as_ref()),
            (right_key, right_value.as_ref()),
        );
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    left_pairs.len().cmp(&right_pairs.len())
}

fn cmp_map_pair(
    left: (&Literal, Option<&Literal>),
    right: (&Literal, Option<&Literal>),
) -> Ordering {
    cmp_literal(left.0, right.0).then_with(|| cmp_field(left.1, right.1))
}

/// Java `BinPackRewriteFilePlanner.filterFiles`.
pub(super) fn is_candidate(task: &FileScanTask, config: &ResolvedConfig) -> bool {
    let length = task.file_size_in_bytes;
    let outside_desired_size =
        length < config.min_file_size_bytes || length > config.max_file_size_bytes;
    outside_desired_size || too_many_deletes(task, config) || too_high_delete_ratio(task, config)
}

/// Java `SizeBasedFileRewritePlanner.filterFileGroups` plus the two delete clauses.
pub(super) fn group_qualifies(group: &[FileScanTask], config: &ResolvedConfig) -> bool {
    let size = group.len();
    let input_size: u64 = group.iter().fold(0u64, |sum, task| {
        sum.saturating_add(task.file_size_in_bytes)
    });

    let enough_input_files = size > 1 && size >= config.min_input_files;
    let enough_content = size > 1 && input_size > config.target_file_size_bytes;
    let too_much_content = input_size > config.max_file_size_bytes;
    let any_too_many_deletes = group.iter().any(|task| too_many_deletes(task, config));
    let any_too_high_delete_ratio = group.iter().any(|task| too_high_delete_ratio(task, config));

    enough_input_files
        || enough_content
        || too_much_content
        || any_too_many_deletes
        || any_too_high_delete_ratio
}

/// Java `BinPackRewriteFilePlanner.tooManyDeletes`.
fn too_many_deletes(task: &FileScanTask, config: &ResolvedConfig) -> bool {
    task.deletes.len() >= config.delete_file_threshold
}

/// Java `BinPackRewriteFilePlanner.tooHighDeleteRatio`.
pub(super) fn too_high_delete_ratio(task: &FileScanTask, config: &ResolvedConfig) -> bool {
    if task.deletes.is_empty() {
        return false;
    }
    let Some(data_record_count) = task.record_count else {
        return false;
    };
    if data_record_count == 0 {
        return false;
    }
    let known_deleted: u64 = task
        .deletes
        .iter()
        .filter(|delete| is_file_scoped_scan_delete(delete, config))
        .map(|delete| delete.record_count.unwrap_or(0))
        .sum();
    let deleted = known_deleted.min(data_record_count);
    (deleted as f64) / (data_record_count as f64) >= config.delete_ratio_threshold
}

fn is_file_scoped_scan_delete(delete: &FileScanTaskDeleteFile, config: &ResolvedConfig) -> bool {
    if delete.file_type == DataContentType::EqualityDeletes {
        return false;
    }
    delete.referenced_data_file.is_some()
        || config.file_scoped_delete_paths.contains(&delete.file_path)
}

pub(super) fn parse_target_file_size(properties: &HashMap<String, String>) -> Result<u64> {
    match properties.get(TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES) {
        None => Ok(TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT as u64),
        Some(value) => value.parse::<u64>().map_err(|error| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Invalid value '{value}' for table property \
                     '{}'",
                    TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES
                ),
            )
            .with_source(error)
        }),
    }
}

/// Forward greedy first-fit bin-packing. Java `BinPacking.ListPacker` with lookback 1.
pub(super) fn pack_bins<T>(
    items: Vec<T>,
    weight: impl Fn(&T) -> u64,
    target_weight: u64,
) -> Vec<Vec<T>> {
    let mut bins: Vec<Vec<T>> = Vec::new();
    let mut open_bin: Vec<T> = Vec::new();
    let mut open_weight: u64 = 0;

    for item in items {
        let w = weight(&item);
        if !open_bin.is_empty() && open_weight.saturating_add(w) <= target_weight {
            open_weight = open_weight.saturating_add(w);
            open_bin.push(item);
        } else {
            if !open_bin.is_empty() {
                bins.push(std::mem::take(&mut open_bin));
            }
            open_weight = w;
            open_bin.push(item);
        }
    }
    if !open_bin.is_empty() {
        bins.push(open_bin);
    }
    bins
}

pub(super) const SPLIT_OVERHEAD: u64 = 5 * 1024;

pub(super) fn write_max_file_size(target: u64, max: u64) -> u64 {
    (target as f64 + (max as f64 - target as f64) * 0.5) as u64
}

pub(super) fn expected_output_files(input_size: u64, config: &ResolvedConfig) -> u64 {
    let target = config.target_file_size_bytes;
    if input_size < target {
        return 1;
    }
    let with_remainder = input_size.div_ceil(target);
    let without_remainder = input_size / target;
    let avg_without_remainder = input_size / without_remainder;
    if input_size % target > config.min_file_size_bytes {
        with_remainder
    } else if (avg_without_remainder as f64)
        < (1.1 * target as f64).min(write_max_file_size(target, config.max_file_size_bytes) as f64)
    {
        without_remainder
    } else {
        with_remainder
    }
}

pub(super) fn input_split_size(input_size: u64, config: &ResolvedConfig) -> u64 {
    let estimated =
        (input_size / expected_output_files(input_size, config)).saturating_add(SPLIT_OVERHEAD);
    if estimated < config.target_file_size_bytes {
        config.target_file_size_bytes
    } else {
        estimated.min(write_max_file_size(
            config.target_file_size_bytes,
            config.max_file_size_bytes,
        ))
    }
}

pub(super) fn plan_read_tasks(
    tasks: Vec<FileScanTask>,
    split_size: u64,
) -> Result<Vec<Vec<FileScanTask>>> {
    let mut splits = Vec::new();
    for task in tasks {
        splits.extend(task.split(split_size)?);
    }
    Ok(repark_iceberg_scan::scan::bin_pack::PackingIterator::new(
        splits.into_iter(),
        split_size,
        repark_iceberg_scan::scan::PROPERTY_SPLIT_LOOKBACK_DEFAULT,
        true,
        |task: &FileScanTask| task.weight(0),
    )
    .map(repark_iceberg_read::scan::merge_tasks)
    .collect())
}
