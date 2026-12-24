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

use repark_iceberg_format::metadata_columns::{RESERVED_FIELD_ID_POS, RESERVED_FIELD_ID_ROW_ID};
use repark_iceberg_format::spec::DataFileFormat;
use repark_iceberg_read::scan::task::FileScanTask;

use super::bin_pack::split_window;
use super::task_group::CombinedScanTask;

pub(crate) fn balances(
    target_partitions: usize,
    apply_residual_filter: bool,
    project_field_ids: &[i32],
) -> bool {
    target_partitions > 1
        && apply_residual_filter
        && !project_field_ids.is_empty()
        && !project_field_ids
            .iter()
            .any(|id| *id == RESERVED_FIELD_ID_POS || *id == RESERVED_FIELD_ID_ROW_ID)
}

pub(crate) fn balanced_groups(
    tasks: &[FileScanTask],
    target_partitions: usize,
    open_file_cost: u64,
) -> Vec<CombinedScanTask> {
    let target = target_partitions.max(1);
    let mut pieces: Vec<(usize, FileScanTask)> = Vec::with_capacity(tasks.len());
    let mut piece_counts: Vec<usize> = Vec::with_capacity(tasks.len());
    for (source, task) in tasks.iter().enumerate() {
        let split = row_group_pieces(task);
        piece_counts.push(split.len());
        pieces.extend(split.into_iter().map(|piece| (source, piece)));
    }
    let weights: Vec<u128> = pieces
        .iter()
        .map(|(_, piece)| u128::from(piece.weight(open_file_cost).max(1)))
        .collect();
    let total: u128 = weights.iter().sum();
    let parts = u128::try_from(target).unwrap_or(u128::MAX);
    let mut bins: Vec<Vec<usize>> = (0..target).map(|_| Vec::new()).collect();
    let mut prefix: u128 = 0;
    for (index, weight) in weights.iter().enumerate() {
        let doubled_midpoint = prefix.saturating_mul(2).saturating_add(*weight);
        let bin = doubled_midpoint.saturating_mul(parts) / total.saturating_mul(2).max(1);
        let bin = usize::try_from(bin).unwrap_or(target - 1).min(target - 1);
        bins[bin].push(index);
        prefix = prefix.saturating_add(*weight);
    }
    bins.into_iter()
        .filter(|members| !members.is_empty())
        .map(|members| {
            let mut chosen: Vec<FileScanTask> = Vec::with_capacity(members.len());
            let mut cursor = 0;
            while cursor < members.len() {
                let source = pieces[members[cursor]].0;
                let run = members[cursor..]
                    .iter()
                    .take_while(|member| pieces[**member].0 == source)
                    .count();
                if run == piece_counts[source] {
                    chosen.push(tasks[source].clone());
                } else {
                    chosen.extend(
                        members[cursor..cursor + run]
                            .iter()
                            .map(|member| pieces[*member].1.clone()),
                    );
                }
                cursor += run;
            }
            CombinedScanTask::new(chosen)
        })
        .collect()
}

fn row_group_pieces(task: &FileScanTask) -> Vec<FileScanTask> {
    match row_group_bounds(task) {
        Some(bounds) if bounds.len() > 2 => bounds
            .windows(2)
            .map(|pair| split_window(task, pair[0], pair[1] - pair[0]))
            .collect(),
        _ => vec![task.clone()],
    }
}

fn row_group_bounds(task: &FileScanTask) -> Option<Vec<u64>> {
    if task.data_file_format != DataFileFormat::Parquet
        || task.start != 0
        || task.length == 0
        || task.length != task.file_size_in_bytes
        || task
            .project_field_ids
            .iter()
            .any(|id| *id == RESERVED_FIELD_ID_POS || *id == RESERVED_FIELD_ID_ROW_ID)
    {
        return None;
    }
    let offsets = task.split_offsets.as_ref()?;
    let first = u64::try_from(*offsets.first()?).ok()?;
    let mut bounds = Vec::with_capacity(offsets.len() + 1);
    bounds.push(0u64);
    let mut previous = first;
    for offset in offsets.iter().skip(1) {
        let offset = u64::try_from(*offset).ok()?;
        if offset <= previous || offset >= task.length {
            return None;
        }
        bounds.push(offset);
        previous = offset;
    }
    if first >= task.length {
        return None;
    }
    bounds.push(task.length);
    Some(bounds)
}

#[cfg(test)]
#[path = "balance_tests.rs"]
mod tests;
