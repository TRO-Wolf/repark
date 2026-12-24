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

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PruneCounter {
    DataManifestsConsidered,
    DataManifestsSkippedPartition,
    DataFilesConsidered,
    DataFilesSkippedPartition,
    DataFilesSkippedStatistics,
}

impl PruneCounter {
    pub const ALL: [PruneCounter; 5] = [
        PruneCounter::DataManifestsConsidered,
        PruneCounter::DataManifestsSkippedPartition,
        PruneCounter::DataFilesConsidered,
        PruneCounter::DataFilesSkippedPartition,
        PruneCounter::DataFilesSkippedStatistics,
    ];

    pub fn name(self) -> &'static str {
        match self {
            PruneCounter::DataManifestsConsidered => "manifests_considered",
            PruneCounter::DataManifestsSkippedPartition => "manifests_skipped_partition",
            PruneCounter::DataFilesConsidered => "files_considered",
            PruneCounter::DataFilesSkippedPartition => "files_skipped_partition",
            PruneCounter::DataFilesSkippedStatistics => "files_skipped_statistics",
        }
    }
}

#[derive(Debug, Default)]
pub struct PlanPruneCounts {
    values: [AtomicU64; PruneCounter::ALL.len()],
}

impl PlanPruneCounts {
    pub(crate) fn add(&self, counter: PruneCounter, value: u64) {
        self.values[counter as usize].fetch_add(value, Ordering::Relaxed);
    }

    pub fn get(&self, counter: PruneCounter) -> u64 {
        self.values[counter as usize].load(Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> Vec<(PruneCounter, u64)> {
        PruneCounter::ALL
            .iter()
            .map(|counter| (*counter, self.get(*counter)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_keep_their_own_slots() {
        let counts = PlanPruneCounts::default();
        for (index, counter) in PruneCounter::ALL.iter().enumerate() {
            assert_eq!(*counter as usize, index);
            counts.add(*counter, u64::try_from(index).unwrap_or(0) + 1);
        }
        let snapshot = counts.snapshot();
        assert_eq!(snapshot.len(), PruneCounter::ALL.len());
        for (index, (_, value)) in snapshot.iter().enumerate() {
            assert_eq!(*value, u64::try_from(index).unwrap_or(0) + 1);
        }
    }
}
