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

use repark_iceberg_format::spec::Operation;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowLevelCommit {
    Overwrite,
    RowDelta,
}

pub(crate) fn row_level_operation(
    commit: RowLevelCommit,
    adds_data_files: bool,
    removes_data_files: bool,
    adds_delete_files: bool,
) -> Operation {
    if adds_data_files && !removes_data_files && !adds_delete_files {
        return Operation::Append;
    }
    let deletes = match commit {
        RowLevelCommit::Overwrite => removes_data_files,
        RowLevelCommit::RowDelta => adds_delete_files,
    };
    if deletes && !adds_data_files {
        Operation::Delete
    } else {
        Operation::Overwrite
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OVERWRITE: [((bool, bool), Operation); 4] = [
        ((true, false), Operation::Append),
        ((false, true), Operation::Delete),
        ((true, true), Operation::Overwrite),
        ((false, false), Operation::Overwrite),
    ];

    const ROW_DELTA: [((bool, bool, bool), Operation); 8] = [
        ((true, false, false), Operation::Append),
        ((false, false, true), Operation::Delete),
        ((false, true, true), Operation::Delete),
        ((true, false, true), Operation::Overwrite),
        ((true, true, false), Operation::Overwrite),
        ((true, true, true), Operation::Overwrite),
        ((false, true, false), Operation::Overwrite),
        ((false, false, false), Operation::Overwrite),
    ];

    #[test]
    fn an_overwrite_is_labelled_as_iceberg_labels_it() {
        for ((adds, removes), expected) in OVERWRITE {
            let found = row_level_operation(RowLevelCommit::Overwrite, adds, removes, false);
            assert_eq!(found, expected, "adds={adds} removes={removes}");
        }
    }

    #[test]
    fn a_row_delta_is_labelled_as_iceberg_labels_it() {
        for ((adds, removes, deletes), expected) in ROW_DELTA {
            let found = row_level_operation(RowLevelCommit::RowDelta, adds, removes, deletes);
            assert_eq!(
                found, expected,
                "adds={adds} removes={removes} deletes={deletes}"
            );
        }
    }
}
