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

mod copy_on_write_files;
mod delete_decode;
mod error;
mod lineage;
mod position_pairs;
mod write_compatibility;
mod written_files;

pub use copy_on_write_files::{
    MatchedFiles, RewrittenFiles, matched_files_batch, matched_files_schema, matched_rows_per_file,
};
pub use delete_decode::{decode_file_path, decode_file_paths_batch, decode_position};
pub use error::DmlError;
pub use lineage::{
    attach_lineage, attach_update_lineage, filter_lineage_columns, null_last_updated_where_true,
    push_lineage_scan_columns, table_prefix_batch,
};
pub use position_pairs::{
    POSITION_DELETE_BATCH_BYTE_BOUND, PositionDeleteGroups, chunk_position_delete_pairs,
    group_pairs_by_partition, position_delete_batch_rows, position_delete_chunk_batch,
    position_delete_unpartitioned_fast_path, push_deleted_pairs, push_updated_pairs,
    sort_position_delete_pairs, split_pairs_by_file,
};
pub use write_compatibility::{
    MAX_WRITE_COMPATIBILITY_DEPTH, field_is_write_compatible, leaf_layout_compatible,
};
pub use written_files::{
    DATA_FILES_COL_NAME, WRITE_PARTITION_INDEX_COL_NAME, WrittenFiles, reordered_data_files,
    written_files_batch, written_files_schema,
};
