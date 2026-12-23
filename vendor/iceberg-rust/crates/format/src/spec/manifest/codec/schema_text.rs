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

use crate::spec::FormatVersion;
use crate::spec::avro_text::{optional, optional_id_map, optional_list, required};

const STATUS: &str = required!("status", "int", 0);

const ENTRY_HEAD_V1: &str = concat!(required!("snapshot_id", "long", 1), ",");

const ENTRY_HEAD_V2: &str = concat!(
    optional!("snapshot_id", "long", 1),
    ",",
    optional!("sequence_number", "long", 3),
    ",",
    optional!("file_sequence_number", "long", 4),
    ","
);

const FILE_HEAD_V1: &str = concat!(
    required!("file_path", "string", 100),
    ",",
    required!("file_format", "string", 101),
    ","
);

const FILE_HEAD_V2: &str = concat!(
    r#"{"name":"content","type":"int","default":0,"field-id":134},"#,
    required!("file_path", "string", 100),
    ",",
    required!("file_format", "string", 101),
    ","
);

const FILE_STATS: &str = concat!(
    optional_id_map!("column_sizes", "long", 117, 118, 108),
    ",",
    optional_id_map!("value_counts", "long", 119, 120, 109),
    ",",
    optional_id_map!("null_value_counts", "long", 121, 122, 110),
    ",",
    optional_id_map!("nan_value_counts", "long", 138, 139, 137),
    ",",
    optional_id_map!("lower_bounds", "bytes", 126, 127, 125),
    ",",
    optional_id_map!("upper_bounds", "bytes", 129, 130, 128),
    ",",
    optional!("key_metadata", "bytes", 131),
    ",",
    optional_list!("split_offsets", r#""long""#, 133, 132)
);

const FILE_SIZES_V1: &str = concat!(
    required!("record_count", "long", 103),
    ",",
    required!("file_size_in_bytes", "long", 104),
    ",",
    required!("block_size_in_bytes", "long", 105),
    ","
);

const FILE_SIZES_V2: &str = concat!(
    required!("record_count", "long", 103),
    ",",
    required!("file_size_in_bytes", "long", 104),
    ","
);

const FILE_TAIL_V1: &str = concat!(",", optional!("sort_order_id", "int", 140));

const FILE_TAIL_V2: &str = concat!(
    ",",
    optional_list!("equality_ids", r#""int""#, 136, 135),
    ",",
    optional!("sort_order_id", "int", 140),
    ",",
    optional!("first_row_id", "long", 142),
    ",",
    optional!("referenced_data_file", "string", 143),
    ",",
    optional!("content_offset", "long", 144),
    ",",
    optional!("content_size_in_bytes", "long", 145)
);

pub(super) fn uses_id(schema: &str, id: i32) -> bool {
    schema.contains(&format!("-id\":{id}}}"))
}

pub(super) fn data_file(name: &str, version: FormatVersion, partition_fields: &str) -> String {
    let (head, sizes, tail) = match version {
        FormatVersion::V1 => (FILE_HEAD_V1, FILE_SIZES_V1, FILE_TAIL_V1),
        FormatVersion::V2 | FormatVersion::V3 => (FILE_HEAD_V2, FILE_SIZES_V2, FILE_TAIL_V2),
    };
    format!(
        r#"{{"type":"record","name":"{name}","fields":[{head}{{"name":"partition","type":{{"type":"record","name":"r102","fields":[{partition_fields}]}},"field-id":102}},{sizes}{FILE_STATS}{tail}]}}"#
    )
}

pub(super) fn manifest_entry(version: FormatVersion, partition_fields: &str) -> String {
    let head = match version {
        FormatVersion::V1 => ENTRY_HEAD_V1,
        FormatVersion::V2 | FormatVersion::V3 => ENTRY_HEAD_V2,
    };
    let data_file = data_file("r2", version, partition_fields);
    format!(
        r#"{{"type":"record","name":"manifest_entry","fields":[{STATUS},{head}{{"name":"data_file","type":{data_file},"field-id":2}}]}}"#
    )
}
