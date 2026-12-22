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

use super::{DataContentType, DataFile, DataFileFormat, PrimitiveLiteral};
use crate::metadata_columns::RESERVED_FIELD_ID_DELETE_FILE_PATH;

/// Whether a delete file is a deletion vector. Java `ContentFileUtil.isDV` (L142-144):
/// `deleteFile.format() == FileFormat.PUFFIN`.
pub fn is_deletion_vector(data_file: &DataFile) -> bool {
    data_file.file_format() == DataFileFormat::Puffin
}

/// The single data file a delete file references, or `None` when it references more than one.
///
/// Mirrors Java `ContentFileUtil.referencedDataFile`, the routing predicate for position deletes.
/// A delete with a referenced data file goes into the path-keyed map, every other delete into the
/// `(spec_id, partition)`-keyed map. The same predicate decides which deletes
/// [`RemoveDanglingDeleteFiles`] may collect, so it lives in one place. A reader and a collector
/// that disagree about file-scoping is how a still-applicable delete gets deleted.
///
/// Three legs, in Java's order:
///
/// | # | rule |
/// |---|---|
/// | 1 | Equality deletes are never file-scoped. |
/// | 2 | `referenced_data_file` wins when set. Spark V2 writers never set it. |
/// | 3 | Else equal `file_path` bounds. Java `PositionDeleteWriter` uses this leg only. |
///
/// Absent, unequal, or truncated bounds stay partition-scoped.
pub fn referenced_data_file_location(delete_file: &DataFile) -> Option<String> {
    if delete_file.content_type() == DataContentType::EqualityDeletes {
        return None;
    }

    if let Some(referenced) = delete_file.referenced_data_file_ref() {
        return Some(referenced.to_string());
    }

    let lower = delete_file
        .lower_bounds()
        .get(&RESERVED_FIELD_ID_DELETE_FILE_PATH)?;
    let upper = delete_file
        .upper_bounds()
        .get(&RESERVED_FIELD_ID_DELETE_FILE_PATH)?;

    match (lower.literal(), upper.literal()) {
        (PrimitiveLiteral::String(lower), PrimitiveLiteral::String(upper)) if lower == upper => {
            Some(lower.clone())
        }
        _ => None,
    }
}
