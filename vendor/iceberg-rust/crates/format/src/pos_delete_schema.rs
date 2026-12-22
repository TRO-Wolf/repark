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

use repark_iceberg_error::Result;

use crate::metadata_columns::{delete_file_path_field, delete_file_pos_field};
use crate::spec::Schema;

/// Builds the Iceberg position-delete schema: required `file_path: string` then `pos: long`.
/// The reserved ids come from [`crate::metadata_columns`], so they match Java.
pub fn pos_delete_schema() -> Result<Schema> {
    Schema::builder()
        .with_fields(vec![
            delete_file_path_field().clone(),
            delete_file_pos_field().clone(),
        ])
        .build()
}
