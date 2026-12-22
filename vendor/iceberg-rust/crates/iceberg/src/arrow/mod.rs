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

//! Conversion between Iceberg and Arrow schema

pub(crate) use repark_iceberg_format::arrow::schema;
pub use repark_iceberg_format::arrow::schema::*;
pub use repark_iceberg_read::arrow::*;

mod nan_val_cnt_visitor;
pub(crate) use nan_val_cnt_visitor::{NanValueCountVisitor, schema_needs_nan_value_counts};
/// RecordBatch projection utilities
pub mod record_batch_projector;

/// Partition value calculator for computing partition values
pub mod partition_value_calculator;
pub use partition_value_calculator::*;

/// Record batch partition splitter for partitioned tables
pub mod record_batch_partition_splitter;
pub use record_batch_partition_splitter::*;
