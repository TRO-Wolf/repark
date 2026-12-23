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

#![forbid(unsafe_code)]

mod catalog;
pub use catalog::*;
mod catalog_uuid_text;

mod error;
pub use error::*;

pub mod physical_plan;
/// Multi-partition scan knobs (pin 13 off-switch + pin 14 distinct `L`) and the scan plan node.
pub use physical_plan::{
    DataFileCommitOrder, IcebergScanOptions, IcebergTableScan, SingleRewriteWriter,
    ensure_iceberg_scan_options, split_files_by_size,
};
pub use physical_plan::{IcebergOperationId, OperationIdReused, commit_operation_id};
mod schema;
pub mod table;
pub use table::table_provider_factory::IcebergTableProviderFactory;
pub use table::*;

pub(crate) mod task_writer;
