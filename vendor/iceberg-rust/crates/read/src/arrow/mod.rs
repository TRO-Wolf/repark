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

pub mod avro_reader;

#[allow(missing_docs)]
pub mod changelog_reader;
mod nested_projection;
pub use changelog_reader::{ChangelogReader, changelog_arrow_fields, changelog_arrow_schema};

pub mod caching_delete_file_loader;
/// Delete File loader
pub mod delete_file_loader;
pub(crate) mod delete_filter;
pub(crate) mod eq_delete_schema;
pub use delete_filter::DeleteFilter;
pub(crate) mod equality_delete_set;
mod field_id_stamping;
#[cfg(test)]
mod field_id_stamping_tests;

mod footer_cache;
mod idless_read;
pub use footer_cache::{ParquetFooterCache, ParquetFooterCacheStats, TableFooterCache};
pub(crate) mod coalesce_stream;
mod int96;
pub mod null_propagation;
mod open_parquet;
pub mod orc_reader;
pub mod partition_constant;
pub mod partition_values;
mod pos_apply;
pub(crate) mod pos_del_claim;
pub(crate) mod pos_delete_parse;
mod ranges;
pub mod read_metrics;
mod reader;
pub mod record_batch_predicate;
pub mod record_batch_transformer;
mod row_cap;
pub(crate) mod row_filter_plan;
mod value;

pub use read_metrics::{ClockedStream, ReadCounter, ReadMetrics};
pub use reader::*;
pub use value::*;

#[cfg(test)]
mod evolution_nested_null_tests;
#[cfg(test)]
mod footer_cache_tests;
#[cfg(test)]
mod open_parquet_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod page_prune_fixture;
#[cfg(test)]
mod page_prune_tests;
#[cfg(test)]
mod page_prune_tests_2;
#[cfg(test)]
mod record_batch_predicate_container_tests;
#[cfg(test)]
mod row_filter_nested_tests;
