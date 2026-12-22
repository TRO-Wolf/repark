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

pub(crate) mod avro_reader;

mod nan_val_cnt_visitor;
mod nested_projection;
pub(crate) use nan_val_cnt_visitor::{NanValueCountVisitor, schema_needs_nan_value_counts};
#[allow(missing_docs)]
pub mod changelog_reader;
pub use changelog_reader::{ChangelogReader, changelog_arrow_fields, changelog_arrow_schema};

pub(crate) mod caching_delete_file_loader;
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
mod int96;
pub(crate) mod null_propagation;
mod open_parquet;
pub(crate) mod orc_reader;
pub(crate) mod partition_constant;
mod pos_apply;
pub(crate) mod pos_del_claim;
pub(crate) mod pos_delete_parse;
mod ranges;
mod reader;
pub(crate) mod record_batch_predicate;
/// RecordBatch projection utilities
pub mod record_batch_projector;
pub(crate) mod record_batch_transformer;
pub(crate) mod row_filter_plan;
mod value;

pub use reader::*;
pub use value::*;
/// Partition value calculator for computing partition values
pub mod partition_value_calculator;
pub use partition_value_calculator::*;

#[cfg(test)]
mod evolution_nested_null_tests;
#[cfg(test)]
mod footer_cache_tests;
#[cfg(test)]
mod open_parquet_tests;
#[cfg(test)]
mod page_prune_fixture;
#[cfg(test)]
mod page_prune_perf_tests;
#[cfg(test)]
mod page_prune_tests;
#[cfg(test)]
mod page_prune_tests_2;
/// Record batch partition splitter for partitioned tables
pub mod record_batch_partition_splitter;
#[cfg(test)]
mod record_batch_predicate_container_tests;
#[cfg(test)]
mod row_filter_nested_tests;
#[cfg(test)]
mod spark_fixture_tests;
pub use record_batch_partition_splitter::*;

#[cfg(test)]
mod changelog_reader_tests;
#[cfg(test)]
mod f_transform_arrow_types_1_tests;
