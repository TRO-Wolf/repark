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

//! Apache Iceberg Official Native Rust Implementation
//!
//! # Examples
//!
//! ## Scan A Table
//!
//! ```rust, no_run
//! use std::collections::HashMap;
//!
//! use futures::TryStreamExt;
//! use iceberg::io::{FileIO, FileIOBuilder};
//! use iceberg::memory::MemoryCatalogBuilder;
//! use iceberg::{Catalog, CatalogBuilder, MemoryCatalog, Result, TableIdent};
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> Result<()> {
//!     // Connect to a catalog.
//!     use iceberg::memory::MEMORY_CATALOG_WAREHOUSE;
//!     let catalog = MemoryCatalogBuilder::default()
//!         .load(
//!             "memory",
//!             HashMap::from([(
//!                 MEMORY_CATALOG_WAREHOUSE.to_string(),
//!                 "file:///path/to/warehouse".to_string(),
//!             )]),
//!         )
//!         .await?;
//!     // Load table from catalog.
//!     let table = catalog
//!         .load_table(&TableIdent::from_strs(["hello", "world"])?)
//!         .await?;
//!     // Build table scan.
//!     let stream = table
//!         .scan()
//!         .select(["name", "id"])
//!         .build()?
//!         .to_arrow()
//!         .await?;
//!
//!     // Consume this stream like arrow record batch stream.
//!     let _data: Vec<_> = stream.try_collect().await?;
//!     Ok(())
//! }
//! ```

#![deny(missing_docs)]

extern crate core;

use repark_iceberg_error::error;
pub use repark_iceberg_error::{Error, ErrorKind, Result, ensure_data_valid};

mod catalog;

pub use catalog::*;

pub mod table;
pub mod view;

mod avro;
pub mod cache;
pub mod events;
pub mod io;

pub mod inspect;
/// Table maintenance actions (`DeleteOrphanFiles`, …) — the engine-agnostic ports of Java's
/// `org.apache.iceberg.actions` that operate on a committed table rather than producing a snapshot.
pub mod maintenance;
pub mod metrics;
pub mod scan;

pub mod expr;
pub mod transaction;

mod runtime;

pub mod arrow;
#[cfg(test)]
mod catalog_tests;
pub(crate) mod delete_file_index;
#[cfg(test)]
mod format_tests;
mod output_spec;
mod pos_delete_schema;
#[cfg(test)]
mod read_tests;
#[cfg(test)]
mod scan_tests;
pub mod test_utils;
mod utils;
#[cfg(test)]
mod write_tests;
pub mod writer;

mod delete_vector_lookup;
pub use delete_vector_lookup::live_deletion_vectors_by_data_file;
pub mod delete_vector_container;
pub use repark_iceberg_format::{
    compression, delete_vector, metadata_columns, puffin, spec, transform, variant,
};
