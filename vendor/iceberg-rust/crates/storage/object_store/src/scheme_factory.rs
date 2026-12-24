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

use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::Arc;

use repark_iceberg_error::Result;
use repark_iceberg_io::location::{LocationBackend, classify_location_backend, file_io_from};
use repark_iceberg_io::{FileIO, LocalFsStorageFactory, StorageFactory};

use crate::S3StorageFactory;

pub const GLUE_DEFAULT_CONFIGURED_SCHEME: &str = "s3a";

pub const S3TABLES_DEFAULT_CONFIGURED_SCHEME: &str = "s3";

#[must_use]
pub fn glue_default_storage_factory() -> S3StorageFactory {
    S3StorageFactory::new(GLUE_DEFAULT_CONFIGURED_SCHEME)
}

#[must_use]
pub fn s3tables_default_storage_factory() -> S3StorageFactory {
    S3StorageFactory::new(S3TABLES_DEFAULT_CONFIGURED_SCHEME)
}

/// The [`StorageFactory`] a table `location`'s scheme selects.
/// # Errors
/// Propagates [`classify_location_backend`]'s error for an unsupported scheme.
pub fn storage_factory_for_location(location: &str) -> Result<Arc<dyn StorageFactory>> {
    match classify_location_backend(location)? {
        LocationBackend::LocalFs => Ok(Arc::new(LocalFsStorageFactory)),
        LocationBackend::ObjectStoreS3 { configured_scheme } => {
            Ok(Arc::new(S3StorageFactory::new(configured_scheme)))
        }
    }
}

/// A [`FileIO`] for `location`, built from the scheme-selected factory and catalog `props`.
/// # Errors
/// Propagates [`classify_location_backend`]'s error for an unsupported scheme.
pub fn file_io_for_location<S: BuildHasher>(
    location: &str,
    props: &HashMap<String, String, S>,
) -> Result<FileIO> {
    let factory = storage_factory_for_location(location)?;
    Ok(file_io_from(factory, props))
}

#[cfg(test)]
#[path = "scheme_factory_tests.rs"]
mod tests;
