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

//! Namespace location resolution and scheme-selected `FileIO`.

use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::Arc;

use repark_iceberg_error::{Error, ErrorKind, Result};

use crate::{FileIO, FileIOBuilder, StorageFactory};

/// Namespace warehouse key documented by `RePark` and Java's Glue catalog.
pub const NAMESPACE_LOCATION_PROPERTY: &str = "location";

/// Namespace key currently mapped to Glue `locationUri` by the fork.
pub const NAMESPACE_LOCATION_URI_PROPERTY: &str = "location_uri";

/// Resolve a namespace location with deterministic `location`, then `location_uri`, precedence.
pub fn resolve_namespace_location<S: BuildHasher>(
    properties: &HashMap<String, String, S>,
) -> Option<&str> {
    properties
        .get(NAMESPACE_LOCATION_PROPERTY)
        .or_else(|| properties.get(NAMESPACE_LOCATION_URI_PROPERTY))
        .map(String::as_str)
}

/// Mirror `location` to `location_uri` without clobbering explicit values.
pub fn mirror_namespace_location_keys<S: BuildHasher>(properties: &mut HashMap<String, String, S>) {
    let Some(location) = properties.get(NAMESPACE_LOCATION_PROPERTY).cloned() else {
        return;
    };
    properties
        .entry(NAMESPACE_LOCATION_URI_PROPERTY.to_string())
        .or_insert(location);
}

// Scheme-based FileIO selection.

/// The storage backend a table-location URI scheme selects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocationBackend {
    /// `file://` or a bare **absolute** filesystem path → native local-filesystem storage.
    LocalFs,
    ObjectStoreS3 {
        configured_scheme: String,
    },
}

/// Classify a location as S3, local filesystem, or a loud unsupported-form error.
pub fn classify_location_backend(location: &str) -> Result<LocationBackend> {
    let Some((scheme, _rest)) = location.split_once("://") else {
        // No `scheme://` — the location must be a bare *absolute* filesystem path.
        return classify_bare_location(location);
    };
    let scheme = scheme.to_ascii_lowercase();
    match scheme.as_str() {
        "file" => Ok(LocationBackend::LocalFs),
        "s3" | "s3a" => Ok(LocationBackend::ObjectStoreS3 {
            configured_scheme: scheme,
        }),
        other => Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "unsupported storage scheme `{other}://` in location `{location}`: RePark selects a \
                 `FileIO` backend by scheme and supports `s3://`, `s3a://`, `file://`, or a bare \
                 absolute filesystem path"
            ),
        )),
    }
}

/// Classify a scheme-less location.
pub(crate) fn classify_bare_location(location: &str) -> Result<LocationBackend> {
    if has_colon_before_first_slash(location) {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "malformed storage location `{location}`: a `:` before the first `/` looks like a \
                 mistyped URI scheme — did you mean `scheme://…`? RePark supports `s3://`, `s3a://`, \
                 `file://`, or a bare absolute filesystem path"
            ),
        ));
    }
    if !location.starts_with('/') {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "storage location `{location}` is not an absolute path: a bare filesystem warehouse \
                 path must start with `/`. RePark supports `s3://`, `s3a://`, `file://`, or a bare \
                 absolute filesystem path"
            ),
        ));
    }
    Ok(LocationBackend::LocalFs)
}

/// Whether `location` has a `:` before its first `/` — or a `:` and no `/` at all.
pub fn has_colon_before_first_slash(location: &str) -> bool {
    match (location.find(':'), location.find('/')) {
        (Some(colon), Some(slash)) => colon < slash,
        (Some(_), None) => true,
        (None, _) => false,
    }
}

pub fn file_io_from<S: BuildHasher>(
    factory: Arc<dyn StorageFactory>,
    props: &HashMap<String, String, S>,
) -> FileIO {
    FileIOBuilder::new(factory).with_props(props.iter()).build()
}

#[cfg(test)]
#[path = "location_tests.rs"]
mod tests;
