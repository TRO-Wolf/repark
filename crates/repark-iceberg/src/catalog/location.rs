use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
pub(crate) use iceberg::io::location::file_io_from;
#[cfg(test)]
pub(crate) use iceberg::io::location::{LocationBackend, has_colon_before_first_slash};
pub use iceberg::io::location::{
    NAMESPACE_LOCATION_PROPERTY, NAMESPACE_LOCATION_URI_PROPERTY, mirror_namespace_location_keys,
    resolve_namespace_location,
};
use iceberg::io::{FileIO, StorageFactory};

fn plan_error(error: &iceberg::Error) -> DataFusionError {
    DataFusionError::Plan(error.message().to_string())
}

#[cfg(test)]
pub(crate) fn classify_location_backend(location: &str) -> Result<LocationBackend> {
    iceberg::io::location::classify_location_backend(location).map_err(|error| plan_error(&error))
}

#[allow(clippy::missing_errors_doc)]
pub fn storage_factory_for_location(location: &str) -> Result<Arc<dyn StorageFactory>> {
    iceberg_storage_object_store::storage_factory_for_location(location)
        .map_err(|error| plan_error(&error))
}

#[allow(clippy::missing_errors_doc)]
pub fn file_io_for_location<S: BuildHasher>(
    location: &str,
    props: &HashMap<String, String, S>,
) -> Result<FileIO> {
    let factory = storage_factory_for_location(location)?;
    Ok(file_io_from(factory, props))
}
