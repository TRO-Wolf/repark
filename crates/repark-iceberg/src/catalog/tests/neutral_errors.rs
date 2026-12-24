use std::collections::HashMap;
use std::path::Path;

use datafusion::error::DataFusionError;

use crate::catalog::{
    CatalogCaches, IcebergCacheSettings, MANIFEST_CACHE_BYTES_KEY, METADATA_CACHE_ENTRIES_KEY,
    METADATA_CACHE_KEY, METADATA_CACHE_KEY_ALT, classify_location_backend, file_io_for_location,
    hadoop_catalog, memory_catalog, storage_factory_for_location,
};

const LOCATIONS: [(&str, &str); 3] = [
    (
        "gs://made-up-bucket/warehouse",
        "unsupported storage scheme `gs://` in location `gs://made-up-bucket/warehouse`: RePark \
         selects a `FileIO` backend by scheme and supports `s3://`, `s3a://`, `file://`, or a \
         bare absolute filesystem path",
    ),
    (
        "s3:/made-up-bucket/warehouse",
        "malformed storage location `s3:/made-up-bucket/warehouse`: a `:` before the first `/` \
         looks like a mistyped URI scheme — did you mean `scheme://…`? RePark supports `s3://`, \
         `s3a://`, `file://`, or a bare absolute filesystem path",
    ),
    (
        "relative/warehouse",
        "storage location `relative/warehouse` is not an absolute path: a bare filesystem \
         warehouse path must start with `/`. RePark supports `s3://`, `s3a://`, `file://`, or a \
         bare absolute filesystem path",
    ),
];

const SETTINGS: [(&str, &str, &str); 5] = [
    (
        METADATA_CACHE_KEY,
        "maybe",
        "config `repark.iceberg.metadataCache` must be `true` or `false` (got \"maybe\")",
    ),
    (
        METADATA_CACHE_KEY_ALT,
        "maybe",
        "config `repark.iceberg.metadata_cache` (alias of `repark.iceberg.metadataCache`) must \
         be `true` or `false` (got \"maybe\")",
    ),
    (
        METADATA_CACHE_ENTRIES_KEY,
        "many",
        "config `repark.iceberg.metadataCacheEntries` must be a positive integer (got \"many\")",
    ),
    (
        METADATA_CACHE_ENTRIES_KEY,
        "0",
        "config `repark.iceberg.metadataCacheEntries` must be >= 1 (got 0)",
    ),
    (
        MANIFEST_CACHE_BYTES_KEY,
        "-1",
        "config `repark.iceberg.manifestCacheBytes` must be an integer in [0, 2^64) (got \"-1\")",
    ),
];

fn plan_text(error: DataFusionError) -> String {
    match error {
        DataFusionError::Plan(text) => text,
        other => panic!("not a plan error: {other:?}"),
    }
}

#[tokio::test]
async fn every_location_error_reaches_each_entry_point_as_the_same_plan_error() {
    let empty = HashMap::<String, String>::new();
    for (location, text) in LOCATIONS {
        let answers = [
            classify_location_backend(location).map(|_| ()),
            storage_factory_for_location(location).map(|_| ()),
            file_io_for_location(location, &empty).map(|_| ()),
            memory_catalog(location).await.map(|_| ()),
            hadoop_catalog(
                location,
                Path::new("/made-up-root"),
                &CatalogCaches::disabled(),
                &empty,
            )
            .await
            .map(|_| ()),
        ];
        for answer in answers {
            assert_eq!(plan_text(answer.expect_err(location)), text);
        }
    }
}

#[test]
fn every_cache_setting_error_is_the_same_plan_error() {
    for (key, value, text) in SETTINGS {
        let config = HashMap::from([(key.to_string(), value.to_string())]);
        let error = IcebergCacheSettings::from_config_map(&config).expect_err(key);
        assert_eq!(plan_text(error), text);
    }
}
