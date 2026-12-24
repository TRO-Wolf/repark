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
use std::sync::Arc;

use repark_iceberg_io::StorageFactory;
use repark_iceberg_io::counting_storage::CountingStorageFactory;
use repark_iceberg_io::io_stats::IcebergIoCounters;

use super::*;

#[test]
fn glue_and_s3tables_factories_are_the_fork_defaults() {
    assert_eq!(glue_default_storage_factory(), S3StorageFactory::new("s3a"));
    assert_eq!(glue_default_storage_factory().configured_scheme(), "s3a");
    assert_eq!(
        s3tables_default_storage_factory(),
        S3StorageFactory::new("s3")
    );
    assert_eq!(s3tables_default_storage_factory().configured_scheme(), "s3");
    assert_eq!(GLUE_DEFAULT_CONFIGURED_SCHEME, "s3a");
    assert_eq!(S3TABLES_DEFAULT_CONFIGURED_SCHEME, "s3");
}

#[test]
fn the_counting_factory_serializes_over_its_inner_factory() {
    let factory = CountingStorageFactory::new(
        Arc::new(glue_default_storage_factory()),
        Arc::new(IcebergIoCounters::new()),
    );
    let as_dyn: &dyn StorageFactory = &factory;
    let json = serde_json::to_value(as_dyn).unwrap();
    assert_eq!(json["type"], "CountingStorageFactory");
    assert_eq!(json["inner"]["type"], "S3StorageFactory");
    assert_eq!(json["inner"]["configured_scheme"], "s3a");
}

#[test]
fn factory_for_s3_is_object_store_s3() {
    let factory =
        storage_factory_for_location("s3://bucket/warehouse").expect("s3 factory builds offline");
    let debug = format!("{factory:?}");
    assert!(
        debug.contains("S3"),
        "an s3 location must select the S3 factory, got: {debug}"
    );
    assert!(
        !debug.contains("LocalFs"),
        "an s3 location must not select LocalFs, got: {debug}"
    );
    // Building a FileIO for it also does not contact S3 (storage is lazy on first use).
    file_io_for_location("s3://bucket/warehouse", &HashMap::<String, String>::new())
        .expect("s3 FileIO builds offline");
}

/// Structural: a bare/local location selects the local-filesystem factory.
#[test]
fn factory_for_local_is_local_fs() {
    let factory = storage_factory_for_location("/tmp/warehouse").expect("local factory builds");
    let debug = format!("{factory:?}");
    assert!(
        debug.contains("LocalFs"),
        "a local path must select the LocalFs factory, got: {debug}"
    );
}
