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

use std::fs::File;
use std::io::BufReader;

use repark_iceberg_format::catalog::{TableIdent, TableUpdate};
use repark_iceberg_format::spec::{MAIN_BRANCH, TableMetadata};
use repark_iceberg_io::FileIO;
use repark_iceberg_scan::table::Table;

#[test]
fn test_construct_default_main_branch() {
    let file = File::open(format!(
        "{}/testdata/table_metadata/{}",
        env!("CARGO_MANIFEST_DIR"),
        "TableMetadataV2Valid.json"
    ))
    .unwrap();
    let reader = BufReader::new(file);
    let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

    let table = Table::builder()
        .metadata(resp)
        .metadata_location("s3://bucket/test/location/metadata/v1.json".to_string())
        .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
        .file_io(FileIO::new_with_memory())
        .build()
        .unwrap();

    assert_eq!(
        table.metadata().refs.get(MAIN_BRANCH).unwrap().snapshot_id,
        table.metadata().current_snapshot_id().unwrap()
    );
}

#[test]
fn test_remove_schemas() {
    let file = File::open(format!(
        "{}/testdata/table_metadata/{}",
        env!("CARGO_MANIFEST_DIR"),
        "TableMetadataV2Valid.json"
    ))
    .unwrap();
    let reader = BufReader::new(file);
    let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

    let table = Table::builder()
        .metadata(resp)
        .metadata_location("s3://bucket/test/location/metadata/v1.json".to_string())
        .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
        .file_io(FileIO::new_with_memory())
        .build()
        .unwrap();

    assert_eq!(2, table.metadata().schemas.len());

    {
        let meta_data_builder = table.metadata().clone().into_builder(None);
        meta_data_builder.remove_schemas(&[1]).unwrap_err();
    }

    let mut meta_data_builder = table.metadata().clone().into_builder(None);
    meta_data_builder = meta_data_builder.remove_schemas(&[0]).unwrap();
    let build_result = meta_data_builder.build().unwrap();
    assert_eq!(1, build_result.metadata.schemas.len());
    assert_eq!(1, build_result.metadata.current_schema_id);
    assert_eq!(1, build_result.metadata.current_schema().schema_id());
    assert_eq!(1, build_result.changes.len());

    let remove_schema_ids =
        if let TableUpdate::RemoveSchemas { schema_ids } = &build_result.changes[0] {
            schema_ids
        } else {
            unreachable!("Expected RemoveSchema change")
        };
    assert_eq!(remove_schema_ids, &[0]);
}
