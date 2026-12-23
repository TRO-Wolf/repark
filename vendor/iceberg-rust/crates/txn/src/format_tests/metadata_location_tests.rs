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

use repark_iceberg_error::ErrorKind;

#[tokio::test]
async fn register_hadoop_named_metadata_then_commit_writes_v_n_plus_one() {
    use std::collections::HashMap;

    use repark_iceberg_catalog::catalog::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use repark_iceberg_catalog::catalog::{Catalog, CatalogBuilder};
    use repark_iceberg_format::catalog::{NamespaceIdent, TableCreation, TableIdent};
    use repark_iceberg_format::spec::{NestedField, PrimitiveType, Schema, Type};

    use crate::transaction::{ApplyTransactionAction, Transaction};

    let catalog = MemoryCatalogBuilder::default()
        .load(
            "mem",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                "/f14-hadoop-wh".to_string(),
            )]),
        )
        .await
        .expect("load catalog");

    let ns = NamespaceIdent::new("ns".into());
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("namespace");
    let source = catalog
        .create_table(
            &ns,
            TableCreation::builder()
                .name("src".into())
                .schema(
                    Schema::builder()
                        .with_fields(vec![
                            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))
                                .into(),
                        ])
                        .build()
                        .expect("schema"),
                )
                .build(),
        )
        .await
        .expect("create source");

    let v3 = format!("{}/metadata/v3.metadata.json", source.metadata().location());
    source
        .metadata()
        .write_to(source.file_io(), &v3)
        .await
        .expect("write v3");

    let ident = TableIdent::new(ns, "hadoop".into());
    let registered = catalog
        .register_table(&ident, v3)
        .await
        .expect("register v3");
    assert_eq!(
        registered.metadata_location().expect("location"),
        format!("{}/metadata/v3.metadata.json", source.metadata().location())
    );

    let tx = Transaction::new(&registered);
    let committed = tx
        .update_table_properties()
        .set("k".to_string(), "v".to_string())
        .apply(tx)
        .expect("apply")
        .commit(&catalog)
        .await
        .expect("commit after hadoop register");

    assert_eq!(
        committed.metadata_location().expect("next location"),
        format!("{}/metadata/v4.metadata.json", source.metadata().location())
    );
    assert_eq!(
        committed
            .metadata()
            .properties()
            .get("k")
            .map(String::as_str),
        Some("v")
    );
}

#[tokio::test]
async fn hadoop_pointer_commit_refuses_write_metadata_path() {
    use std::collections::HashMap;

    use repark_iceberg_catalog::catalog::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use repark_iceberg_catalog::catalog::{Catalog, CatalogBuilder};
    use repark_iceberg_format::catalog::{NamespaceIdent, TableCreation, TableIdent};
    use repark_iceberg_format::spec::{NestedField, PrimitiveType, Schema, Type};

    use crate::transaction::{ApplyTransactionAction, Transaction};

    let catalog = MemoryCatalogBuilder::default()
        .load(
            "mem",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                "/f14-hadoop-wh".to_string(),
            )]),
        )
        .await
        .expect("load catalog");

    let ns = NamespaceIdent::new("ns".into());
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("namespace");
    let source = catalog
        .create_table(
            &ns,
            TableCreation::builder()
                .name("src".into())
                .schema(
                    Schema::builder()
                        .with_fields(vec![
                            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))
                                .into(),
                        ])
                        .build()
                        .expect("schema"),
                )
                .build(),
        )
        .await
        .expect("create source");

    let v3 = format!("{}/metadata/v3.metadata.json", source.metadata().location());
    source
        .metadata()
        .write_to(source.file_io(), &v3)
        .await
        .expect("write v3");

    let ident = TableIdent::new(ns, "hadoop".into());
    let registered = catalog
        .register_table(&ident, v3.clone())
        .await
        .expect("register v3");

    let tx = Transaction::new(&registered);
    let err = match tx
        .update_table_properties()
        .set("write.metadata.path".to_string(), "/alt-meta".to_string())
        .apply(tx)
        .expect("apply")
        .commit(&catalog)
        .await
    {
        Ok(_) => {
            panic!("a hadoop-convention commit carrying write.metadata.path must fail")
        }
        Err(e) => e,
    };
    assert_eq!(err.kind(), ErrorKind::DataInvalid);
    assert!(
        err.message()
            .contains("Hadoop path-based tables cannot relocate metadata"),
        "the refusal must carry Java's message, got: {err}"
    );

    let loaded = catalog.load_table(&ident).await.expect("load back");
    assert_eq!(
        loaded.metadata_location().expect("location"),
        v3,
        "a refused commit must not move the catalog pointer"
    );
    assert!(
        registered
            .file_io()
            .list("/alt-meta")
            .await
            .expect("list /alt-meta")
            .is_empty(),
        "no metadata file may land under write.metadata.path"
    );
    assert!(
        !registered
            .file_io()
            .exists(format!(
                "{}/metadata/v4.metadata.json",
                source.metadata().location()
            ))
            .await
            .expect("v4 exists check"),
        "no next-version file may land under the pointer directory either"
    );
}

#[tokio::test]
async fn write_metadata_path_relocates_metadata_files_on_memory_catalog() {
    use std::collections::HashMap;

    use repark_iceberg_catalog::catalog::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use repark_iceberg_catalog::catalog::{Catalog, CatalogBuilder};
    use repark_iceberg_format::catalog::{
        MetadataLocation, NamespaceIdent, TableCreation, TableIdent,
    };
    use repark_iceberg_format::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Literal, NestedField, PartitionSpec,
        PrimitiveType, Schema, Struct, Transform, Type,
    };

    use crate::transaction::{ApplyTransactionAction, Transaction};

    let catalog = MemoryCatalogBuilder::default()
        .load(
            "mem",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), "/wh".to_string())]),
        )
        .await
        .expect("load catalog");

    let ns = NamespaceIdent::new("ns".into());
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("namespace");

    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "cat", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema");
    let spec = PartitionSpec::builder(schema.clone())
        .add_partition_field("cat", "cat", Transform::Identity)
        .expect("spec field")
        .build()
        .expect("spec");

    let ident = TableIdent::new(ns, "metadata_path".into());
    let table = catalog
        .create_table(
            ident.namespace(),
            TableCreation::builder()
                .name("metadata_path".into())
                .schema(schema)
                .partition_spec(spec)
                .properties(HashMap::from([(
                    "write.metadata.path".to_string(),
                    "/alt-meta".to_string(),
                )]))
                .build(),
        )
        .await
        .expect("create with write.metadata.path");

    let create_location = table.metadata_location().expect("create location");
    assert!(
        create_location.starts_with("/alt-meta/00000-")
            && create_location.ends_with(".metadata.json"),
        "create metadata must land under write.metadata.path, got {create_location}"
    );
    let parsed = MetadataLocation::from_file_path(create_location)
        .expect("the catalog pointer must round-trip through MetadataLocation parsing");
    assert_eq!(parsed.version, 0);

    let mut data_file = DataFileBuilder::default();
    data_file
        .content(DataContentType::Data)
        .file_path("/wh/ns/metadata_path/data/cat=x/f1.parquet".to_string())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(100)
        .record_count(1)
        .partition_spec_id(0)
        .partition(Struct::from_iter([Some(Literal::string("x"))]));
    let tx = Transaction::new(&table);
    let table = tx
        .fast_append()
        .add_data_files(vec![data_file.build().expect("data file")])
        .apply(tx)
        .expect("apply")
        .commit(&catalog)
        .await
        .expect("append commit");

    let append_location = table.metadata_location().expect("append location");
    assert!(
        append_location.starts_with("/alt-meta/00001-"),
        "commit metadata must land under write.metadata.path, got {append_location}"
    );

    let snapshot = table.metadata().current_snapshot().expect("snapshot");
    assert!(
        snapshot.manifest_list().starts_with("/alt-meta/snap-"),
        "manifest list must land under write.metadata.path, got {}",
        snapshot.manifest_list()
    );
    let manifest_list = snapshot
        .load_manifest_list(table.file_io(), table.metadata())
        .await
        .expect("manifest list");
    let manifest_paths: Vec<&str> = manifest_list
        .entries()
        .iter()
        .map(|entry| entry.manifest_path.as_str())
        .collect();
    assert!(!manifest_paths.is_empty());
    for path in &manifest_paths {
        assert!(
            path.starts_with("/alt-meta/") && path.ends_with("-m0.avro"),
            "manifest must land under write.metadata.path, got {path}"
        );
    }

    let tx = Transaction::new(&table);
    let committed = tx
        .update_table_properties()
        .set("k".to_string(), "v".to_string())
        .apply(tx)
        .expect("apply")
        .commit(&catalog)
        .await
        .expect("update commit");
    assert!(
        committed
            .metadata_location()
            .expect("update location")
            .starts_with("/alt-meta/00002-"),
        "the next catalog update keeps writing under write.metadata.path"
    );

    let loaded = catalog.load_table(&ident).await.expect("load back");
    let loaded_location = loaded.metadata_location().expect("loaded location");
    let parsed = MetadataLocation::from_file_path(loaded_location)
        .expect("the relocated pointer round-trips through MetadataLocation parsing");
    assert_eq!(parsed.version, 2);
    assert_eq!(
        loaded.metadata().location(),
        "/wh/ns/metadata_path",
        "the table location itself never moves"
    );
}
