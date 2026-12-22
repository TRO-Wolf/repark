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

use repark_iceberg_format::catalog::{NamespaceIdent, TableCreation, TableIdent};
use repark_iceberg_format::spec::{NestedField, PrimitiveType, Schema, Type};
use repark_iceberg_scan::table::Table;
use tempfile::TempDir;

use super::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use crate::catalog::{Catalog, CatalogBuilder};

pub(crate) fn temp_path() -> String {
    let temp_dir = TempDir::new().unwrap();
    temp_dir.path().to_str().unwrap().to_string()
}

pub async fn new_memory_catalog() -> impl Catalog {
    let warehouse_location = temp_path();
    MemoryCatalogBuilder::default()
        .load(
            "memory",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse_location)]),
        )
        .await
        .unwrap()
}

pub async fn create_namespace<C: Catalog>(catalog: &C, namespace_ident: &NamespaceIdent) {
    let _ = catalog
        .create_namespace(namespace_ident, HashMap::new())
        .await
        .unwrap();
}

pub fn simple_table_schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "foo", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .unwrap()
}

pub(crate) async fn create_table<C: Catalog>(catalog: &C, table_ident: &TableIdent) -> Table {
    catalog
        .create_table(
            &table_ident.namespace,
            TableCreation::builder()
                .name(table_ident.name().into())
                .schema(simple_table_schema())
                .build(),
        )
        .await
        .unwrap()
}

pub async fn create_table_with_namespace<C: Catalog>(catalog: &C) -> Table {
    let namespace_ident = NamespaceIdent::new("abc".into());
    create_namespace(catalog, &namespace_ident).await;

    let table_ident = TableIdent::new(namespace_ident, "test".to_string());
    create_table(catalog, &table_ident).await
}
