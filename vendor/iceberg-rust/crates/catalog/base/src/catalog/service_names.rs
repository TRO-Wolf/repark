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

use repark_iceberg_error::{Error, ErrorKind};

use crate::catalog::{NamespaceIdent, TableIdent};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServiceNames {
    Glue,
    S3Tables,
}

impl ServiceNames {
    pub fn absent_table(table: &TableIdent) -> Option<Error> {
        (table.namespace().len() != 1).then(|| {
            Error::new(
                ErrorKind::TableNotFound,
                format!("Invalid table identifier: {}", dotted(table)),
            )
        })
    }

    pub fn absent_namespace(self, namespace: &NamespaceIdent) -> Option<Error> {
        (self == Self::S3Tables && namespace.len() != 1).then(|| {
            Error::new(
                ErrorKind::NamespaceNotFound,
                format!("No such namespace: {namespace:?}"),
            )
        })
    }

    pub fn nested_namespace(self, namespace: &NamespaceIdent) -> Option<Error> {
        (self == Self::S3Tables && namespace.len() != 1).then(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Invalid namespace name: {namespace:?}, hierarchical namespaces are not \
                     supported"
                ),
            )
        })
    }
}

fn dotted(table: &TableIdent) -> String {
    table
        .namespace()
        .iter()
        .map(String::as_str)
        .chain(std::iter::once(table.name()))
        .collect::<Vec<_>>()
        .join(".")
}
