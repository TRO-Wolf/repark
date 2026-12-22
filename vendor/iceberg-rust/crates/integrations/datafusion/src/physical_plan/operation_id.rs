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

use std::fmt::{Display, Formatter};

use datafusion::common::{DataFusionError, Result as DFResult};
use iceberg::table::Table;
use iceberg::{Catalog, Error, ErrorKind};

use crate::physical_plan::commit::OPERATION_ID_PROP;
use crate::to_datafusion_error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IcebergOperationId(String);

impl IcebergOperationId {
    pub fn try_new(operation_id: impl Into<String>) -> iceberg::Result<Self> {
        let operation_id = operation_id.into();
        if operation_id.trim().is_empty() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "an Iceberg operation id must not be empty or whitespace",
            ));
        }
        Ok(Self(operation_id))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationIdReused {
    operation_id: String,
    snapshot_id: i64,
}

impl OperationIdReused {
    pub fn operation_id(&self) -> &str {
        &self.operation_id
    }

    pub fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }
}

impl Display for OperationIdReused {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "operation id {} already marks snapshot {} in the {OPERATION_ID_PROP} snapshot \
             summary property; supply a new operation id for every statement execution",
            self.operation_id, self.snapshot_id
        )
    }
}

impl std::error::Error for OperationIdReused {}

pub fn commit_operation_id(error: &DataFusionError) -> Option<&str> {
    let mut node: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = node {
        if let Some(iceberg_error) = current.downcast_ref::<Error>()
            && let Some(operation_id) = iceberg_error.context_value(OPERATION_ID_PROP)
        {
            return Some(operation_id);
        }
        node = current.source();
    }
    None
}

pub(crate) fn commit_error(error: Error, operation_id: &str) -> DataFusionError {
    if error.context_value(OPERATION_ID_PROP) == Some(operation_id) {
        return to_datafusion_error(error);
    }
    to_datafusion_error(error.with_context(OPERATION_ID_PROP, operation_id))
}

pub(crate) fn refuse_marked_operation_id(table: &Table, operation_id: &str) -> DFResult<()> {
    let marked = table.metadata().snapshots().find(|snapshot| {
        snapshot
            .summary()
            .additional_properties
            .get(OPERATION_ID_PROP)
            .is_some_and(|stamped| stamped == operation_id)
    });
    match marked {
        None => Ok(()),
        Some(snapshot) => Err(to_datafusion_error(
            Error::new(
                ErrorKind::PreconditionFailed,
                "the supplied operation id already marks a snapshot; nothing was committed",
            )
            .with_source(OperationIdReused {
                operation_id: operation_id.to_string(),
                snapshot_id: snapshot.snapshot_id(),
            }),
        )),
    }
}

pub(crate) async fn refuse_reused_operation_id(
    catalog: &dyn Catalog,
    table: &Table,
    operation_id: &str,
) -> DFResult<()> {
    let current = catalog
        .load_table(table.identifier())
        .await
        .map_err(|error| commit_error(error, operation_id))?;
    refuse_marked_operation_id(&current, operation_id)
}
