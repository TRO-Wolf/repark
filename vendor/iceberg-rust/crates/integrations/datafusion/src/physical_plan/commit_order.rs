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

use std::sync::Arc;

use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::execution::config::SessionConfig;
use iceberg::dml::reordered_data_files;
use iceberg::spec::DataFile;

use crate::error::dml_error;

#[allow(clippy::type_complexity)]
pub struct DataFileCommitOrder(
    pub Arc<dyn Fn(Vec<DataFile>, &ConfigOptions) -> Vec<DataFile> + Send + Sync>,
);

impl std::fmt::Debug for DataFileCommitOrder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("DataFileCommitOrder")
            .field(&std::any::type_name::<Self>())
            .finish()
    }
}

impl DataFileCommitOrder {
    pub fn new(
        f: impl Fn(Vec<DataFile>, &ConfigOptions) -> Vec<DataFile> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(f))
    }
}

pub(crate) fn apply_commit_order(
    files: Vec<DataFile>,
    config: &SessionConfig,
) -> DFResult<Vec<DataFile>> {
    let Some(order) = config.get_extension::<DataFileCommitOrder>() else {
        return Ok(files);
    };
    reordered_data_files(files, |files| (order.0)(files, config.options())).map_err(dml_error)
}

#[cfg(test)]
#[path = "commit_order_tests.rs"]
mod tests;
