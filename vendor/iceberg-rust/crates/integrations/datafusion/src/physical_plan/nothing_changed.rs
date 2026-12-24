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

use datafusion::common::Result as DFResult;
use datafusion::execution::config::SessionConfig;
use iceberg::dml::Unchanged;

use crate::error::dml_error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitWhenNothingChanges;

pub(crate) async fn commit_if_asked(
    unchanged: Unchanged<'_>,
    config: &SessionConfig,
    changed: u64,
) -> DFResult<u64> {
    if changed > 0 || config.get_extension::<CommitWhenNothingChanges>().is_none() {
        return Ok(changed);
    }
    unchanged.commit().await.map_err(dml_error)?;
    Ok(changed)
}

#[cfg(test)]
#[path = "nothing_changed_tests.rs"]
mod tests;
