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

use repark_iceberg_catalog::catalog::Catalog;
use repark_iceberg_format::expr::Predicate;
use repark_iceberg_scan::table::Table;
use repark_iceberg_write::dml::DmlError;

use super::{
    IsolationLevel, maybe_to_branch, maybe_validate_from_snapshot, resolve_scan_snapshot_id,
};
use crate::transaction::{ApplyTransactionAction, Transaction};

pub struct Unchanged<'a> {
    pub table: &'a Table,
    pub catalog: &'a dyn Catalog,
    pub prune: Option<Predicate>,
    pub isolation: IsolationLevel,
    pub commit_branch: Option<&'a str>,
}

impl Unchanged<'_> {
    pub async fn commit(self) -> Result<(), DmlError> {
        let scan_snapshot_id =
            resolve_scan_snapshot_id(self.table, self.commit_branch).map_err(DmlError::Iceberg)?;
        let tx = Transaction::new(self.table);
        let mut action = tx
            .overwrite_files()
            .allow_empty_commit()
            .conflict_detection_filter(self.prune.unwrap_or(Predicate::AlwaysTrue))
            .validate_no_conflicting_deletes();
        action = maybe_validate_from_snapshot(action, scan_snapshot_id, |action, snapshot_id| {
            action.validate_from_snapshot(snapshot_id)
        });
        if self.isolation == IsolationLevel::Serializable {
            action = action.validate_no_conflicting_data();
        }
        let action = maybe_to_branch(action, self.commit_branch, |action, branch| {
            action.to_branch(branch)
        });
        action
            .apply(tx)
            .map_err(DmlError::Iceberg)?
            .commit(self.catalog)
            .await
            .map_err(DmlError::Iceberg)?;
        Ok(())
    }
}
