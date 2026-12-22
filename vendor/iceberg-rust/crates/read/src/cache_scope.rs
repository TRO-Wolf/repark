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

use repark_iceberg_io::{
    S3_ACCESS_KEY_ID, S3_ASSUME_ROLE_ARN, S3_ASSUME_ROLE_EXTERNAL_ID, S3_ASSUME_ROLE_SESSION_NAME,
};
use uuid::Uuid;

const CREDENTIAL_CONTEXT_PROP_KEYS: &[&str] = &[
    "aws_access_key_id",
    "profile_name",
    S3_ACCESS_KEY_ID,
    S3_ASSUME_ROLE_ARN,
    S3_ASSUME_ROLE_EXTERNAL_ID,
    S3_ASSUME_ROLE_SESSION_NAME,
];

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[allow(missing_docs)]
pub struct CacheScope {
    catalog_identity: Arc<str>,
    credential_context: Arc<str>,
}

#[allow(missing_docs)]
impl CacheScope {
    pub fn new(
        catalog_identity: impl Into<Arc<str>>,
        credential_context: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            catalog_identity: catalog_identity.into(),
            credential_context: credential_context.into(),
        }
    }

    pub fn isolated(catalog_identity: impl Into<Arc<str>>) -> Self {
        Self::new(catalog_identity, Self::unique_instance_context())
    }

    pub fn unique_instance_context() -> String {
        format!("instance:{}", Uuid::new_v4().simple())
    }

    pub fn credential_context_from_props(props: &HashMap<String, String>) -> Option<String> {
        let mut parts: Vec<String> = CREDENTIAL_CONTEXT_PROP_KEYS
            .iter()
            .filter_map(|key| props.get(*key).map(|value| format!("{key}={value}")))
            .collect();
        parts.sort();
        (!parts.is_empty()).then(|| parts.join(";"))
    }

    pub fn for_catalog(
        catalog_identity: impl Into<Arc<str>>,
        credential_context: Option<String>,
        props: &HashMap<String, String>,
    ) -> Self {
        match credential_context.or_else(|| Self::credential_context_from_props(props)) {
            Some(context) => Self::new(catalog_identity, context),
            None => Self::isolated(catalog_identity),
        }
    }

    pub fn catalog_identity(&self) -> &str {
        &self.catalog_identity
    }
}

#[cfg(test)]
mod scope_tests {
    include!("table_metadata_cache_scope_tests.rs");
}
