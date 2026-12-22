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

use iceberg::io::{OSS_ACCESS_KEY_ID, OSS_ACCESS_KEY_SECRET, OSS_ENDPOINT};
use iceberg::{Error, ErrorKind, Result};
use opendal::services::OssConfig;
use opendal::{Configurator, Operator};
use url::Url;

use crate::utils::{
    HttpBackend, checked_relative_path, from_opendal_error, location_bucket, redacted_location,
};

/// Parse iceberg props to oss config.
pub(crate) fn oss_config_parse(mut m: HashMap<String, String>) -> Result<OssConfig> {
    let mut cfg: OssConfig = OssConfig::default();
    if let Some(endpoint) = m.remove(OSS_ENDPOINT) {
        cfg.endpoint = Some(endpoint);
    };
    if let Some(access_key_id) = m.remove(OSS_ACCESS_KEY_ID) {
        cfg.access_key_id = Some(access_key_id);
    };
    if let Some(access_key_secret) = m.remove(OSS_ACCESS_KEY_SECRET) {
        cfg.access_key_secret = Some(access_key_secret);
    };

    Ok(cfg)
}

pub(crate) fn oss_resolve(location: &str) -> Result<(String, &str)> {
    let bucket = location_bucket(location, "oss", "missing bucket")?;
    let relative_path = checked_relative_path(HttpBackend::Oss, location, &["oss"], &bucket)?
        .ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Invalid oss url: {}, should be under oss://{bucket}",
                    redacted_location(location)
                ),
            )
        })?;
    Ok((bucket, relative_path))
}

/// Build new opendal operator from give path.
pub(crate) fn oss_config_build(cfg: &OssConfig, path: &str) -> Result<Operator> {
    let url = Url::parse(path)?;
    let bucket = url.host_str().ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid oss url: {}, missing bucket",
                redacted_location(path)
            ),
        )
    })?;

    let builder = cfg.clone().into_builder().bucket(bucket);

    Ok(Operator::new(builder).map_err(from_opendal_error)?.finish())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use iceberg::io::OSS_ENDPOINT;

    use super::oss_config_parse;
    use crate::{OpenDalStorage, OperatorCache};

    #[test]
    fn test_create_operator_bucket_root_resolves_to_empty_key() {
        let props: HashMap<String, String> =
            [(OSS_ENDPOINT, "https://oss-cn-hangzhou.aliyuncs.com")]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
        let storage = OpenDalStorage::Oss {
            config: Arc::new(oss_config_parse(props).expect("offline oss config parses")),
            operator_cache: OperatorCache::default(),
        };
        let (op, rel) = storage
            .create_operator(&"oss://oss-bucket")
            .expect("bare bucket root must resolve");
        assert_eq!(rel, "");
        assert_eq!(op.info().name(), "oss-bucket");
        let (op2, rel2) = storage
            .create_operator(&"oss://oss-bucket/")
            .expect("slash bucket root must resolve");
        assert_eq!(rel2, "");
        assert!(Arc::ptr_eq(op.inner(), op2.inner()));
    }
}
