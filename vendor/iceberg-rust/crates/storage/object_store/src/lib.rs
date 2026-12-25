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

mod client;
mod credentials;
mod failure;
mod location;
mod raw;
mod redact;
mod scheme_factory;
mod storage;
mod writer;

pub use client::{
    AwsCredentialProvider, S3ClientSettings, S3Credentials, S3Encryption, S3Transport,
    build_s3_client,
};
pub use credentials::AwsSdkCredentials;
pub use redact::{redact_url_query_values, redacted_location};
pub use scheme_factory::{
    GLUE_DEFAULT_CONFIGURED_SCHEME, S3TABLES_DEFAULT_CONFIGURED_SCHEME, file_io_for_location,
    glue_default_storage_factory, s3tables_default_storage_factory, storage_factory_for_location,
};
pub use storage::{S3Storage, S3StorageFactory};
