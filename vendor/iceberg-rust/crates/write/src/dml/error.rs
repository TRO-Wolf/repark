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

use arrow_schema::ArrowError;
use repark_iceberg_error::Error;

#[derive(Debug)]
pub enum DmlError {
    Invariant(String),
    Arrow(ArrowError, Option<String>),
    InvalidProperty(String),
    Unsupported(String),
    Aborted(String),
    Iceberg(Error),
}

impl Display for DmlError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            DmlError::Invariant(message)
            | DmlError::InvalidProperty(message)
            | DmlError::Unsupported(message)
            | DmlError::Aborted(message) => f.write_str(message),
            DmlError::Arrow(error, None) => write!(f, "{error}"),
            DmlError::Arrow(error, Some(context)) => write!(f, "{error}{context}"),
            DmlError::Iceberg(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for DmlError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            DmlError::Arrow(error, _) => Some(error),
            DmlError::Iceberg(error) => Some(error),
            _ => None,
        }
    }
}
