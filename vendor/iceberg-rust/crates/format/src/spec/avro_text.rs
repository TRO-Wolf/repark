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

macro_rules! required {
    ($name:literal, $kind:literal, $id:literal) => {
        concat!(
            r#"{"name":""#,
            $name,
            r#"","type":""#,
            $kind,
            r#"","field-id":"#,
            $id,
            "}"
        )
    };
}

macro_rules! optional {
    ($name:literal, $kind:literal, $id:literal) => {
        concat!(
            r#"{"name":""#,
            $name,
            r#"","type":["null",""#,
            $kind,
            r#""],"default":null,"field-id":"#,
            $id,
            "}"
        )
    };
}

macro_rules! optional_list {
    ($name:literal, $item:expr, $item_id:literal, $id:literal) => {
        concat!(
            r#"{"name":""#,
            $name,
            r#"","type":["null",{"type":"array","items":"#,
            $item,
            r#","element-id":"#,
            $item_id,
            r#"}],"default":null,"field-id":"#,
            $id,
            "}"
        )
    };
}

macro_rules! optional_id_map {
    ($name:literal, $value:literal, $key_id:literal, $value_id:literal, $id:literal) => {
        concat!(
            r#"{"name":""#,
            $name,
            r#"","type":["null",{"type":"array","items":{"type":"record","name":"k"#,
            $key_id,
            "_v",
            $value_id,
            r#"","fields":["#,
            required!("key", "int", $key_id),
            ",",
            required!("value", $value, $value_id),
            r#"]},"logicalType":"map"}],"default":null,"field-id":"#,
            $id,
            "}"
        )
    };
}

pub(crate) use optional;
pub(crate) use optional_id_map;
pub(crate) use optional_list;
pub(crate) use required;
