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

use std::borrow::Cow;

use apache_avro::Schema as AvroSchema;
#[cfg(test)]
use apache_avro::schema::UnionSchema;
use apache_avro::schema::{Name, RecordField as AvroRecordField};
use apache_avro::types::Value as AvroValue;
#[cfg(test)]
use repark_avro::name::uniquified_avro_names;
use repark_avro::name::{ICEBERG_FIELD_NAME_PROP, java_avro_name};

pub fn sanitize_avro_value_names(mut value: AvroValue) -> AvroValue {
    sanitize_avro_value_names_in_place(&mut value);
    value
}

fn sanitize_avro_value_names_in_place(value: &mut AvroValue) {
    match value {
        AvroValue::Record(fields) => {
            for (name, field) in fields.iter_mut() {
                if let Cow::Owned(renamed) = java_avro_name(name) {
                    *name = renamed;
                }
                sanitize_avro_value_names_in_place(field);
            }
        }
        AvroValue::Array(items) => items
            .iter_mut()
            .for_each(sanitize_avro_value_names_in_place),
        AvroValue::Map(map) => map
            .values_mut()
            .for_each(sanitize_avro_value_names_in_place),
        AvroValue::Union(_, inner) => sanitize_avro_value_names_in_place(inner),
        _ => {}
    }
}

#[cfg(test)]
pub(crate) fn strictify_avro_field_names(schema: &mut AvroSchema) {
    strictify_avro_names(schema);
}

#[cfg(test)]
fn strictify_avro_names(schema: &mut AvroSchema) -> bool {
    match schema {
        AvroSchema::Record(record) => {
            let entries: Vec<(String, String)> = record
                .fields
                .iter()
                .map(|field| (field.name.clone(), iceberg_field_name(field).to_string()))
                .collect();
            let mut changed = false;
            for (field, name) in record
                .fields
                .iter_mut()
                .zip(uniquified_avro_names(&entries))
            {
                if field.name != name {
                    field.name = name;
                    changed = true;
                }
                changed |= strictify_avro_names(&mut field.schema);
            }
            if changed {
                record.lookup = record
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(i, f)| (f.name.clone(), i))
                    .collect();
            }
            changed
        }
        AvroSchema::Union(union) => {
            let mut variants = union.variants().to_vec();
            let mut changed = false;
            for variant in &mut variants {
                changed |= strictify_avro_names(variant);
            }
            if changed && let Ok(union) = UnionSchema::new(variants) {
                *schema = AvroSchema::Union(union);
            }
            changed
        }
        AvroSchema::Array(array) => strictify_avro_names(&mut array.items),
        AvroSchema::Map(map) => strictify_avro_names(&mut map.types),
        _ => false,
    }
}

pub(crate) fn set_record_name(schema: &mut AvroSchema, name: String) {
    if let AvroSchema::Record(record) = schema {
        record.name = Name::from(name.as_str());
    }
}

pub(crate) fn iceberg_field_name(field: &AvroRecordField) -> &str {
    field
        .custom_attributes
        .get(ICEBERG_FIELD_NAME_PROP)
        .and_then(|value| value.as_str())
        .unwrap_or(field.name.as_str())
}
