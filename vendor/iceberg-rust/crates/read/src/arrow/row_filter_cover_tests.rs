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

use std::collections::HashSet;
use std::sync::Arc;

use repark_iceberg_format::metadata_columns::RESERVED_FIELD_ID_POS;
use repark_iceberg_format::spec::{NestedField, PrimitiveType, Schema, StructType, Type};

use super::predicate_covers_projection;

fn schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::optional(
                1,
                "qty",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                2,
                "price",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 15,
                    scale: 2,
                }),
            )),
            Arc::new(NestedField::optional(
                3,
                "ship",
                Type::Primitive(PrimitiveType::Date),
            )),
            Arc::new(NestedField::optional(
                4,
                "comment",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                5,
                "st",
                Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                    6,
                    "a",
                    Type::Primitive(PrimitiveType::Int),
                ))])),
            )),
        ])
        .build()
        .expect("schema")
}

fn ids(values: &[i32]) -> HashSet<i32> {
    values.iter().copied().collect()
}

#[test]
fn a_predicate_over_most_of_the_projection_is_applied_after_decoding() {
    let schema = schema();
    assert!(predicate_covers_projection(
        &schema,
        &[1, 2, 3],
        &ids(&[1, 3])
    ));
    assert!(predicate_covers_projection(&schema, &[1, 2], &ids(&[1])));
    assert!(predicate_covers_projection(&schema, &[1], &ids(&[1])));
    assert!(predicate_covers_projection(&schema, &[5], &ids(&[6])));
    assert!(predicate_covers_projection(
        &schema,
        &[1, 2, RESERVED_FIELD_ID_POS],
        &ids(&[1])
    ));
}

#[test]
fn a_predicate_that_leaves_most_of_the_projection_out_keeps_the_row_filter() {
    let schema = schema();
    assert!(!predicate_covers_projection(
        &schema,
        &[1, 2, 3],
        &ids(&[1])
    ));
    assert!(!predicate_covers_projection(&schema, &[1, 4], &ids(&[1])));
    assert!(!predicate_covers_projection(&schema, &[1, 5], &ids(&[1])));
    assert!(!predicate_covers_projection(&schema, &[2, 3], &ids(&[1])));
    assert!(!predicate_covers_projection(&schema, &[], &ids(&[1])));
}
