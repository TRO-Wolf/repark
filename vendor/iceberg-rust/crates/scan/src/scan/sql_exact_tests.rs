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

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use repark_iceberg_format::expr::{Bind, Predicate, Reference};
use repark_iceberg_format::spec::{
    Datum, FormatVersion, Literal, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
    TableMetadata, TableMetadataBuilder, Type,
};
use repark_iceberg_read::arrow::record_batch_predicate::evaluate_predicate_to_mask;

use super::{exact_column, sql_true_predicate};

const VALUES: [Option<i64>; 5] = [None, Some(1), Some(5), Some(9), None];
const NAMES: [Option<&str>; 5] = [Some("ab"), None, Some("abc"), Some("b"), Some("a")];

fn schema_with(x: PrimitiveType) -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::optional(1, "x", Type::Primitive(x)).into(),
            NestedField::optional(2, "s", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "f", Type::Primitive(PrimitiveType::Double)).into(),
        ])
        .build()
        .expect("schema")
}

fn metadata_of(schemas: Vec<Schema>) -> TableMetadata {
    let first = schemas[0].clone();
    let spec = PartitionSpec::builder(Arc::new(first.clone()))
        .with_spec_id(0)
        .build()
        .expect("spec");
    let sort_order = SortOrder::builder()
        .build(&Arc::new(first.clone()))
        .expect("sort order");
    let mut builder = TableMetadataBuilder::new(
        first,
        spec,
        sort_order,
        "memory://exact/table".to_string(),
        FormatVersion::V3,
        HashMap::new(),
    )
    .expect("builder");
    for schema in schemas.into_iter().skip(1) {
        builder = builder.add_current_schema(schema).expect("evolve");
    }
    builder.build().expect("metadata").metadata
}

fn batch() -> RecordBatch {
    batch_of(DataType::Int64)
}

fn batch_of(kind: DataType) -> RecordBatch {
    let field = |name: &str, id: i32, kind: DataType| {
        Field::new(name, kind, true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]))
    };
    let schema = Arc::new(ArrowSchema::new(vec![
        field("x", 1, kind.clone()),
        field("s", 2, DataType::Utf8),
    ]));
    let columns: Vec<ArrayRef> = vec![
        if kind == DataType::Int32 {
            Arc::new(Int32Array::from(
                VALUES
                    .iter()
                    .map(|value| value.map(|v| i32::try_from(v).expect("small")))
                    .collect::<Vec<_>>(),
            ))
        } else {
            Arc::new(Int64Array::from(VALUES.to_vec()))
        },
        Arc::new(StringArray::from(NAMES.to_vec())),
    ];
    RecordBatch::try_new(schema, columns).expect("batch")
}

#[derive(Clone)]
enum Sql {
    Cmp(&'static str, i64),
    Prefix(bool, &'static str),
    In(bool, Vec<i64>),
    Null(bool),
    Not(Box<Sql>),
    And(Box<Sql>, Box<Sql>),
    Or(Box<Sql>, Box<Sql>),
}

fn truth(sql: &Sql, row: usize) -> Option<bool> {
    let x = VALUES[row];
    match sql {
        Sql::Cmp(op, value) => x.map(|x| match *op {
            "=" => x == *value,
            "<>" => x != *value,
            "<" => x < *value,
            "<=" => x <= *value,
            ">" => x > *value,
            _ => x >= *value,
        }),
        Sql::Prefix(negated, prefix) => NAMES[row].map(|s| s.starts_with(prefix) != *negated),
        Sql::In(negated, values) => x.map(|x| values.contains(&x) != *negated),
        Sql::Null(negated) => Some(x.is_none() != *negated),
        Sql::Not(inner) => truth(inner, row).map(|value| !value),
        Sql::And(left, right) => match (truth(left, row), truth(right, row)) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        },
        Sql::Or(left, right) => match (truth(left, row), truth(right, row)) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        },
    }
}

fn iceberg(sql: &Sql) -> Predicate {
    let x = Reference::new("x");
    match sql {
        Sql::Cmp(op, value) => {
            let literal = Datum::long(*value);
            match *op {
                "=" => x.equal_to(literal),
                "<>" => x.not_equal_to(literal),
                "<" => x.less_than(literal),
                "<=" => x.less_than_or_equal_to(literal),
                ">" => x.greater_than(literal),
                _ => x.greater_than_or_equal_to(literal),
            }
        }
        Sql::Prefix(false, prefix) => Reference::new("s").starts_with(Datum::string(*prefix)),
        Sql::Prefix(true, prefix) => Reference::new("s").not_starts_with(Datum::string(*prefix)),
        Sql::In(false, values) => x.is_in(values.iter().map(|value| Datum::long(*value))),
        Sql::In(true, values) => x.is_not_in(values.iter().map(|value| Datum::long(*value))),
        Sql::Null(false) => x.is_null(),
        Sql::Null(true) => x.is_not_null(),
        Sql::Not(inner) => !iceberg(inner),
        Sql::And(left, right) => iceberg(left).and(iceberg(right)),
        Sql::Or(left, right) => iceberg(left).or(iceberg(right)),
    }
}

fn leaves() -> Vec<Sql> {
    let mut found = Vec::new();
    for op in ["=", "<>", "<", "<=", ">", ">="] {
        found.push(Sql::Cmp(op, 5));
    }
    found.extend(common_leaves());
    found
}

fn out_of_range_leaves() -> Vec<Sql> {
    let mut found = Vec::new();
    for op in ["=", "<>", "<", "<=", ">", ">="] {
        found.push(Sql::Cmp(op, 3_000_000_000));
        found.push(Sql::Cmp(op, -3_000_000_000));
    }
    found.push(Sql::In(false, vec![1, 3_000_000_000]));
    found.push(Sql::In(true, vec![1, -3_000_000_000]));
    found.push(Sql::In(true, vec![3_000_000_000]));
    found.push(Sql::Cmp("=", 5));
    found.push(Sql::Null(false));
    found
}

fn common_leaves() -> Vec<Sql> {
    vec![
        Sql::Prefix(false, "ab"),
        Sql::Prefix(true, "ab"),
        Sql::In(false, vec![1, 9]),
        Sql::In(true, vec![1, 9]),
        Sql::Null(false),
        Sql::Null(true),
    ]
}

fn cases_of(leaves: &[Sql]) -> Vec<Sql> {
    let mut cases: Vec<Sql> = leaves.to_vec();
    for left in leaves {
        cases.push(Sql::Not(Box::new(left.clone())));
        for right in leaves {
            cases.push(Sql::And(Box::new(left.clone()), Box::new(right.clone())));
            cases.push(Sql::Not(Box::new(Sql::Or(
                Box::new(left.clone()),
                Box::new(Sql::Not(Box::new(right.clone()))),
            ))));
        }
    }
    cases
}

#[test]
fn literals_outside_an_int_column_keep_exactly_the_rows_where_sql_is_true() {
    let schema = Arc::new(schema_with(PrimitiveType::Int));
    let metadata = metadata_of(vec![schema.as_ref().clone()]);
    let batch = batch_of(DataType::Int32);
    let cases = cases_of(&out_of_range_leaves());
    for case in &cases {
        let rewritten = sql_true_predicate(&iceberg(case), &metadata, &schema)
            .expect("every leaf here is on an exact column");
        let bound = rewritten.bind(schema.clone(), true).expect("bind");
        let mask = evaluate_predicate_to_mask(&bound, &batch).expect("evaluate");
        let expected: Vec<bool> = (0..VALUES.len())
            .map(|row| truth(case, row) == Some(true))
            .collect();
        let found: Vec<bool> = (0..VALUES.len()).map(|row| mask.value(row)).collect();
        assert_eq!(found, expected, "rows kept for {}", iceberg(case));
    }
    assert!(cases.len() > 500);
}

#[test]
fn the_rewritten_predicate_keeps_exactly_the_rows_where_sql_is_true() {
    let schema = Arc::new(schema_with(PrimitiveType::Long));
    let metadata = metadata_of(vec![schema.as_ref().clone()]);
    let leaves = leaves();
    let mut cases: Vec<Sql> = leaves.clone();
    for left in &leaves {
        cases.push(Sql::Not(Box::new(left.clone())));
        for right in &leaves {
            cases.push(Sql::And(Box::new(left.clone()), Box::new(right.clone())));
            cases.push(Sql::Not(Box::new(Sql::Or(
                Box::new(left.clone()),
                Box::new(Sql::Not(Box::new(right.clone()))),
            ))));
        }
    }
    let batch = batch();
    for case in &cases {
        let rewritten = sql_true_predicate(&iceberg(case), &metadata, &schema)
            .expect("every leaf here is on an exact column");
        let bound = rewritten.bind(schema.clone(), true).expect("bind");
        let mask = evaluate_predicate_to_mask(&bound, &batch).expect("evaluate");
        let expected: Vec<bool> = (0..VALUES.len())
            .map(|row| truth(case, row) == Some(true))
            .collect();
        let found: Vec<bool> = (0..VALUES.len()).map(|row| mask.value(row)).collect();
        assert_eq!(found, expected, "rows kept for {}", iceberg(case));
    }
    assert!(cases.len() > 250);
}

#[test]
fn only_columns_whose_type_never_changed_are_exact() {
    let long = schema_with(PrimitiveType::Long);
    let metadata = metadata_of(vec![long.clone()]);
    assert!(exact_column(&metadata, &long, "x"));
    assert!(exact_column(&metadata, &long, "s"));
    assert!(!exact_column(&metadata, &long, "f"));
    assert!(!exact_column(&metadata, &long, "missing"));
    let int = schema_with(PrimitiveType::Int);
    let promoted = metadata_of(vec![int, long.clone()]);
    assert!(!exact_column(&promoted, &long, "x"));
    assert!(exact_column(&promoted, &long, "s"));
}

#[test]
fn a_column_with_an_initial_default_is_not_exact() {
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Long))
                .with_initial_default(Literal::long(7))
                .into(),
        ])
        .build()
        .expect("schema");
    let metadata = metadata_of(vec![schema.clone()]);
    assert!(!exact_column(&metadata, &schema, "x"));
    let predicate = Reference::new("x").equal_to(Datum::long(7));
    assert!(sql_true_predicate(&predicate, &metadata, &schema).is_none());
}

#[test]
fn a_float_leaf_anywhere_refuses_the_whole_filter() {
    let schema = schema_with(PrimitiveType::Long);
    let metadata = metadata_of(vec![schema.clone()]);
    let predicate = Reference::new("x")
        .equal_to(Datum::long(1))
        .or(Reference::new("f").less_than(Datum::double(1.0)));
    assert!(sql_true_predicate(&predicate, &metadata, &schema).is_none());
}
