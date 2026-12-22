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

use std::ops::Not;
use std::sync::Arc;

use crate::expr::{LogicalExpression, Predicate, Reference};
use crate::spec::{
    Datum, ListType, MapType, NestedField, PrimitiveType, Schema, SchemaRef, StructType, Type,
};

pub(crate) fn table_schema_simple() -> SchemaRef {
    Arc::new(
        Schema::builder()
            .with_schema_id(1)
            .with_identifier_field_ids(vec![2])
            .with_fields(vec![
                NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean)).into(),
                NestedField::optional(4, "qux", Type::Primitive(PrimitiveType::Float)).into(),
            ])
            .build()
            .unwrap(),
    )
}

pub(crate) fn nested_logical_predicate(depth: usize) -> Predicate {
    let mut predicate = Predicate::AlwaysTrue;
    for level in 0..depth {
        predicate = match level % 3 {
            0 => Predicate::Not(LogicalExpression::new([Box::new(predicate)])),
            1 => Predicate::And(LogicalExpression::new([
                Box::new(predicate),
                Box::new(Predicate::AlwaysTrue),
            ])),
            _ => Predicate::Or(LogicalExpression::new([
                Box::new(predicate),
                Box::new(Predicate::AlwaysFalse),
            ])),
        };
    }
    predicate
}

/// The measured cost of one `bind` level. A depth test sizes its thread from it, never guesses.
const DEV_BYTES_PER_BIND_LEVEL: usize = 5_504;

/// Runs `body` on a thread sized for `depth` levels, with a 3x margin over the measured cost.
pub(crate) fn with_stack_for_depth<T: Send + 'static>(
    depth: usize,
    body: impl FnOnce() -> T + Send + 'static,
) -> T {
    let stack_size = (3 * DEV_BYTES_PER_BIND_LEVEL * depth).max(2 * 1024 * 1024);
    std::thread::Builder::new()
        .stack_size(stack_size)
        .spawn(body)
        .expect("spawning the depth-test thread must succeed")
        .join()
        .expect("the depth-test thread must not panic or overflow its stack")
}

/// A left-spine `AND` chain: the shape whose depth `MAX_PREDICATE_DEPTH` must clear.
pub(crate) fn left_folded_conjunction(conjuncts: usize) -> Predicate {
    let mut predicate = Predicate::AlwaysTrue;
    for i in 0..conjuncts {
        let value = i32::try_from(i).expect("the test corpus stays inside i32");
        predicate = predicate.and(Reference::new("bar").equal_to(Datum::int(value)));
    }
    predicate
}

/// Every arm the rewrites take, including the constant-folding doors and stacked `NOT`s.
pub(crate) fn rewrite_corpus() -> Vec<Predicate> {
    let lt = || Reference::new("bar").less_than(Datum::int(40));
    let gt = || Reference::new("bar").greater_than(Datum::int(3));
    let null = || Reference::new("foo").is_null();
    let set = || Reference::new("bar").is_in([Datum::int(1), Datum::int(2)]);

    vec![
        Predicate::AlwaysTrue,
        Predicate::AlwaysFalse,
        lt(),
        null(),
        set(),
        lt().not(),
        null().not(),
        set().not(),
        lt().not().not(),
        lt().not().not().not(),
        lt().and(gt()),
        lt().or(gt()),
        lt().and(gt()).not(),
        lt().or(gt()).not(),
        lt().and(gt()).not().not(),
        lt().and(null().or(set())).not(),
        lt().not().and(gt().not()).or(set().not()).not(),
        Predicate::And(LogicalExpression::new([
            Box::new(Predicate::AlwaysTrue),
            Box::new(lt()),
        ])),
        Predicate::Or(LogicalExpression::new([
            Box::new(Predicate::AlwaysFalse),
            Box::new(lt()),
        ])),
        Predicate::Not(LogicalExpression::new([Box::new(Predicate::And(
            LogicalExpression::new([Box::new(Predicate::AlwaysTrue), Box::new(lt())]),
        ))])),
        nested_logical_predicate(9),
        left_folded_conjunction(6),
    ]
}

pub(crate) fn table_schema_with_containers() -> SchemaRef {
    Arc::new(
        Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(
                    2,
                    "xs",
                    Type::List(ListType::new(
                        NestedField::optional(3, "element", Type::Primitive(PrimitiveType::Int))
                            .into(),
                    )),
                )
                .into(),
                NestedField::optional(
                    4,
                    "mp",
                    Type::Map(MapType::new(
                        NestedField::required(5, "key", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::optional(6, "value", Type::Primitive(PrimitiveType::Int))
                            .into(),
                    )),
                )
                .into(),
                NestedField::optional(
                    7,
                    "person",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(8, "name", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::required(9, "age", Type::Primitive(PrimitiveType::Int)).into(),
                    ])),
                )
                .into(),
            ])
            .build()
            .unwrap(),
    )
}
