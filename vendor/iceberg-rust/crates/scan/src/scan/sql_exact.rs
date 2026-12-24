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

use repark_iceberg_format::expr::{Predicate, PredicateOperator, Reference};
use repark_iceberg_format::spec::{
    Datum, PrimitiveLiteral, PrimitiveType, Schema, TableMetadata, Type,
};

pub fn exact_column(metadata: &TableMetadata, schema: &Schema, name: &str) -> bool {
    let Some(field) = schema.as_struct().field_by_name(name) else {
        return false;
    };
    if field.initial_default.is_some() {
        return false;
    }
    let Type::Primitive(kind) = field.field_type.as_ref() else {
        return false;
    };
    if !matches!(
        kind,
        PrimitiveType::Boolean
            | PrimitiveType::Int
            | PrimitiveType::Long
            | PrimitiveType::Date
            | PrimitiveType::Decimal { .. }
            | PrimitiveType::String
    ) {
        return false;
    }
    metadata.schemas_iter().all(|other| {
        other.field_by_id(field.id).is_none_or(|earlier| {
            earlier.field_type == field.field_type && earlier.initial_default.is_none()
        })
    })
}

pub fn sql_true_predicate(
    predicate: &Predicate,
    metadata: &TableMetadata,
    schema: &Schema,
) -> Option<Predicate> {
    rewrite(predicate, false, metadata, schema)
}

fn rewrite(
    predicate: &Predicate,
    negated: bool,
    metadata: &TableMetadata,
    schema: &Schema,
) -> Option<Predicate> {
    match predicate {
        Predicate::And(expr) => {
            let [left, right] = expr.inputs();
            let left = rewrite(left, negated, metadata, schema)?;
            let right = rewrite(right, negated, metadata, schema)?;
            Some(if negated {
                left.or(right)
            } else {
                left.and(right)
            })
        }
        Predicate::Or(expr) => {
            let [left, right] = expr.inputs();
            let left = rewrite(left, negated, metadata, schema)?;
            let right = rewrite(right, negated, metadata, schema)?;
            Some(if negated {
                left.and(right)
            } else {
                left.or(right)
            })
        }
        Predicate::Not(expr) => rewrite(expr.inputs()[0], !negated, metadata, schema),
        Predicate::Unary(expr) => {
            let op = expr.op();
            if !matches!(op, PredicateOperator::IsNull | PredicateOperator::NotNull)
                || !exact_column(metadata, schema, expr.term().name())
            {
                return None;
            }
            Some(if negated {
                predicate.clone().negate()
            } else {
                predicate.clone()
            })
        }
        Predicate::Binary(expr) => {
            if !exact_column(metadata, schema, expr.term().name())
                || !matches!(
                    expr.op(),
                    PredicateOperator::Eq
                        | PredicateOperator::NotEq
                        | PredicateOperator::LessThan
                        | PredicateOperator::LessThanOrEq
                        | PredicateOperator::GreaterThan
                        | PredicateOperator::GreaterThanOrEq
                        | PredicateOperator::StartsWith
                        | PredicateOperator::NotStartsWith
                )
            {
                return None;
            }
            let outside = outside_the_type(schema, expr.term(), [expr.literal()])?;
            Some(guarded(predicate, negated, expr.op(), expr.term(), outside))
        }
        Predicate::Set(expr) => {
            if !exact_column(metadata, schema, expr.term().name())
                || !matches!(expr.op(), PredicateOperator::In | PredicateOperator::NotIn)
            {
                return None;
            }
            let outside = outside_the_type(schema, expr.term(), expr.literals())?;
            Some(guarded(predicate, negated, expr.op(), expr.term(), outside))
        }
        Predicate::AlwaysTrue | Predicate::AlwaysFalse => None,
    }
}

fn outside_the_type<'a>(
    schema: &Schema,
    term: &Reference,
    literals: impl IntoIterator<Item = &'a Datum>,
) -> Option<bool> {
    let field_type = &schema.as_struct().field_by_name(term.name())?.field_type;
    let mut outside = false;
    for literal in literals {
        let bound = literal.clone().to(field_type).ok()?;
        outside |= matches!(
            bound.literal(),
            PrimitiveLiteral::AboveMax | PrimitiveLiteral::BelowMin
        );
    }
    Some(outside)
}

fn guarded(
    predicate: &Predicate,
    negated: bool,
    op: PredicateOperator,
    term: &Reference,
    outside: bool,
) -> Predicate {
    let (leaf, op) = if negated {
        (predicate.clone().negate(), op.negate())
    } else {
        (predicate.clone(), op)
    };
    if outside
        || matches!(
            op,
            PredicateOperator::NotEq
                | PredicateOperator::LessThan
                | PredicateOperator::LessThanOrEq
                | PredicateOperator::NotStartsWith
                | PredicateOperator::NotIn
        )
    {
        term.clone().is_not_null().and(leaf)
    } else {
        leaf
    }
}

#[cfg(test)]
#[path = "sql_exact_tests.rs"]
mod tests;
