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

use fnv::FnvHashSet;

use super::AdjustedProjection;
use crate::expr::{BinaryExpression, Predicate, PredicateOperator, Reference, SetExpression};
use crate::spec::{Datum, PrimitiveLiteral, PrimitiveType, Transform};

impl Transform {
    pub(super) fn adjust_time_projection(
        &self,
        op: &PredicateOperator,
        original: &Datum,
        transformed: &Datum,
    ) -> Option<AdjustedProjection> {
        let &PrimitiveLiteral::Int(v) = transformed.literal() else {
            return None;
        };
        if v >= 0 || !self.widens_pre_epoch(original) {
            return None;
        }
        match op {
            PredicateOperator::LessThan
            | PredicateOperator::LessThanOrEq
            | PredicateOperator::In => Some(AdjustedProjection::Single(self.time_value(v + 1))),
            PredicateOperator::NotIn if *self == Transform::Day => {
                Some(AdjustedProjection::Single(self.time_value(v + 1)))
            }
            PredicateOperator::Eq => Some(AdjustedProjection::Set(FnvHashSet::from_iter([
                transformed.to_owned(),
                self.time_value(v + 1),
            ]))),
            _ => None,
        }
    }

    fn widens_pre_epoch(&self, original: &Datum) -> bool {
        match self {
            Transform::Day => original.data_type() != &PrimitiveType::Date,
            Transform::Year | Transform::Month => true,
            _ => false,
        }
    }

    fn time_value(&self, v: i32) -> Datum {
        match self {
            Transform::Day => Datum::date(v),
            _ => Datum::int(v),
        }
    }

    pub(super) fn fix_strict_day_projection(
        &self,
        original: &Datum,
        projected: Option<Predicate>,
    ) -> Option<Predicate> {
        let Some(Predicate::Binary(expr)) = &projected else {
            return projected;
        };
        let &PrimitiveLiteral::Int(v) = expr.literal().literal() else {
            return projected;
        };
        if *self != Transform::Day || !self.widens_pre_epoch(original) {
            return projected;
        }
        let term = Reference::new(expr.term().name());
        let fixed = match expr.op() {
            PredicateOperator::GreaterThan | PredicateOperator::GreaterThanOrEq if v <= 0 => {
                Predicate::Binary(BinaryExpression::new(expr.op(), term, Datum::date(v + 1)))
            }
            PredicateOperator::NotEq if v < 0 => Predicate::Set(SetExpression::new(
                PredicateOperator::NotIn,
                term,
                FnvHashSet::from_iter([Datum::date(v), Datum::date(v + 1)]),
            )),
            _ => return projected,
        };
        Some(fixed)
    }
}
