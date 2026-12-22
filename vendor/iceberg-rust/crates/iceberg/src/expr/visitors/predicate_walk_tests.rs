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

use super::bound_predicate_visitor::{BoundPredicateVisitor, visit, visit as visit_bound};
use super::expression_evaluator::ExpressionEvaluatorVisitor;
use super::predicate_visitor::visit as visit_unbound;
use super::rewrite_not::RewriteNotVisitor;
use crate::expr::predicate::MAX_PREDICATE_DEPTH;
use crate::expr::predicate_fixtures::{
    left_folded_conjunction, nested_logical_predicate, rewrite_corpus, table_schema_simple,
    table_schema_with_containers, with_stack_for_depth,
};
use crate::expr::{Bind, BoundPredicate, BoundReference, Reference};
use crate::spec::{Datum, Literal, Struct};
use crate::{ErrorKind, Result};

/// Regression pin: 512 equality-delete files, each with a 12-level fold, must BIND and VISIT.
/// Java reads this table, so failing it is a parity break. RED below depth 524.
#[test]
fn eq_delete_fold_depth_binds_and_visits() {
    const EQ_DELETE_FILES: usize = 512;
    const PER_FILE_FOLD_LEVELS: usize = 12;
    let depth = EQ_DELETE_FILES + PER_FILE_FOLD_LEVELS;
    assert!(
        depth <= MAX_PREDICATE_DEPTH,
        "the eq-delete fold shape must stay inside the limit"
    );

    let schema = table_schema_simple();
    with_stack_for_depth(depth, move || {
        let predicate = left_folded_conjunction(depth);
        let bound = predicate
            .bind(schema, true)
            .expect("a realistic equality-delete fold must bind");

        let mut evaluator = DepthCountingVisitor { combinators: 0 };
        let leaves = visit_bound(&mut evaluator, &bound)
            .expect("a realistic equality-delete fold must visit");
        assert_eq!(leaves, depth, "every conjunct must reach the visitor");
    });
}

/// The limit is inclusive on both walks, and a rejection is typed. Catches `>` drifting to `>=`.
#[test]
fn bind_and_visit_depth_limit_is_inclusive() {
    let schema = table_schema_simple();
    with_stack_for_depth(MAX_PREDICATE_DEPTH + 2, move || {
        let at_limit = nested_logical_predicate(MAX_PREDICATE_DEPTH);
        let bound = at_limit
            .bind(schema.clone(), true)
            .expect("binding exactly at the nesting limit must succeed");
        let mut evaluator = DepthCountingVisitor { combinators: 0 };
        assert!(visit_bound(&mut evaluator, &bound).is_ok());

        let beyond_limit = nested_logical_predicate(MAX_PREDICATE_DEPTH + 1);
        let error = beyond_limit
            .bind(schema, true)
            .expect_err("binding beyond the logical nesting limit must be rejected");
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(error.to_string().contains("maximum depth"));
    });
}

/// Counts leaves, to prove a deep tree is really walked.
struct DepthCountingVisitor {
    combinators: usize,
}

impl BoundPredicateVisitor for DepthCountingVisitor {
    type T = usize;

    fn always_true(&mut self) -> Result<usize> {
        Ok(0)
    }
    fn always_false(&mut self) -> Result<usize> {
        Ok(0)
    }
    fn and(&mut self, lhs: usize, rhs: usize) -> Result<usize> {
        self.combinators += 1;
        Ok(lhs + rhs)
    }
    fn or(&mut self, lhs: usize, rhs: usize) -> Result<usize> {
        self.combinators += 1;
        Ok(lhs + rhs)
    }
    fn not(&mut self, inner: usize) -> Result<usize> {
        Ok(inner)
    }
    fn is_null(&mut self, _r: &BoundReference, _p: &BoundPredicate) -> Result<usize> {
        Ok(1)
    }
    fn not_null(&mut self, _r: &BoundReference, _p: &BoundPredicate) -> Result<usize> {
        Ok(1)
    }
    fn is_nan(&mut self, _r: &BoundReference, _p: &BoundPredicate) -> Result<usize> {
        Ok(1)
    }
    fn not_nan(&mut self, _r: &BoundReference, _p: &BoundPredicate) -> Result<usize> {
        Ok(1)
    }
    fn less_than(
        &mut self,
        _r: &BoundReference,
        _l: &Datum,
        _p: &BoundPredicate,
    ) -> Result<usize> {
        Ok(1)
    }
    fn less_than_or_eq(
        &mut self,
        _r: &BoundReference,
        _l: &Datum,
        _p: &BoundPredicate,
    ) -> Result<usize> {
        Ok(1)
    }
    fn greater_than(
        &mut self,
        _r: &BoundReference,
        _l: &Datum,
        _p: &BoundPredicate,
    ) -> Result<usize> {
        Ok(1)
    }
    fn greater_than_or_eq(
        &mut self,
        _r: &BoundReference,
        _l: &Datum,
        _p: &BoundPredicate,
    ) -> Result<usize> {
        Ok(1)
    }
    fn eq(&mut self, _r: &BoundReference, _l: &Datum, _p: &BoundPredicate) -> Result<usize> {
        Ok(1)
    }
    fn not_eq(
        &mut self,
        _r: &BoundReference,
        _l: &Datum,
        _p: &BoundPredicate,
    ) -> Result<usize> {
        Ok(1)
    }
    fn starts_with(
        &mut self,
        _r: &BoundReference,
        _l: &Datum,
        _p: &BoundPredicate,
    ) -> Result<usize> {
        Ok(1)
    }
    fn not_starts_with(
        &mut self,
        _r: &BoundReference,
        _l: &Datum,
        _p: &BoundPredicate,
    ) -> Result<usize> {
        Ok(1)
    }
    fn r#in(
        &mut self,
        _r: &BoundReference,
        _l: &FnvHashSet<Datum>,
        _p: &BoundPredicate,
    ) -> Result<usize> {
        Ok(1)
    }
    fn not_in(
        &mut self,
        _r: &BoundReference,
        _l: &FnvHashSet<Datum>,
        _p: &BoundPredicate,
    ) -> Result<usize> {
        Ok(1)
    }
}

/// Differential oracle for `Predicate::rewrite_not`. Catches swapping `and`/`or`, reversing the
/// child order, dropping the `Negate` frame, and splicing a cancelled `NOT` wrongly.
#[test]
fn rewrite_not_matches_the_visitor_oracle() {
    for predicate in rewrite_corpus() {
        let oracle = visit_unbound(&mut RewriteNotVisitor::new(), &predicate)
            .expect("the corpus contains no malformed operators");
        let iterative = predicate.clone().rewrite_not();
        assert_eq!(
            iterative, oracle,
            "iterative rewrite_not diverged from the visitor on {predicate}"
        );
    }
}

/// Differential oracle for the explicit-stack `BoundPredicate::rewrite_not`.
#[test]
fn bound_rewrite_not_matches_the_visitor_oracle() {
    let schema = table_schema_simple();
    for predicate in rewrite_corpus() {
        let bound = predicate
            .bind(schema.clone(), true)
            .expect("the corpus binds against the simple test schema");
        let oracle = visit_bound(&mut RewriteNotVisitor::new(), &bound)
            .expect("the corpus contains no malformed operators");
        let iterative = bound.clone().rewrite_not();
        assert_eq!(
            iterative, oracle,
            "iterative bound rewrite_not diverged from the visitor on {bound}"
        );
    }
}

#[test]
fn test_partition_evaluator_answers_container_null_tests_through_presence() {
    let schema = table_schema_with_containers();
    let is_null = Reference::new("xs")
        .is_null()
        .bind(schema.clone(), true)
        .expect("`xs IS NULL` must bind");
    let is_not_null = Reference::new("xs")
        .is_not_null()
        .bind(schema, true)
        .expect("`xs IS NOT NULL` must bind");

    let present_list = Struct::from_iter([
        Some(Literal::long(1)),
        Some(Literal::List(vec![Some(Literal::int(1))])),
        None,
        None,
    ]);
    let null_list = Struct::from_iter([Some(Literal::long(2)), None, None, None]);

    let mut present_visitor = ExpressionEvaluatorVisitor::new(&present_list);
    assert!(
        !visit(&mut present_visitor, &is_null).expect("a present list must evaluate"),
        "a present list is not null"
    );
    let mut present_visitor = ExpressionEvaluatorVisitor::new(&present_list);
    assert!(
        visit(&mut present_visitor, &is_not_null).expect("a present list must evaluate"),
        "a present list is not-null"
    );
    let mut null_visitor = ExpressionEvaluatorVisitor::new(&null_list);
    assert!(
        visit(&mut null_visitor, &is_null).expect("a null list must evaluate"),
        "a null list is null"
    );
    let mut null_visitor = ExpressionEvaluatorVisitor::new(&null_list);
    assert!(
        !visit(&mut null_visitor, &is_not_null).expect("a null list must evaluate"),
        "a null list is not not-null"
    );
}
