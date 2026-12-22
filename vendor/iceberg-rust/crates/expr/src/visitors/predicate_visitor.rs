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
use repark_iceberg_error::{Error, ErrorKind, Result};
use repark_iceberg_format::expr::{MAX_PREDICATE_DEPTH, Predicate, PredicateOperator, Reference};
use repark_iceberg_format::spec::Datum;

/// A visitor for [`Predicate`]s. Visits in post-order.
pub trait PredicateVisitor {
    /// The return type of this visitor
    type T;

    /// Called after an `AlwaysTrue` predicate is visited
    fn always_true(&mut self) -> Result<Self::T>;

    /// Called after an `AlwaysFalse` predicate is visited
    fn always_false(&mut self) -> Result<Self::T>;

    /// Called after an `And` predicate is visited
    fn and(&mut self, lhs: Self::T, rhs: Self::T) -> Result<Self::T>;

    /// Called after an `Or` predicate is visited
    fn or(&mut self, lhs: Self::T, rhs: Self::T) -> Result<Self::T>;

    /// Called after a `Not` predicate is visited
    fn not(&mut self, inner: Self::T) -> Result<Self::T>;

    /// Called after a predicate with an `IsNull` operator is visited
    fn is_null(&mut self, reference: &Reference, predicate: &Predicate) -> Result<Self::T>;

    /// Called after a predicate with a `NotNull` operator is visited
    fn not_null(&mut self, reference: &Reference, predicate: &Predicate) -> Result<Self::T>;

    /// Called after a predicate with an `IsNan` operator is visited
    fn is_nan(&mut self, reference: &Reference, predicate: &Predicate) -> Result<Self::T>;

    /// Called after a predicate with a `NotNan` operator is visited
    fn not_nan(&mut self, reference: &Reference, predicate: &Predicate) -> Result<Self::T>;

    /// Called after a predicate with a `LessThan` operator is visited
    fn less_than(
        &mut self,
        reference: &Reference,
        literal: &Datum,
        predicate: &Predicate,
    ) -> Result<Self::T>;

    /// Called after a predicate with a `LessThanOrEq` operator is visited
    fn less_than_or_eq(
        &mut self,
        reference: &Reference,
        literal: &Datum,
        predicate: &Predicate,
    ) -> Result<Self::T>;

    /// Called after a predicate with a `GreaterThan` operator is visited
    fn greater_than(
        &mut self,
        reference: &Reference,
        literal: &Datum,
        predicate: &Predicate,
    ) -> Result<Self::T>;

    /// Called after a predicate with a `GreaterThanOrEq` operator is visited
    fn greater_than_or_eq(
        &mut self,
        reference: &Reference,
        literal: &Datum,
        predicate: &Predicate,
    ) -> Result<Self::T>;

    /// Called after a predicate with an `Eq` operator is visited
    fn eq(
        &mut self,
        reference: &Reference,
        literal: &Datum,
        predicate: &Predicate,
    ) -> Result<Self::T>;

    /// Called after a predicate with a `NotEq` operator is visited
    fn not_eq(
        &mut self,
        reference: &Reference,
        literal: &Datum,
        predicate: &Predicate,
    ) -> Result<Self::T>;

    /// Called after a predicate with a `StartsWith` operator is visited
    fn starts_with(
        &mut self,
        reference: &Reference,
        literal: &Datum,
        predicate: &Predicate,
    ) -> Result<Self::T>;

    /// Called after a predicate with a `NotStartsWith` operator is visited
    fn not_starts_with(
        &mut self,
        reference: &Reference,
        literal: &Datum,
        predicate: &Predicate,
    ) -> Result<Self::T>;

    /// Called after a predicate with an `In` operator is visited
    fn r#in(
        &mut self,
        reference: &Reference,
        literals: &FnvHashSet<Datum>,
        predicate: &Predicate,
    ) -> Result<Self::T>;

    /// Called after a predicate with a `NotIn` operator is visited
    fn not_in(
        &mut self,
        reference: &Reference,
        literals: &FnvHashSet<Datum>,
        predicate: &Predicate,
    ) -> Result<Self::T>;
}

/// Visits a [`Predicate`] with the provided visitor,
/// in post-order
pub(crate) fn visit<V: PredicateVisitor>(visitor: &mut V, predicate: &Predicate) -> Result<V::T> {
    visit_at_depth(visitor, predicate, 0)
}

fn visit_at_depth<V: PredicateVisitor>(
    visitor: &mut V,
    predicate: &Predicate,
    depth: usize,
) -> Result<V::T> {
    if depth > MAX_PREDICATE_DEPTH {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!("Predicate nesting exceeds maximum depth {MAX_PREDICATE_DEPTH}"),
        ));
    }

    match predicate {
        Predicate::And(expr) => {
            let [left_pred, right_pred] = expr.inputs();

            let left_result = visit_at_depth(visitor, left_pred, depth + 1)?;
            let right_result = visit_at_depth(visitor, right_pred, depth + 1)?;

            visitor.and(left_result, right_result)
        }
        Predicate::Or(expr) => {
            let [left_pred, right_pred] = expr.inputs();

            let left_result = visit_at_depth(visitor, left_pred, depth + 1)?;
            let right_result = visit_at_depth(visitor, right_pred, depth + 1)?;

            visitor.or(left_result, right_result)
        }
        Predicate::Not(expr) => {
            let [inner_pred] = expr.inputs();

            let inner_result = visit_at_depth(visitor, inner_pred, depth + 1)?;

            visitor.not(inner_result)
        }
        leaf => visit_leaf(visitor, leaf),
    }
}

/// The non-recursive arms of [`visit_at_depth`], deliberately **not inlined**.
///
/// Keeping the leaf dispatch out of the recursive function keeps its stack frame small: an
/// unoptimized build gives every match arm's temporaries their own slot, so folding these
/// arms back in more than doubles the per-level cost of a deep walk (measured; see
/// [`MAX_PREDICATE_DEPTH`]).
#[inline(never)]
fn visit_leaf<V: PredicateVisitor>(visitor: &mut V, predicate: &Predicate) -> Result<V::T> {
    match predicate {
        Predicate::And(_) | Predicate::Or(_) | Predicate::Not(_) => Err(Error::new(
            ErrorKind::Unexpected,
            "visit_leaf reached a logical predicate node",
        )),
        Predicate::AlwaysTrue => visitor.always_true(),
        Predicate::AlwaysFalse => visitor.always_false(),
        Predicate::Unary(expr) => match expr.op() {
            PredicateOperator::IsNull => visitor.is_null(expr.term(), predicate),
            PredicateOperator::NotNull => visitor.not_null(expr.term(), predicate),
            PredicateOperator::IsNan => visitor.is_nan(expr.term(), predicate),
            PredicateOperator::NotNan => visitor.not_nan(expr.term(), predicate),
            op => Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Unexpected op for unary predicate: {op}"),
            )),
        },
        Predicate::Binary(expr) => {
            let reference = expr.term();
            let literal = expr.literal();
            match expr.op() {
                PredicateOperator::LessThan => visitor.less_than(reference, literal, predicate),
                PredicateOperator::LessThanOrEq => {
                    visitor.less_than_or_eq(reference, literal, predicate)
                }
                PredicateOperator::GreaterThan => {
                    visitor.greater_than(reference, literal, predicate)
                }
                PredicateOperator::GreaterThanOrEq => {
                    visitor.greater_than_or_eq(reference, literal, predicate)
                }
                PredicateOperator::Eq => visitor.eq(reference, literal, predicate),
                PredicateOperator::NotEq => visitor.not_eq(reference, literal, predicate),
                PredicateOperator::StartsWith => visitor.starts_with(reference, literal, predicate),
                PredicateOperator::NotStartsWith => {
                    visitor.not_starts_with(reference, literal, predicate)
                }
                op => Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!("Unexpected op for binary predicate: {op}"),
                )),
            }
        }
        Predicate::Set(expr) => {
            let reference = expr.term();
            let literals = expr.literals();
            match expr.op() {
                PredicateOperator::In => visitor.r#in(reference, literals, predicate),
                PredicateOperator::NotIn => visitor.not_in(reference, literals, predicate),
                op => Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!("Unexpected op for set predicate: {op}"),
                )),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Not;

    use fnv::FnvHashSet;
    use repark_iceberg_error::ErrorKind;
    use repark_iceberg_format::expr::{
        BinaryExpression, LogicalExpression, Predicate, PredicateOperator, Reference,
        SetExpression, UnaryExpression,
    };
    use repark_iceberg_format::spec::Datum;

    use crate::visitors::predicate_visitor::{MAX_PREDICATE_DEPTH, PredicateVisitor, visit};

    struct TestEvaluator {}
    impl PredicateVisitor for TestEvaluator {
        type T = bool;

        fn always_true(&mut self) -> repark_iceberg_error::Result<Self::T> {
            Ok(true)
        }

        fn always_false(&mut self) -> repark_iceberg_error::Result<Self::T> {
            Ok(false)
        }

        fn and(&mut self, lhs: Self::T, rhs: Self::T) -> repark_iceberg_error::Result<Self::T> {
            Ok(lhs && rhs)
        }

        fn or(&mut self, lhs: Self::T, rhs: Self::T) -> repark_iceberg_error::Result<Self::T> {
            Ok(lhs || rhs)
        }

        fn not(&mut self, inner: Self::T) -> repark_iceberg_error::Result<Self::T> {
            Ok(!inner)
        }

        fn is_null(
            &mut self,
            _reference: &Reference,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(true)
        }

        fn not_null(
            &mut self,
            _reference: &Reference,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(false)
        }

        fn is_nan(
            &mut self,
            _reference: &Reference,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(true)
        }

        fn not_nan(
            &mut self,
            _reference: &Reference,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(false)
        }

        fn less_than(
            &mut self,
            _reference: &Reference,
            _literal: &Datum,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(true)
        }

        fn less_than_or_eq(
            &mut self,
            _reference: &Reference,
            _literal: &Datum,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(false)
        }

        fn greater_than(
            &mut self,
            _reference: &Reference,
            _literal: &Datum,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(true)
        }

        fn greater_than_or_eq(
            &mut self,
            _reference: &Reference,
            _literal: &Datum,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(false)
        }

        fn eq(
            &mut self,
            _reference: &Reference,
            _literal: &Datum,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(true)
        }

        fn not_eq(
            &mut self,
            _reference: &Reference,
            _literal: &Datum,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(false)
        }

        fn starts_with(
            &mut self,
            _reference: &Reference,
            _literal: &Datum,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(true)
        }

        fn not_starts_with(
            &mut self,
            _reference: &Reference,
            _literal: &Datum,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(false)
        }

        fn r#in(
            &mut self,
            _reference: &Reference,
            _literals: &FnvHashSet<Datum>,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(true)
        }

        fn not_in(
            &mut self,
            _reference: &Reference,
            _literals: &FnvHashSet<Datum>,
            _predicate: &Predicate,
        ) -> repark_iceberg_error::Result<bool> {
            Ok(false)
        }
    }

    fn nested_logical_predicate(depth: usize) -> Predicate {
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

    /// The unbound walk accepts exactly `MAX_PREDICATE_DEPTH` levels and rejects one more with a
    /// typed `DataInvalid`. Catches `depth > MAX` drifting to `depth >= MAX`.
    ///
    /// Sized thread, for the reason given on the bound twin: at the measured 4,245 bytes per
    /// level (unoptimized build) the walk needs ~4.2 MiB.
    #[test]
    fn logical_depth_limit_is_inclusive() {
        const DEV_BYTES_PER_LEVEL: usize = 4_245;

        std::thread::Builder::new()
            .stack_size(3 * DEV_BYTES_PER_LEVEL * (MAX_PREDICATE_DEPTH + 2))
            .spawn(|| {
                let at_limit = nested_logical_predicate(MAX_PREDICATE_DEPTH);
                assert!(visit(&mut TestEvaluator {}, &at_limit).is_ok());

                let beyond_limit = nested_logical_predicate(MAX_PREDICATE_DEPTH + 1);
                let error = visit(&mut TestEvaluator {}, &beyond_limit)
                    .expect_err("a predicate beyond the logical nesting limit must be rejected");
                assert_eq!(error.kind(), ErrorKind::DataInvalid);
                assert!(error.to_string().contains("maximum depth"));
            })
            .expect("spawning the depth-test thread must succeed")
            .join()
            .expect("the unbound depth walk must not overflow its sized stack");
    }

    #[test]
    fn test_always_true() {
        let predicate = Predicate::AlwaysTrue;

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_always_false() {
        let predicate = Predicate::AlwaysFalse;

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());
    }

    #[test]
    fn test_logical_and() {
        let predicate = Predicate::AlwaysTrue.and(Predicate::AlwaysFalse);

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());

        let predicate = Predicate::AlwaysFalse.and(Predicate::AlwaysFalse);

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());

        let predicate = Predicate::AlwaysTrue.and(Predicate::AlwaysTrue);

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_logical_or() {
        let predicate = Predicate::AlwaysTrue.or(Predicate::AlwaysFalse);

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());

        let predicate = Predicate::AlwaysFalse.or(Predicate::AlwaysFalse);

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());

        let predicate = Predicate::AlwaysTrue.or(Predicate::AlwaysTrue);

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_not() {
        let predicate = Predicate::AlwaysFalse.not();

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());

        let predicate = Predicate::AlwaysTrue.not();

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());
    }

    #[test]
    fn test_is_null() {
        let predicate = Predicate::Unary(UnaryExpression::new(
            PredicateOperator::IsNull,
            Reference::new("c"),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_not_null() {
        let predicate = Predicate::Unary(UnaryExpression::new(
            PredicateOperator::NotNull,
            Reference::new("a"),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());
    }

    #[test]
    fn test_is_nan() {
        let predicate = Predicate::Unary(UnaryExpression::new(
            PredicateOperator::IsNan,
            Reference::new("b"),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_not_nan() {
        let predicate = Predicate::Unary(UnaryExpression::new(
            PredicateOperator::NotNan,
            Reference::new("b"),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());
    }

    #[test]
    fn test_less_than() {
        let predicate = Predicate::Binary(BinaryExpression::new(
            PredicateOperator::LessThan,
            Reference::new("a"),
            Datum::int(10),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_less_than_or_eq() {
        let predicate = Predicate::Binary(BinaryExpression::new(
            PredicateOperator::LessThanOrEq,
            Reference::new("a"),
            Datum::int(10),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());
    }

    #[test]
    fn test_greater_than() {
        let predicate = Predicate::Binary(BinaryExpression::new(
            PredicateOperator::GreaterThan,
            Reference::new("a"),
            Datum::int(10),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_greater_than_or_eq() {
        let predicate = Predicate::Binary(BinaryExpression::new(
            PredicateOperator::GreaterThanOrEq,
            Reference::new("a"),
            Datum::int(10),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());
    }

    #[test]
    fn test_eq() {
        let predicate = Predicate::Binary(BinaryExpression::new(
            PredicateOperator::Eq,
            Reference::new("a"),
            Datum::int(10),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_not_eq() {
        let predicate = Predicate::Binary(BinaryExpression::new(
            PredicateOperator::NotEq,
            Reference::new("a"),
            Datum::int(10),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());
    }

    #[test]
    fn test_starts_with() {
        let predicate = Predicate::Binary(BinaryExpression::new(
            PredicateOperator::StartsWith,
            Reference::new("a"),
            Datum::string("test"),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_not_starts_with() {
        let predicate = Predicate::Binary(BinaryExpression::new(
            PredicateOperator::NotStartsWith,
            Reference::new("a"),
            Datum::string("test"),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());
    }

    #[test]
    fn test_in() {
        let predicate = Predicate::Set(SetExpression::new(
            PredicateOperator::In,
            Reference::new("a"),
            FnvHashSet::from_iter(vec![Datum::int(1)]),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(result.unwrap());
    }

    #[test]
    fn test_not_in() {
        let predicate = Predicate::Set(SetExpression::new(
            PredicateOperator::NotIn,
            Reference::new("a"),
            FnvHashSet::from_iter(vec![Datum::int(1)]),
        ));

        let mut test_evaluator = TestEvaluator {};

        let result = visit(&mut test_evaluator, &predicate);

        assert!(!result.unwrap());
    }

    // Audit SAF-004, layer 2 (defense in depth): if a mismatched-arity operator
    // ever reaches the dispatcher in a release build (where the constructor's
    // `debug_assert!` is compiled out), the visit must return a typed
    // `DataInvalid` error, NOT `panic!`. `new_unchecked` builds the otherwise
    // unconstructable invalid value; restoring any `panic!` turns these RED.

    #[test]
    fn visit_unary_with_non_unary_op_errors_not_panics() {
        let predicate = Predicate::Unary(UnaryExpression::new_unchecked(
            PredicateOperator::LessThan,
            Reference::new("a"),
        ));
        let mut test_evaluator = TestEvaluator {};
        let err = visit(&mut test_evaluator, &predicate)
            .expect_err("non-unary op in unary shape must error, not panic");
        assert!(
            err.to_string()
                .contains("Unexpected op for unary predicate"),
            "message: {err}"
        );
    }

    #[test]
    fn visit_binary_with_non_binary_op_errors_not_panics() {
        let predicate = Predicate::Binary(BinaryExpression::new_unchecked(
            PredicateOperator::IsNull,
            Reference::new("a"),
            Datum::int(10),
        ));
        let mut test_evaluator = TestEvaluator {};
        let err = visit(&mut test_evaluator, &predicate)
            .expect_err("non-binary op in binary shape must error, not panic");
        assert!(
            err.to_string()
                .contains("Unexpected op for binary predicate"),
            "message: {err}"
        );
    }

    #[test]
    fn visit_set_with_non_set_op_errors_not_panics() {
        let predicate = Predicate::Set(SetExpression::new_unchecked(
            PredicateOperator::LessThan,
            Reference::new("a"),
            FnvHashSet::from_iter(vec![Datum::int(1)]),
        ));
        let mut test_evaluator = TestEvaluator {};
        let err = visit(&mut test_evaluator, &predicate)
            .expect_err("non-set op in set shape must error, not panic");
        assert!(
            err.to_string().contains("Unexpected op for set predicate"),
            "message: {err}"
        );
    }
}
