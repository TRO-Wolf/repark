use std::sync::Arc;

use datafusion::logical_expr::{Expr, Operator, binary_expr, lit};
use datafusion::scalar::ScalarValue;
use pyo3::prelude::*;

enum ColumnExpr {
    Ready(Expr),
    Boolean(Arc<(ColumnExpr, Operator, ColumnExpr)>),
}

impl ColumnExpr {
    fn materialize(&self) -> Expr {
        match self {
            Self::Ready(expr) => expr.clone(),
            Self::Boolean(node) => {
                let (left, op, right) = node.as_ref();
                binary_expr(left.materialize(), *op, right.materialize())
            }
        }
    }
}

#[pyclass(name = "PyColumn", module = "repark._native", from_py_object)]
pub struct PyColumn {
    expr: ColumnExpr,
    pub(super) expr_levels: usize,
    pub(super) df_levels: usize,
    pub(super) plan_levels: usize,
}

impl PyColumn {
    pub(crate) fn from_expr(expr: Expr) -> Self {
        let (expression_depth, plan_depth) = crate::deep_stack::survey_expression(&expr);
        Self {
            expr: ColumnExpr::Ready(expr),
            expr_levels: expression_depth,
            df_levels: expression_depth,
            plan_levels: plan_depth,
        }
    }

    pub(crate) fn from_sql_text(expr: Expr) -> Self {
        let (expression_depth, plan_depth) = crate::deep_stack::survey_expression(&expr);
        Self {
            expr: ColumnExpr::Ready(expr),
            expr_levels: expression_depth,
            df_levels: 0,
            plan_levels: plan_depth,
        }
    }

    pub(crate) fn input_levels<'a>(
        inputs: impl IntoIterator<Item = &'a PyColumn>,
    ) -> (usize, usize, usize) {
        let mut levels = (0, 0, 0);
        for input in inputs {
            levels.0 = levels.0.max(input.expr_levels);
            levels.1 = levels.1.max(input.df_levels);
            levels.2 = levels.2.max(input.plan_levels);
        }
        levels
    }

    pub(crate) fn combine<'a>(
        expr: Expr,
        inputs: impl IntoIterator<Item = &'a PyColumn>,
        added: usize,
    ) -> Self {
        Self::combine_levels(expr, Self::input_levels(inputs), added)
    }

    pub(crate) fn combine_levels(expr: Expr, levels: (usize, usize, usize), added: usize) -> Self {
        Self::with_levels(ColumnExpr::Ready(expr), levels, added)
    }

    fn with_levels(expr: ColumnExpr, levels: (usize, usize, usize), added: usize) -> Self {
        Self {
            expr,
            expr_levels: levels.0.saturating_add(added),
            df_levels: levels.1.saturating_add(added),
            plan_levels: levels.2,
        }
    }

    pub(crate) fn combine_surveyed<'a>(
        expr: Expr,
        inputs: impl IntoIterator<Item = &'a PyColumn>,
    ) -> Self {
        Self::surveyed_levels(expr, Self::input_levels(inputs))
    }

    pub(crate) fn surveyed_levels(expr: Expr, levels: (usize, usize, usize)) -> Self {
        let (expression_depth, surveyed_plan) = crate::deep_stack::survey_expression(&expr);
        let grown = expression_depth.saturating_sub(levels.0);
        let shrunk = levels.0.saturating_sub(expression_depth);
        Self {
            expr: ColumnExpr::Ready(expr),
            expr_levels: expression_depth,
            df_levels: levels.1.saturating_add(grown).saturating_sub(shrunk),
            plan_levels: levels.2.max(surveyed_plan),
        }
    }

    fn shared_expr(&self) -> ColumnExpr {
        match &self.expr {
            ColumnExpr::Ready(_) => ColumnExpr::Ready(self.expr()),
            ColumnExpr::Boolean(node) => ColumnExpr::Boolean(Arc::clone(node)),
        }
    }

    pub(super) fn boolean(&self, op: Operator, other: &Self) -> Self {
        let node = (self.shared_expr(), op, other.shared_expr());
        Self::with_levels(
            ColumnExpr::Boolean(Arc::new(node)),
            Self::input_levels([self, other]),
            1,
        )
    }

    /// The held expression, cloned for handoff to a [`crate::dataframe::PyDataFrame`] method.
    pub(crate) fn expr(&self) -> Expr {
        let need = crate::deep_stack::clone_need_bytes(self.plan_levels, self.expr_levels);
        crate::deep_stack::grown_sync(need, || self.expr.materialize())
    }

    pub(crate) fn grown_read<T>(&self, read: impl FnOnce(&Expr) -> T) -> T {
        let need = crate::deep_stack::clone_need_bytes(self.plan_levels, self.expr_levels);
        crate::deep_stack::grown_sync(need, || match &self.expr {
            ColumnExpr::Ready(expr) => read(expr),
            ColumnExpr::Boolean(_) => read(&self.expr.materialize()),
        })
    }
}

impl Drop for PyColumn {
    fn drop(&mut self) {
        let need = crate::deep_stack::clone_need_bytes(self.plan_levels, self.expr_levels);
        crate::deep_stack::grown_sync(need, || {
            let _ = std::mem::replace(&mut self.expr, ColumnExpr::Ready(lit(ScalarValue::Null)));
        });
    }
}

impl Clone for PyColumn {
    fn clone(&self) -> Self {
        Self {
            expr: self.shared_expr(),
            expr_levels: self.expr_levels,
            df_levels: self.df_levels,
            plan_levels: self.plan_levels,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn branching_keeps_one_shared_boolean_tree_until_handoff() {
        let a = PyColumn::from_expr(lit(true));
        let b = PyColumn::from_sql_text(lit(false));
        let prefix = a.or_(&b).unwrap();
        let left = prefix.and_(&a).unwrap();
        let right = b.or_(&prefix).unwrap();
        let ColumnExpr::Boolean(node) = &prefix.expr else {
            panic!("a boolean prefix should remain shared");
        };
        assert_eq!(Arc::strong_count(node), 3);
        let original = lit(true).or(lit(false));
        assert_eq!(left.expr(), original.clone().and(lit(true)));
        assert_eq!(right.expr(), lit(false).or(original.clone()));
        assert_eq!(prefix.expr(), original);
        assert_eq!(left.df_depth(), 3);
        assert_eq!(right.expression_depth(), 3);
        assert_eq!(right.plan_depth(), 0);
    }

    #[test]
    fn a_long_boolean_chain_can_be_read_and_dropped_on_a_small_stack() {
        std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let term = PyColumn::from_expr(lit(true));
                let mut chain = term.clone();
                for _ in 0..20_000 {
                    chain = term.or_(&chain).unwrap();
                }
                let copy = chain.clone();
                drop(chain);
                assert_eq!(
                    copy.grown_read(crate::deep_stack::survey_expression),
                    (20_001, 0)
                );
            })
            .unwrap()
            .join()
            .unwrap();
    }
}
