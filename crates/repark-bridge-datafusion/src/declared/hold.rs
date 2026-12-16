use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DFSchemaRef, Result};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Expr, LogicalPlan, Operator, ScalarUDF, Union};

use super::Declared;

pub(crate) fn hold(plan: LogicalPlan, held: bool) -> Result<LogicalPlan> {
    let (mut found, mut folds) = (false, false);
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|inner| {
                found |= declares(inner);
                folds |= folding(inner);
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    if !found || (held && !folds) {
        return Ok(plan);
    }
    plan.transform_up_with_subqueries(|node| {
        let node = node
            .map_expressions(|expr| expr.transform_up(|inner| swapped(inner, held)))?
            .data;
        Ok(Transformed::yes(rebuilt(node)?))
    })
    .map(|done| done.data)
}

fn declares(expr: &Expr) -> bool {
    let Expr::ScalarFunction(call) = expr else {
        return false;
    };
    call.func
        .inner()
        .downcast_ref::<Declared>()
        .is_some_and(|declared| declared.nullable.is_some())
}

fn folding(expr: &Expr) -> bool {
    if matches!(
        expr,
        Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_)
            | Expr::Like(_)
            | Expr::SimilarTo(_)
    ) {
        return true;
    }
    let Expr::BinaryExpr(binary) = expr else {
        return false;
    };
    binary.left == binary.right
        || opposite(&binary.left, &binary.right)
        || opposite(&binary.right, &binary.left)
        || matches!(
            binary.op,
            Operator::Multiply
                | Operator::Modulo
                | Operator::BitwiseAnd
                | Operator::BitwiseOr
                | Operator::BitwiseXor
        )
}

fn opposite(one: &Expr, other: &Expr) -> bool {
    matches!(one, Expr::Not(inner) | Expr::Negative(inner) if inner.as_ref() == other)
}

fn swapped(expr: Expr, held: bool) -> Result<Transformed<Expr>> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = expr else {
        return Ok(Transformed::no(expr));
    };
    let Some(declared) = func
        .inner()
        .downcast_ref::<Declared>()
        .filter(|declared| declared.nullable.is_some() && declared.held != held)
    else {
        return Ok(Transformed::no(Expr::ScalarFunction(ScalarFunction {
            func,
            args,
        })));
    };
    let func = Arc::new(ScalarUDF::new_from_impl(declared.holding(held)));
    Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction {
        func,
        args,
    })))
}

fn rebuilt(node: LogicalPlan) -> Result<LogicalPlan> {
    if let LogicalPlan::Union(Union { inputs, schema }) = node {
        let schema = flags(&schema, |at| {
            inputs.iter().any(|input| {
                input
                    .schema()
                    .fields()
                    .get(at)
                    .is_none_or(|field| field.is_nullable())
            })
        })?;
        return Ok(LogicalPlan::Union(Union { inputs, schema }));
    }
    node.recompute_schema()
}

fn flags(schema: &DFSchemaRef, nullable: impl Fn(usize) -> bool) -> Result<DFSchemaRef> {
    let fields = schema
        .iter()
        .enumerate()
        .map(|(at, (qualifier, field))| {
            let field = Arc::new(field.as_ref().clone().with_nullable(nullable(at)));
            (qualifier.cloned(), field)
        })
        .collect();
    let rebuilt = DFSchema::new_with_metadata(fields, schema.metadata().clone())?
        .with_functional_dependencies(schema.functional_dependencies().clone())?;
    Ok(Arc::new(rebuilt))
}
