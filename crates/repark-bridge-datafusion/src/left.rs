use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr, LogicalPlan};

pub(crate) const LEFT: &str = "left after optimize";

#[must_use]
pub(crate) fn left_after_optimize(plan: &LogicalPlan) -> Option<String> {
    let mut found = None;
    let _ = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|value| {
            value.apply(|part| {
                found = found.or_else(|| construct(part));
                Ok(if found.is_some() {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })
        })
    });
    found.map(|construct| format!("{construct} {LEFT}"))
}

fn construct(value: &Expr) -> Option<&'static str> {
    if let Expr::ScalarSubquery(_) = value {
        return Some("ScalarSubquery");
    }
    if let Expr::InSubquery(_) = value {
        return Some("InSubquery");
    }
    if let Expr::Exists(_) = value {
        return Some("Exists");
    }
    if let Expr::OuterReferenceColumn(..) = value {
        return Some("OuterReferenceColumn");
    }
    None
}

#[cfg(test)]
mod tests;
