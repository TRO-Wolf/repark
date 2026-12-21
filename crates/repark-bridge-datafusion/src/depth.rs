use repark_plan_logical::{Expr, Plan};

use crate::translate::DEPTH;

enum Held<'a> {
    Plan(&'a Plan),
    Expr(&'a Expr),
}

pub(crate) fn reached(root: &Plan) -> Result<usize, String> {
    let mut pending = vec![(Held::Plan(root), 1usize)];
    let mut deepest = 0;
    while let Some((held, level)) = pending.pop() {
        if level > DEPTH {
            return Err(format!("a plan deeper than {DEPTH}"));
        }
        deepest = deepest.max(level);
        let next = level + 1;
        match held {
            Held::Plan(plan) => {
                pending.extend(
                    plan.inputs()
                        .into_iter()
                        .map(|input| (Held::Plan(input), next)),
                );
                pending.extend(
                    plan.expressions()
                        .into_iter()
                        .map(|value| (Held::Expr(value), next)),
                );
            }
            Held::Expr(value) => {
                pending.extend(value.subquery_plan().map(|plan| (Held::Plan(plan), next)));
                pending.extend(
                    value
                        .children()
                        .into_iter()
                        .map(|child| (Held::Expr(child), next)),
                );
            }
        }
    }
    Ok(deepest)
}

#[cfg(test)]
#[path = "depth_tests.rs"]
mod tests;
