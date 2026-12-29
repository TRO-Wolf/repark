use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::expr::WindowFunction;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::AnalyzerRule;

const MOVING_STATE: &[&str] = &["sum", "min"];

const IGNORES_DISTINCT: &[&str] = &[
    "approx_percentile_cont",
    "corr",
    "covar_pop",
    "covar_samp",
    "nth_value",
    "regr_avgx",
    "regr_avgy",
    "regr_count",
    "regr_intercept",
    "regr_r2",
    "regr_slope",
    "regr_sxx",
    "regr_sxy",
    "regr_syy",
];

#[derive(Debug, Default)]
pub(crate) struct DistinctWindowGuard;

impl AnalyzerRule for DistinctWindowGuard {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DataFusionResult<LogicalPlan> {
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Window(window) = node {
                for expr in &window.window_expr {
                    expr.apply(|inner| match inner {
                        Expr::WindowFunction(function) if function.params.distinct => {
                            refusal(function).map_or(Ok(TreeNodeRecursion::Continue), Err)
                        }
                        _ => Ok(TreeNodeRecursion::Continue),
                    })?;
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(plan)
    }

    fn name(&self) -> &'static str {
        "distinct_window_guard"
    }
}

pub(crate) fn insert_before_sliding_rescan(
    mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
) -> DataFusionResult<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
    let at = rules
        .iter()
        .position(|rule| rule.name() == "sliding_frame_rescan")
        .ok_or_else(|| {
            DataFusionError::Internal(
                "the session's analyzer rules hold no sliding_frame_rescan to seat distinct_window_guard before"
                    .to_string(),
            )
        })?;
    rules.insert(at, Arc::new(DistinctWindowGuard));
    Ok(rules)
}

fn refusal(function: &WindowFunction) -> Option<DataFusionError> {
    let name = function.fun.name().to_ascii_lowercase();
    let params = &function.params;
    let frame = &params.window_frame;
    let whole = frame.start_bound.is_unbounded() && frame.end_bound.is_unbounded();
    let moving_state =
        MOVING_STATE.contains(&name.as_str()) || (name == "count" && params.args.len() > 1);
    let reason = if IGNORES_DISTINCT.contains(&name.as_str()) {
        "the window computes it over every row of the frame and ignores DISTINCT"
    } else if moving_state && !whole {
        "its moving DISTINCT state answers wrong values as rows leave the frame; \
         over the whole partition it answers"
    } else {
        return None;
    };
    Some(DataFusionError::NotImplemented(format!(
        "{name}(DISTINCT ...) OVER (... {frame}) is refused: {reason}"
    )))
}

#[cfg(test)]
mod tests;
