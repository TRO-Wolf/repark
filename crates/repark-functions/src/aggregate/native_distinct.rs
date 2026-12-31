use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::AnalyzerRule;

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
pub struct NativeDistinctAggregateGuard;

impl AnalyzerRule for NativeDistinctAggregateGuard {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Aggregate(aggregate) = node {
                for expr in &aggregate.aggr_expr {
                    expr.apply(|inner| match inner {
                        Expr::AggregateFunction(function) if function.params.distinct => {
                            let name = function.func.name().to_ascii_lowercase();
                            if IGNORES_DISTINCT.contains(&name.as_str()) {
                                return Err(DataFusionError::NotImplemented(format!(
                                    "{name}(DISTINCT ...) is refused: the aggregate computes it \
                                     over every row of the group and ignores DISTINCT"
                                )));
                            }
                            Ok(TreeNodeRecursion::Continue)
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
        "native_distinct_aggregate_guard"
    }
}
