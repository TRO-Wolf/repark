use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::logical_expr::expr::WindowFunctionDefinition;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::AnalyzerRule;

use super::spark_distinct::engine_kernel;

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

#[derive(Debug, Default)]
pub struct NativeDistinctKernels;

impl AnalyzerRule for NativeDistinctKernels {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|node| {
            let names = NamePreserver::new(&node);
            node.map_expressions(|expr| {
                let saved = names.save(&expr);
                let rewritten = expr.transform_up(|node| Ok(engine_call(node)))?;
                Ok(rewritten.update_data(|expr| saved.restore(expr)))
            })
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "native_distinct_kernels"
    }
}

fn engine_call(expr: Expr) -> Transformed<Expr> {
    match expr {
        Expr::AggregateFunction(mut function) if function.params.distinct => {
            match engine_kernel(&function.func) {
                Some(kernel) => {
                    function.func = kernel;
                    Transformed::yes(Expr::AggregateFunction(function))
                }
                None => Transformed::no(Expr::AggregateFunction(function)),
            }
        }
        Expr::WindowFunction(mut window) if window.params.distinct => {
            let kernel = match &window.fun {
                WindowFunctionDefinition::AggregateUDF(func) => engine_kernel(func),
                WindowFunctionDefinition::WindowUDF(_) => None,
            };
            match kernel {
                Some(kernel) => {
                    window.fun = WindowFunctionDefinition::AggregateUDF(kernel);
                    Transformed::yes(Expr::WindowFunction(window))
                }
                None => Transformed::no(Expr::WindowFunction(window)),
            }
        }
        other => Transformed::no(other),
    }
}

#[allow(clippy::missing_errors_doc)]
pub fn insert_native_distinct_kernels_before_coercion(
    mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
) -> Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
    let Some(position) = rules.iter().position(|rule| rule.name() == "type_coercion") else {
        return plan_err!(
            "the native distinct rule requires the default type_coercion analyzer rule"
        );
    };
    rules.insert(position, Arc::new(NativeDistinctKernels));
    Ok(rules)
}
