use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Result, plan_err};
use datafusion::functions_aggregate::array_agg::array_agg_udaf;
use datafusion::logical_expr::expr::WindowFunctionDefinition;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{AggregateUDF, Expr, LogicalPlan};
use datafusion::optimizer::AnalyzerRule;

use super::spark_collect::SparkCollectList;

#[derive(Debug, Default)]
pub struct NativeCollectList;

impl AnalyzerRule for NativeCollectList {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|node| {
            let names = NamePreserver::new(&node);
            node.map_expressions(|expr| {
                let saved = names.save(&expr);
                let rewritten = expr.transform_up(|node| Ok(native_call(node)))?;
                Ok(rewritten.update_data(|expr| saved.restore(expr)))
            })
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "native_collect_list"
    }
}

fn is_spark_array_agg(func: &AggregateUDF) -> bool {
    func.name() == "array_agg" && func.inner().downcast_ref::<SparkCollectList>().is_some()
}

fn native_call(expr: Expr) -> Transformed<Expr> {
    match expr {
        Expr::AggregateFunction(mut function) if is_spark_array_agg(&function.func) => {
            function.func = array_agg_udaf();
            Transformed::yes(Expr::AggregateFunction(function))
        }
        Expr::WindowFunction(mut window)
            if matches!(
                &window.fun,
                WindowFunctionDefinition::AggregateUDF(func) if is_spark_array_agg(func)
            ) =>
        {
            window.fun = WindowFunctionDefinition::AggregateUDF(array_agg_udaf());
            Transformed::yes(Expr::WindowFunction(window))
        }
        other => Transformed::no(other),
    }
}

#[allow(clippy::missing_errors_doc)]
pub fn insert_native_collect_list_before_coercion(
    mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
) -> Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
    let Some(position) = rules.iter().position(|rule| rule.name() == "type_coercion") else {
        return plan_err!(
            "the native collect rule requires the default type_coercion analyzer rule"
        );
    };
    rules.insert(position, Arc::new(NativeCollectList));
    Ok(rules)
}
