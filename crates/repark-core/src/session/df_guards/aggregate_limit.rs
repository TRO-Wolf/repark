use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::error::Result as DataFusionResult;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;

#[derive(Debug, Default)]
pub(crate) struct KeysAloneKeepTheirLimit;

impl PhysicalOptimizerRule for KeysAloneKeepTheirLimit {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(aggregate) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            if aggregate.aggr_expr().is_empty()
                || aggregate.limit_options().is_none()
                || no_group_holds_a_null(aggregate)
            {
                return Ok(Transformed::no(node));
            }
            let cleared: Arc<dyn ExecutionPlan> = Arc::new(aggregate.with_new_limit_options(None));
            Ok(Transformed::yes(cleared))
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "keys_alone_keep_their_limit"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn no_group_holds_a_null(aggregate: &AggregateExec) -> bool {
    let schema = aggregate.input_schema();
    aggregate.filter_expr().iter().all(Option::is_none)
        && aggregate.aggr_expr().iter().all(|function| {
            function
                .expressions()
                .iter()
                .all(|argument| matches!(argument.nullable(&schema), Ok(false)))
        })
}
