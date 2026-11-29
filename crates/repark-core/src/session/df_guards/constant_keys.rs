use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::Transformed;
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

#[derive(Debug)]
pub(super) struct KeepConstantKeys {
    pub(super) inner: Arc<dyn OptimizerRule + Send + Sync>,
}

impl OptimizerRule for KeepConstantKeys {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.inner.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let keyed = matches!(&plan, LogicalPlan::Aggregate(a) if !a.group_expr.is_empty());
        let original = keyed.then(|| plan.clone());
        let rewritten = self.inner.rewrite(plan, config)?;
        match original {
            Some(original) if keys_dropped(&rewritten.data) => Ok(Transformed::no(original)),
            _ => Ok(rewritten),
        }
    }
}

fn keys_dropped(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Projection(projection)
        if matches!(projection.input.as_ref(), LogicalPlan::Aggregate(a) if a.group_expr.is_empty()))
}
