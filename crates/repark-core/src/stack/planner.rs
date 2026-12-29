use std::borrow::Cow;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use async_trait::async_trait;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::execution::context::{QueryPlanner, SessionState};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};

use super::empty_dml::{plan_empty_dml_as_no_op, plan_unchanged_update};
use super::try_cast_nullable::shield_try_cast_plan;
use super::{UnpivotExec, UnpivotNode};

#[derive(Debug)]
pub struct StackQueryPlanner;

#[async_trait]
impl QueryPlanner for StackQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some(plan) = plan_unchanged_update(logical_plan, session_state).await? {
            return Ok(plan);
        }
        let guarded = plan_empty_dml_as_no_op(logical_plan)?;
        let (fielded, tried) = cast_kinds(guarded.as_ref())?;
        let defaulted = if fielded {
            Cow::Owned(stripped(guarded.as_ref())?)
        } else {
            Cow::Borrowed(guarded.as_ref())
        };
        let shielded = if tried {
            shield_try_cast_plan(defaulted.as_ref())?
        } else {
            Cow::Borrowed(defaulted.as_ref())
        };
        let planner =
            DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(StackExtensionPlanner)]);
        planner
            .create_physical_plan(shielded.as_ref(), session_state)
            .await
    }
}

#[allow(clippy::missing_errors_doc)]
pub fn default_cast_fields(plan: &LogicalPlan) -> Result<Cow<'_, LogicalPlan>> {
    if !plan_has_fielded_cast(plan)? {
        return Ok(Cow::Borrowed(plan));
    }
    stripped(plan).map(Cow::Owned)
}

fn stripped(plan: &LogicalPlan) -> Result<LogicalPlan> {
    plan.clone()
        .transform_up_with_subqueries(|node| {
            node.map_expressions(|expr| expr.transform_up(|expr| Ok(default_cast_field(expr))))
        })
        .data()
}

fn cast_kinds(plan: &LogicalPlan) -> Result<(bool, bool)> {
    let mut fielded = false;
    let mut tried = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|node| {
                match node {
                    Expr::Cast(Cast { field, .. }) => fielded |= !is_default_cast_field(field),
                    Expr::TryCast(TryCast { field, .. }) => {
                        tried = true;
                        fielded |= !is_default_cast_field(field);
                    }
                    _ => {}
                }
                Ok(if fielded && tried {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })
        })
    })?;
    Ok((fielded, tried))
}

#[must_use]
pub fn is_default_cast_field(field: &FieldRef) -> bool {
    field.name().is_empty() && field.is_nullable() && field.metadata().is_empty()
}

fn has_cast_field(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
            if !is_default_cast_field(field)
    )
}

fn plan_has_fielded_cast(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            found = expr.exists(|node| Ok(has_cast_field(node)))?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}

fn default_cast_field(expr: Expr) -> Transformed<Expr> {
    match expr {
        Expr::Cast(cast)
            if !is_default_cast_field(&cast.field)
                && cast.field.data_type() == &DataType::Boolean =>
        {
            Transformed::yes(*cast.expr)
        }
        Expr::Cast(cast) if !is_default_cast_field(&cast.field) => {
            let data_type = cast.field.data_type().clone();
            Transformed::yes(Expr::Cast(Cast::new(cast.expr, data_type)))
        }
        Expr::TryCast(cast) if !is_default_cast_field(&cast.field) => {
            let data_type = cast.field.data_type().clone();
            Transformed::yes(Expr::TryCast(TryCast::new(cast.expr, data_type)))
        }
        other => Transformed::no(other),
    }
}

#[derive(Debug)]
struct StackExtensionPlanner;

#[async_trait]
impl ExtensionPlanner for StackExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(unpivot) = node.as_any().downcast_ref::<UnpivotNode>() else {
            return Ok(None);
        };
        let input = physical_inputs.first().cloned().ok_or_else(|| {
            datafusion::common::DataFusionError::Internal(
                "UnpivotExec requires one physical input".to_string(),
            )
        })?;
        Ok(Some(Arc::new(UnpivotExec::new(input, unpivot))))
    }
}
