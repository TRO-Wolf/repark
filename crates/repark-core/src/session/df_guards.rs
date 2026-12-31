//! DataFusion 54.1 guards carried by every core session, including extension-less sessions.

use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion, TreeNodeRewriter};
use datafusion::common::{DataFusionError, Result as DataFusionResult, SchemaError};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{LogicalPlan, WriteOp};
use datafusion::optimizer::{AnalyzerRule, ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule};
use datafusion::prelude::{SessionConfig, SessionContext};

use repark_common::Error;

use crate::dialect::SqlDialect;
use crate::extension::SessionExtension;

mod aggregate_limit;
pub(crate) mod attr_id;
pub(crate) mod attr_lineage;
pub mod case_bind;
mod cast_shield;
mod distinct_window;
pub use cast_shield::cast_shield_udf;
mod constant_keys;
pub(crate) mod duplicate_names;
mod empty_sets;
pub(crate) mod frame_lineage;
pub(crate) mod join_exact;
pub mod join_keys;
pub(super) mod not_in_subquery;
mod predicate_names;
pub mod scalar_nullable;
pub(crate) mod self_join;
mod signed_zero;
pub(crate) mod skipping_limit;
pub(crate) mod sort_names;
mod struct_setop;
pub(crate) use signed_zero::normalize_zero_call;
pub use struct_setop::insert_struct_setop_after_coercion;
pub mod struct_walk;
pub(super) mod subquery;
pub(super) mod ungrouped_subquery;
mod window_rescan;
mod written_names;
mod xor;

/// DataFusion's own name for the pass-2 leaf-projection rule.
const LEAF_PUSHDOWN_RULE_NAME: &str = "push_down_leaf_projections";

const EXTRACTED_ALIAS_PREFIX: &str = "__datafusion_extracted";

pub(super) const DEAD_DATAFUSION_54_1_KEYS: &[&str] = &["datafusion.execution.coalesce_batches"];

pub(super) fn dead_datafusion_54_1_refusal(key: &str, value: &str) -> Error {
    Error::Config(format!(
        "unsupported DataFusion session config '{key}' = '{}': DataFusion 54.1.0 defines \
         the option but no engine path reads it, so the value cannot take effect",
        repark_common::redaction::mask_value_credentials(value)
    ))
}

pub(super) const OPTIMIZER_SEAT_KEYS: &[&str] = &[
    "datafusion.optimizer.max_passes",
    "datafusion.optimizer.skip_failed_rules",
];

const AGGREGATE_DYNAMIC_FILTER_KEY: &str =
    "datafusion.optimizer.enable_aggregate_dynamic_filter_pushdown";

const JOIN_DYNAMIC_FILTER_KEY: &str = "datafusion.optimizer.enable_join_dynamic_filter_pushdown";

const DYNAMIC_FILTER_UMBRELLA_KEY: &str = "datafusion.optimizer.enable_dynamic_filter_pushdown";

fn dynamic_filter_umbrella_refusal(key: &str, value: &str) -> Option<Error> {
    if key != DYNAMIC_FILTER_UMBRELLA_KEY || !value.trim().eq_ignore_ascii_case("true") {
        return None;
    }
    Some(Error::Config(format!(
        "unsupported DataFusion session config '{key}' = '{}': it would also set \
         '{AGGREGATE_DYNAMIC_FILTER_KEY}' and '{JOIN_DYNAMIC_FILTER_KEY}' to true, and RePark \
         keeps those two filters off because DataFusion 54.1's aggregate dynamic filter can \
         prune the rows that hold a column's true min or max, and its join dynamic filter can \
         prune the NULL keys that INTERSECT, EXCEPT and a null-safe join match; set \
         datafusion.optimizer.enable_topk_dynamic_filter_pushdown directly, and set \
         '{AGGREGATE_DYNAMIC_FILTER_KEY}' or '{JOIN_DYNAMIC_FILTER_KEY}' = true only to opt \
         into that filter",
        repark_common::redaction::mask_value_credentials(value)
    )))
}

pub(super) fn optimizer_seat_refusal(key: &str, value: &str) -> Option<Error> {
    let key = key.to_ascii_lowercase();
    if let Some(refusal) = dynamic_filter_umbrella_refusal(&key, value) {
        return Some(refusal);
    }
    if !OPTIMIZER_SEAT_KEYS.contains(&key.as_str()) {
        return None;
    }
    let mut probe = datafusion::common::config::ConfigOptions::default();
    probe.set(&key, value).ok()?;
    let why = if probe.optimizer.max_passes == 0 {
        "a value of 0 skips every optimizer pass"
    } else if probe.optimizer.skip_failed_rules {
        "it lets a failing optimizer rule be skipped silently"
    } else {
        return None;
    };
    Some(Error::Config(format!(
        "unsupported DataFusion session config '{key}' = '{}': {why}, and RePark's float-key \
         normalisation and its other plan guards run as optimizer rules on every pass, so \
         queries would return wrong answers; keep max_passes at 1 or more and \
         skip_failed_rules false",
        repark_common::redaction::mask_value_credentials(value)
    )))
}

#[derive(Debug)]
struct OptimizerSeatConfig;

impl AnalyzerRule for OptimizerSeatConfig {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> DataFusionResult<LogicalPlan> {
        if matches!(
            plan,
            LogicalPlan::Statement(_) | LogicalPlan::EmptyRelation(_) | LogicalPlan::Values(_)
        ) {
            return Ok(plan);
        }
        let refusal = if config.optimizer.max_passes == 0 {
            optimizer_seat_refusal(OPTIMIZER_SEAT_KEYS[0], "0")
        } else if config.optimizer.skip_failed_rules {
            optimizer_seat_refusal(OPTIMIZER_SEAT_KEYS[1], "true")
        } else {
            None
        };
        match refusal {
            Some(Error::Config(message)) => Err(DataFusionError::Configuration(message)),
            Some(other) => Err(DataFusionError::Configuration(other.to_string())),
            None => Ok(plan),
        }
    }

    #[allow(clippy::unnecessary_literal_bound)]
    fn name(&self) -> &str {
        "repark_optimizer_seat_config"
    }
}

pub(super) fn datafusion_config_refusal(key: &str, value: &str) -> Option<Error> {
    if DEAD_DATAFUSION_54_1_KEYS.contains(&key) {
        return Some(dead_datafusion_54_1_refusal(key, value));
    }
    optimizer_seat_refusal(key, value)
}

pub(super) fn invalid_datafusion_config(
    key: &str,
    value: &str,
    error: &datafusion::error::DataFusionError,
) -> Error {
    Error::Config(format!(
        "invalid DataFusion session config '{key}' = '{}': {error}",
        repark_common::redaction::mask_value_credentials(value)
    ))
}

/// DF 54.1 regression guard 1 of 2 — applied as a CORE `SessionConfig` default.
pub(super) fn apply_df_54_1_config_guards(config: &mut SessionConfig) {
    let optimizer = &mut config.options_mut().optimizer;
    optimizer.enable_physical_uncorrelated_scalar_subquery = false;
    optimizer.enable_aggregate_dynamic_filter_pushdown = false;
    optimizer.enable_join_dynamic_filter_pushdown = false;
    optimizer.enable_window_limits = false;
    config.options_mut().execution.max_spill_file_size_bytes = 0;
}

/// The session context, built with DF 54.1 regression guard 2 of 2 installed.
pub(super) fn context_with_df_54_1_rule_guards(
    config: SessionConfig,
    runtime: Arc<RuntimeEnv>,
    extension: &Arc<dyn SessionExtension>,
    dialect: &Arc<dyn SqlDialect>,
) -> DataFusionResult<SessionContext> {
    let config = crate::spark_nullable::with_int96_as_instants(config);
    let analyzer_rules =
        extension.configure_analyzer_rules(analyzer_rules_with_df_54_1_rule_guards()?)?;
    let analyzer_rules = dialect.configure_analyzer_rules(analyzer_rules)?;
    let mut analyzer_rules = scalar_nullable::insert_before_coercion(analyzer_rules)?;
    let mut optimizer_rules = unnest_safe_optimizer_rules(extension.as_ref());
    let seat = config.get_extension::<crate::extension::FrameViewSeat>();
    if let Some(seat) = &seat {
        analyzer_rules.insert(0, seat.rule());
        optimizer_rules.insert(0, seat.parse_rule());
    }
    let mut builder = SessionStateBuilder::new();
    if let Some(type_planner) = extension.type_planner().or_else(|| dialect.type_planner()) {
        builder = builder.with_type_planner(type_planner);
    }
    let state = builder
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features()
        .with_query_planner(Arc::new(crate::stack::StackQueryPlanner))
        .with_optimizer_rules(optimizer_rules)
        .with_analyzer_rules(analyzer_rules)
        .with_physical_optimizer_rules(skipping_limit::skip_safe_physical_optimizer_rules())
        .with_physical_optimizer_rule(Arc::new(crate::nlj_build_reset::NljBuildSideReset))
        .with_physical_optimizer_rule(Arc::new(crate::parallel_window::ParallelWindowRule))
        .with_physical_optimizer_rule(Arc::new(crate::parallel_window::ParallelProjectionRule))
        .with_physical_optimizer_rule(Arc::new(aggregate_limit::KeysAloneKeepTheirLimit))
        .build();
    let context = SessionContext::new_with_state(state);
    if let Some(seat) = &seat {
        seat.bind(&context);
    }
    crate::stack::register_stack(&context);
    crate::update_fields::register_update_fields(&context);
    crate::isnan::register_repark_isnan(&context);
    crate::spark_nullable::register_float_bounds_inexact_parquet(&context)?;
    signed_zero::register_normalize_zero(&context);
    context.register_udf(cast_shield::cast_shield_udf().as_ref().clone());
    context.register_udf(cast_shield::stats_barrier_udf().as_ref().clone());
    context.register_udf(crate::stack::nullable_field_udf().as_ref().clone());
    context.register_udf(scalar_nullable::udf().as_ref().clone());
    subquery::register_single_row_guard(&context);
    Ok(context)
}

pub(super) fn finish_session_build(
    context: &SessionContext,
    dialect: &Arc<dyn SqlDialect>,
    extension: &Arc<dyn SessionExtension>,
) {
    dialect.on_session_built(context);
    context.add_analyzer_rule(Arc::new(
        repark_iceberg::write::conform_stage::FloatDecimalStoreRule,
    ));
    context.add_analyzer_rule(Arc::new(OptimizerSeatConfig));
    context.add_analyzer_rule(Arc::new(xor::PreserveXor));
    signed_zero::install_literal_seat(context, extension.signed_zero_policy());
    context.add_analyzer_rule(Arc::new(cast_shield::CastShieldRule));
    context.add_analyzer_rule(Arc::new(window_rescan::RefillingFrameReScan));
    context.add_analyzer_rule(scalar_nullable::analyzer_rule());
}

pub(super) fn analyzer_rules_with_df_54_1_rule_guards()
-> DataFusionResult<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
    let rules = window_rescan::analyzer_rules_with_sliding_rescan();
    let rules = distinct_window::insert_before_sliding_rescan(rules)?;
    let rules = struct_setop::insert_struct_setop_after_coercion(rules)?;
    crate::pre_execute::insert_multiset_set_operations(rules)
}

/// DataFusion's recommended rule list with `push_down_leaf_projections` wrapped.
fn unnest_safe_optimizer_rules(
    extension: &dyn SessionExtension,
) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let policy = extension.signed_zero_policy();
    let mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> =
        vec![Arc::new(attr_id::StripAttributeIds)];
    for rule in Optimizer::new().rules {
        match rule.name() {
            "scalar_subquery_to_join" => {
                rules.push(Arc::new(subquery::ReparkProjectionExists));
                rules.push(Arc::new(subquery::ReparkScalarSubqueryGuard));
                rules.push(rule);
                rules.push(Arc::new(scalar_nullable::StripScalarNullable));
            }
            "decorrelate_predicate_subquery" => {
                rules.push(Arc::new(not_in_subquery::ReparkNotInSubquery));
                rules.push(Arc::new(
                    ungrouped_subquery::ReparkUngroupedSubqueryPredicate,
                ));
                rules.push(rule);
            }
            "decorrelate_lateral_join" => {
                rules.push(Arc::new(subquery::ReparkLateralProjectionHoist));
                rules.push(rule);
            }
            "simplify_expressions" => {
                rules.push(Arc::new(scalar_nullable::ReparkScalarSubqueryNullability));
                rules.push(Arc::new(cast_shield::CastShieldRule));
                rules.push(signed_zero::literal_optimizer_seat(policy));
                rules.push(rule);
                rules.push(signed_zero::literal_optimizer_seat(policy));
            }
            LEAF_PUSHDOWN_RULE_NAME => {
                rules.push(Arc::new(KeepDmlExpressions {
                    inner: Arc::new(UnnestSafeLeafProjectionPushdown { inner: rule }),
                }));
            }
            "common_sub_expression_eliminate" | "extract_leaf_expressions" => {
                rules.push(Arc::new(KeepDmlExpressions { inner: rule }));
            }
            "eliminate_group_by_constant" => {
                rules.push(Arc::new(constant_keys::KeepConstantKeys { inner: rule }));
                if extension.drops_empty_input_sets() {
                    rules.push(Arc::new(empty_sets::DropEmptyInputSets));
                }
            }
            _ => rules.push(rule),
        }
    }
    rules.push(signed_zero::key_seat(policy));
    rules.push(Arc::new(cast_shield::CastShieldRule));
    rules.push(Arc::new(cast_shield::StatsBarrierRule));
    rules
}

#[derive(Debug)]
struct KeepDmlExpressions {
    inner: Arc<dyn OptimizerRule + Send + Sync>,
}

impl OptimizerRule for KeepDmlExpressions {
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
    ) -> DataFusionResult<Transformed<LogicalPlan>> {
        match &plan {
            LogicalPlan::Dml(dml) if matches!(dml.op, WriteOp::Delete | WriteOp::Update) => {
                Ok(Transformed::no(plan))
            }
            _ => self.inner.rewrite(plan, config),
        }
    }
}

/// `push_down_leaf_projections`, scoped away from the plan shape it cannot rewrite.
#[derive(Debug)]
struct UnnestSafeLeafProjectionPushdown {
    /// DataFusion's own `PushDownLeafProjections`, taken from its recommended rule list.
    inner: Arc<dyn OptimizerRule + Send + Sync>,
}

impl OptimizerRule for UnnestSafeLeafProjectionPushdown {
    /// The wrapped rule's name verbatim so EXPLAIN cannot tell the wrapper apart.
    fn name(&self) -> &str {
        self.inner.name()
    }

    /// `None`: this wrapper owns recursion.
    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DataFusionResult<Transformed<LogicalPlan>> {
        walk_inner_rule(self.inner.as_ref(), plan, config)
    }
}

/// `TopDown` walk of the inner leaf-projection rule (the optimizer no longer recurses for us).
fn walk_inner_rule(
    inner: &dyn OptimizerRule,
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
) -> DataFusionResult<Transformed<LogicalPlan>> {
    let apply_order = inner.apply_order().unwrap_or(ApplyOrder::TopDown);
    plan.rewrite_with_subqueries(&mut InnerRuleWalk {
        inner,
        config,
        apply_order,
        inside_unnest_depth: 0,
    })
}

/// `TreeNodeRewriter` that applies one optimizer rule at `apply_order`, matching DataFusion.
struct InnerRuleWalk<'a> {
    inner: &'a dyn OptimizerRule,
    config: &'a dyn OptimizerConfig,
    apply_order: ApplyOrder,
    /// `Unnest` ancestors of the current node (increment `f_down`, decrement `f_up`).
    inside_unnest_depth: usize,
}

impl TreeNodeRewriter for InnerRuleWalk<'_> {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: LogicalPlan) -> DataFusionResult<Transformed<LogicalPlan>> {
        let is_unnest = matches!(node, LogicalPlan::Unnest(_));
        if is_unnest {
            self.inside_unnest_depth += 1;
        }
        if self.apply_order != ApplyOrder::TopDown {
            return Ok(Transformed::no(node));
        }
        apply_inner_scoped(self.inner, node, self.config, self.inside_unnest_depth > 0)
    }

    fn f_up(&mut self, node: LogicalPlan) -> DataFusionResult<Transformed<LogicalPlan>> {
        if matches!(node, LogicalPlan::Unnest(_)) {
            self.inside_unnest_depth = self.inside_unnest_depth.saturating_sub(1);
        }
        if self.apply_order == ApplyOrder::BottomUp {
            apply_inner_scoped(self.inner, node, self.config, self.inside_unnest_depth > 0)
        } else {
            Ok(Transformed::no(node))
        }
    }
}

/// Swallow inner-rule errors only on the Unnest path; other subtrees stay loud.
fn apply_inner_scoped(
    inner: &dyn OptimizerRule,
    node: LogicalPlan,
    config: &dyn OptimizerConfig,
    inside_unnest: bool,
) -> DataFusionResult<Transformed<LogicalPlan>> {
    if !inside_unnest && !carries_unnest(&node)? {
        if !matches!(node, LogicalPlan::Projection(_)) {
            return inner.rewrite(node, config);
        }
        let declined = node.clone();
        return match inner.rewrite(node, config) {
            Err(error) if extraction_alias_collision(&error) => Ok(Transformed::no(declined)),
            outcome => outcome,
        };
    }
    let declined = node.clone();
    Ok(inner
        .rewrite(node, config)
        .unwrap_or(Transformed::no(declined)))
}

fn extraction_alias_collision(error: &DataFusionError) -> bool {
    matches!(
        error.find_root(),
        DataFusionError::SchemaError(inner, _)
            if matches!(
                inner.as_ref(),
                SchemaError::AmbiguousReference { field }
                    if field.name.starts_with(EXTRACTED_ALIAS_PREFIX)
            )
    )
}

/// Test seam: wrap an arbitrary inner rule with the same Unnest-scoped decline.
#[cfg(test)]
pub(super) fn wrap_leaf_rule_for_test(
    inner: Arc<dyn OptimizerRule + Send + Sync>,
) -> Arc<dyn OptimizerRule + Send + Sync> {
    Arc::new(UnnestSafeLeafProjectionPushdown { inner })
}

/// Detect `Unnest` in this subtree, including expression subqueries.
fn carries_unnest(plan: &LogicalPlan) -> DataFusionResult<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        if matches!(node, LogicalPlan::Unnest(_)) {
            found = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    })?;
    Ok(found)
}
