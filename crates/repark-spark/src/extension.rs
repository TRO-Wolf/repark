//! `SparkExtension` installs Spark configuration, functions, analyzer rules, and TA window UDFs.

use std::sync::Arc;

use datafusion::config::{ConfigField, ConfigOptions, SqlParserOptions};
use datafusion::execution::SessionState;
use datafusion::logical_expr::planner::TypePlanner;
use datafusion::logical_expr::{LogicalPlan, Statement as PlanStatement};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::planner::NullOrdering;
use repark_core::{SessionBuildConf, SessionExtension};
use repark_ta::TaExtension;

pub(crate) mod decimal_common_type;
pub(crate) mod decimal_float_widen;
mod decimal_operands;
mod decimal_store;
pub mod session_catalog;

pub use crate::normalize::struct_position;

/// The Spark door's session extension: build-time registrations as one unit.
#[derive(Debug, Clone, Copy, Default)]
pub struct SparkExtension;

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SparkDoorSession;

#[must_use]
pub fn is_spark_door_session(config: &SessionConfig) -> bool {
    config.get_extension::<SparkDoorSession>().is_some()
}

/// Spark-door parser default (DEC-1 / U2): floating-point SQL literals parse as DECIMAL.
pub(crate) fn apply_spark_float_as_decimal(mut config: SessionConfig) -> SessionConfig {
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    config
}

/// Spark-door parser dialect (FNP-4): use Databricks parsing for Spark higher-order functions.
pub(crate) fn apply_spark_parser_dialect(mut config: SessionConfig) -> SessionConfig {
    config.options_mut().sql_parser.dialect = datafusion::config::Dialect::Databricks;
    config
}

pub(crate) const SPARK_NULL_ORDERING: &str = "nulls_min";

pub(crate) const NULL_ORDERING_KEY: &str = "datafusion.sql_parser.default_null_ordering";

pub(crate) fn apply_spark_null_ordering(mut config: SessionConfig) -> SessionConfig {
    config.options_mut().sql_parser.default_null_ordering = SPARK_NULL_ORDERING.to_string();
    config
}

pub(crate) fn place_declared_file_order(
    state: &mut SessionState,
    statement: &datafusion::sql::parser::Statement,
) {
    use datafusion::sql::parser::Statement as DfStatement;
    let declared = match statement {
        DfStatement::CreateExternalTable(_) => true,
        DfStatement::Explain(explain) => {
            matches!(
                explain.statement.as_ref(),
                DfStatement::CreateExternalTable(_)
            )
        }
        _ => false,
    };
    if declared {
        state
            .config_mut()
            .options_mut()
            .sql_parser
            .default_null_ordering = SqlParserOptions::default().default_null_ordering;
    }
}

pub(crate) fn refuse_null_ordering_change(
    state: &SessionState,
    plan: &LogicalPlan,
) -> datafusion::error::Result<()> {
    let LogicalPlan::Statement(statement) = plan else {
        return Ok(());
    };
    let mut options = ConfigOptions::clone(state.config().options());
    let (variable, verb, applied) = match statement {
        PlanStatement::SetVariable(set) => {
            (&set.variable, "=", options.set(&set.variable, &set.value))
        }
        PlanStatement::ResetVariable(reset) => {
            (&reset.variable, "reset to", options.reset(&reset.variable))
        }
        _ => return Ok(()),
    };
    let placed = options.sql_parser.default_null_ordering.as_str();
    if applied.is_err() || matches!(NullOrdering::from(placed), NullOrdering::NullsMin) {
        return Ok(());
    }
    let reached = if variable == NULL_ORDERING_KEY {
        String::new()
    } else {
        format!(", which sets \"{NULL_ORDERING_KEY}\"")
    };
    Err(datafusion::error::DataFusionError::NotImplemented(format!(
        "[UNSUPPORTED_FEATURE] The feature is not supported: the configuration \
         \"{variable}\" {verb} '{}' on the Spark door{reached}. The Spark door places NULL as \
         Spark does, first in an ascending sort key and last in a descending one, which is \
         '{SPARK_NULL_ORDERING}'; write NULLS FIRST or NULLS LAST on a sort key to place NULL \
         another way. The session configuration is unchanged. SQLSTATE: 0A000",
        repark_common::redaction::mask_value_credentials(placed)
    )))
}

fn mask_session_conf_configuration(
    error: datafusion::error::DataFusionError,
) -> datafusion::error::DataFusionError {
    match error {
        datafusion::error::DataFusionError::Configuration(message) => {
            datafusion::error::DataFusionError::Configuration(
                repark_common::redaction::mask_value_credentials(&message),
            )
        }
        other => other,
    }
}

fn refuse_double_quoted_identifiers(
    conf: &std::collections::HashMap<String, String>,
) -> datafusion::error::Result<()> {
    let Some(raw) = conf.get(repark_functions::ansi::SPARK_SQL_ANSI_DOUBLE_QUOTED_IDENTIFIERS_KEY)
    else {
        return Ok(());
    };
    match repark_functions::ansi::parse_double_quoted_identifiers(raw) {
        Ok(false) => Ok(()),
        Ok(true) => Err(datafusion::error::DataFusionError::NotImplemented(
            repark_functions::ansi::double_quoted_identifiers_refusal_message(),
        )),
        Err(refusal) => Err(datafusion::error::DataFusionError::Configuration(
            repark_functions::merge_schema::boolean_type_mismatch_message(
                refusal.key,
                &repark_common::redaction::mask_value_credentials(&refusal.raw),
            ),
        )),
    }
}

fn install_spark_session_conf(
    session: SessionBuildConf<'_>,
    mut config: SessionConfig,
) -> datafusion::error::Result<SessionConfig> {
    let settings =
        repark_functions::cardinality::repark_sql_settings_from_config_map(session.conf)?;
    config = repark_functions::cardinality::with_repark_sql_config(config, settings);
    refuse_double_quoted_identifiers(session.conf)?;
    let ansi_enabled = repark_functions::ansi::spark_ansi_from_config_map(session.conf)?;
    config = repark_functions::ansi::with_spark_ansi_config(config, ansi_enabled);
    config = repark_core::spark_nullable::with_partition_pruning_ansi(config, ansi_enabled);
    let case_sensitive =
        repark_functions::case_sensitive::spark_case_sensitive_from_config_map(session.conf)?;
    config =
        repark_functions::case_sensitive::with_spark_case_sensitive_config(config, case_sensitive);
    let merge_schema =
        match repark_functions::merge_schema::merge_schema_from_config_map(session.conf) {
            Ok(enabled) => enabled,
            Err(refusal) => {
                return Err(datafusion::error::DataFusionError::Configuration(
                    repark_functions::merge_schema::boolean_type_mismatch_message(
                        refusal.key,
                        &repark_common::redaction::mask_value_credentials(&refusal.raw),
                    ),
                ));
            }
        };
    config = repark_functions::merge_schema::with_merge_schema_config(config, merge_schema);
    for key in [
        repark_core::PreExecute::GROUP_BY_ORDINAL_KEY,
        repark_core::PreExecute::GROUP_BY_ALIASES_KEY,
    ] {
        let Some(raw) = session.conf.get(key) else {
            continue;
        };
        let enabled = repark_core::PreExecute::parse_group_by_ordinal(raw).ok_or_else(|| {
            datafusion::error::DataFusionError::Configuration(
                repark_functions::merge_schema::boolean_type_mismatch_message(
                    key,
                    &repark_common::redaction::mask_value_credentials(raw),
                ),
            )
        })?;
        if key == repark_core::PreExecute::GROUP_BY_ORDINAL_KEY {
            repark_core::PreExecute::set_group_by_ordinal(config.options_mut(), enabled);
        } else {
            repark_core::PreExecute::set_group_by_aliases(config.options_mut(), enabled);
        }
    }
    let overwrite_mode = repark_core::partition_overwrite_mode_from_config_map(session.conf)?;
    config = repark_core::with_partition_overwrite_mode(config, overwrite_mode);
    let partition_type_inference =
        repark_core::spark_nullable::partition_column_type_inference_from_config_map(session.conf)?;
    config = repark_core::spark_nullable::with_partition_column_type_inference(
        config,
        partition_type_inference,
    );
    let wap = crate::wap::wap_from_config_map(session.conf);
    config = crate::wap::with_wap_session_config(config, wap);
    config = crate::dialect::engine_shadow::install(config, session.conf)?;
    let timestamp_type =
        repark_functions::timestamp_type::spark_timestamp_type_from_config_map(session.conf)?;
    config = repark_functions::timestamp_type::with_spark_timestamp_type(config, timestamp_type);
    config =
        repark_functions::decimal_legacy::install_decimal_truncate_legacy(config, session.conf)?;
    config =
        repark_functions::decimal_precision::install_pick_minimum_precision(config, session.conf)?;
    config = apply_spark_float_as_decimal(config);
    config = apply_spark_parser_dialect(config);
    config = apply_spark_null_ordering(config);
    config = config.with_extension(Arc::new(SparkDoorSession));
    config = crate::router::door_tag::with_write_door_record(config);
    let verbatim = crate::spark_literals::escaped_string_literals_from_config_map(session.conf)?;
    config = crate::spark_literals::with_escaped_string_literals_config(config, verbatim);
    config = session_catalog::with_configured_defaults(config, session.conf);
    let shuffle_partitions =
        repark_iceberg::write::fanout_order::shuffle_partitions_from_config_map(session.conf)?;
    config = repark_iceberg::write::fanout_order::with_spark_fanout_commit_order(
        config,
        shuffle_partitions,
    );
    config = repark_iceberg::write::empty_commit::with_spark_empty_commits(config);
    config = repark_iceberg::write::negated_null_store::with_view_definition_plans(
        config,
        crate::view_ddl::temp_view::definition_plan,
    );
    config = crate::view_ddl::frame_settings::install(config);
    Ok(repark_functions::session_time_zone::with_session_time_zone(
        config,
        session.session_time_zone.id(),
    ))
}

impl SessionExtension for SparkExtension {
    /// Install Spark configuration carriers, including ANSI mode, timestamp type, and session zone.
    /// # Errors
    /// Returns an error when a present `repark.sql.*` or ANSI conf value cannot parse.
    fn configure(
        &self,
        session: SessionBuildConf<'_>,
        config: SessionConfig,
    ) -> datafusion::error::Result<SessionConfig> {
        install_spark_session_conf(session, config).map_err(mask_session_conf_configuration)
    }

    fn type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
        Some(repark_functions::spark_type_planner())
    }

    fn signed_zero_policy(&self) -> repark_core::extension::SignedZeroPolicy {
        repark_core::extension::SignedZeroPolicy {
            literals: true,
            keys: true,
        }
    }

    fn drops_empty_input_sets(&self) -> bool {
        true
    }

    fn configure_analyzer_rules(
        &self,
        rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
    ) -> datafusion::error::Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
        let rules = repark_functions::analyzer_rules_with_higher_order_preparation(rules)?;
        let rules = crate::spark_literal_typing::insert_literal_rule_before_coercion(rules)?;
        let rules = decimal_float_widen::insert_decimal_float_widen_before_coercion(rules)?;
        let rules =
            crate::normalize::join_condition::insert_join_condition_rule_before_coercion(rules)?;
        let rules = repark_functions::collection::insert_map_subscript_before_coercion(rules)?;
        let rules =
            crate::normalize::struct_position::insert_struct_position_rule_before_coercion(rules)?;
        let rules = repark_functions::cast_map::insert_string_integral_before_coercion(rules)?;
        let rules =
            repark_functions::datetime::spark_date_part::insert_extract_date_part_before_coercion(
                rules,
            )?;
        let rules = crate::values_marker::insert_values_typing_first(rules)?;
        let rules = repark_iceberg::write::insert_gate::insert_text_store_before(
            rules,
            "spark_timestamp_unit_widen",
            crate::view_ddl::temp_view::definition_plan,
        )?;
        let rules =
            repark_functions::datetime::ntz_ltz_widen::wall_operands::insert_wall_instant_operands_before_coercion(rules)?;
        Ok(repark_functions::generator::with_alias_mark_first(rules))
    }

    /// Register Spark functions and analyzer rules, then compose the TA window extension.
    /// # Errors
    /// # Errors Whatever the composed [`TaExtension`] returns.
    fn register(&self, ctx: &SessionContext) -> datafusion::error::Result<()> {
        repark_functions::register_all(ctx);
        datafusion::execution::FunctionRegistry::register_expr_planner(
            &mut *ctx.state_ref().write(),
            crate::normalize::struct_position::duplicate_field_operands(),
        )?;
        ctx.register_udf(crate::spark_typed::spark_as_udf().as_ref().clone());
        ctx.register_udf(crate::spark_typed::suffix_literal_udf().as_ref().clone());
        ctx.register_udf(crate::values_marker::values_cell_udf().as_ref().clone());
        ctx.add_optimizer_rule(Arc::new(decimal_float_widen::DecimalInRanges));
        // WI-2: the plain-INSERT ANSI store-assignment gate, BEFORE the Spark expression semantics.
        ctx.add_analyzer_rule(Arc::new(repark_iceberg::InsertStoreAssignment));
        repark_iceberg::write::store_cast::register_store_cast_udfs(ctx);
        for rule in crate::spark_literal_typing::spark_door_post_coercion_rules() {
            ctx.add_analyzer_rule(rule);
        }
        ctx.add_analyzer_rule(Arc::new(crate::spark_typed::FoldSparkNumericCasts));
        ctx.add_analyzer_rule(Arc::new(crate::spark_typed::SparkProjectionDisplay));
        ctx.add_analyzer_rule(Arc::new(repark_core::StackRewrite));
        ctx.add_analyzer_rule(Arc::new(repark_iceberg::StoreOverflowCast));
        TaExtension.register(ctx)
    }
}

#[cfg(test)]
mod sum_window_tests;
#[cfg(test)]
mod tests;
