use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::AnalyzerRule;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;
use datafusion::prelude::SessionContext;

pub fn register_udf_families(ctx: &SessionContext) {
    crate::iceberg_system::register(ctx);
    crate::validate::register(ctx);
    crate::session_names::register(ctx);
    crate::try_invert::register(ctx);
    crate::temporal_ctor::register(ctx);
    crate::higher_order::register(ctx);
    crate::zone_seam::register(ctx);
    for udf in crate::timestamp_cast::unix_floor::functions() {
        ctx.register_udf(udf.as_ref().clone());
    }
    ctx.register_udf(crate::zone_seam::zone_seam_udf(false).as_ref().clone());
    ctx.register_udf(
        crate::timestamp_ns_cast::narrow_timestamp_ns_udf()
            .as_ref()
            .clone(),
    );
    for safe in [false, true] {
        let udf = crate::timestamp_ns_cast::nested_timestamp_ns_cast_udf(safe);
        ctx.register_udf(udf.as_ref().clone());
    }
    crate::timestamp_unit_widen::install_datetime_operands(ctx);
}

#[must_use]
pub fn analyzer_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    let mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> = vec![
        Arc::new(crate::decimal_precision::SparkNegateNullDecimal),
        Arc::new(crate::spark_result_types::SparkIntegerLiteral),
        Arc::new(crate::lambda_rebind::LambdaRebind),
        Arc::new(crate::decimal_precision::SparkDecimalPrecision),
        Arc::new(crate::decimal_spark::SparkDecimalRewrite),
        Arc::new(crate::spark_nullability::SparkNullability),
        Arc::new(crate::integer_spark::SparkIntegerOverflow),
        Arc::new(crate::analyzer::SparkExprSemantics),
        Arc::new(crate::aggregate::SparkAvgAnsiMode),
        Arc::new(crate::int_to_binary::IntToBinaryCast),
        Arc::new(crate::java_double::SparkFloatStringify),
    ];
    rules.extend(crate::cardinality::analyzer_rules());
    rules.push(crate::csv::fold::CsvFold::rule());
    rules.push(crate::time_family::time_cast_guard_rule());
    rules.push(crate::instant_ts::ltz_timestamp_cast_rule());
    rules.push(crate::temporal_ctor::interval_string_cast_rule());
    rules.push(crate::datetime::extract_date_part_rule());
    rules.push(Arc::new(TypeCoercion::new()));
    rules.push(Arc::new(crate::integer_spark::negate::SparkIntegerNegate));
    rules.push(crate::temporal_ctor::zoned_add::zoned_add_rule());
    rules.push(crate::spark_string_timestamp::string_date::string_date_cast_rule());
    rules.push(crate::datetime::ntz_ltz_widen::ntz_ltz_widen_rule());
    rules.push(Arc::new(crate::lambda_rebind::LambdaRebind));
    rules.push(Arc::new(crate::collection::SparkMapRewrite));
    rules.push(Arc::new(crate::collection::SparkMapSubscript));
    rules.push(Arc::new(crate::analyzer::time_window::SparkTimeWindow));
    rules.push(Arc::new(
        crate::analyzer::time_window::SparkWindowTimeGrouping,
    ));
    rules.push(Arc::new(crate::analyzer::time_window::SparkSessionWindow));
    rules.push(Arc::new(crate::generator::GeneratorRewrite));
    rules.push(grouping_rule());
    rules.push(Arc::new(crate::cast_map::SparkCoercionCastMark));
    rules
}

#[must_use]
pub fn grouping_rule() -> Arc<dyn AnalyzerRule + Send + Sync> {
    Arc::new(crate::grouping::ResolveGroupingId)
}

#[allow(clippy::missing_errors_doc)]
pub fn analyze_eagerly(
    state: &SessionState,
    plan: LogicalPlan,
) -> datafusion::error::Result<LogicalPlan> {
    state
        .analyzer()
        .execute_and_check(plan, state.config_options(), |_, _| {})
}
