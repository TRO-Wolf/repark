use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{NullTreatment, WindowFunction};
use datafusion::logical_expr::{
    Expr, ExprSchemable, LogicalPlan, WindowFrame, WindowFrameBound, WindowFrameUnits,
};
use datafusion::optimizer::AnalyzerRule;
use repark_analyzer::{BoundText, Edge, FrameUnit, WindowName, WindowRefusal, WindowRules};
use repark_semantics_spark::SPARK_WINDOWS;

const TAKES_IGNORE_NULLS: &[&str] = &["any_value", "first", "first_value", "last", "last_value"];

const SPARK_WINDOW_FUNCTIONS: &[&str] = &[
    "cume_dist",
    "dense_rank",
    "lag",
    "lead",
    "nth_value",
    "ntile",
    "percent_rank",
    "rank",
    "row_number",
];

const NANOS: [(i64, &str); 3] = [
    (3_600_000_000_000, "HOUR"),
    (60_000_000_000, "MINUTE"),
    (1_000_000_000, "SECOND"),
];

const SPARK_OPERATORS: &[(&str, &str)] = &[
    ("__repark_spark_int_add__", "+"),
    ("__repark_spark_int_mul__", "*"),
    ("__repark_spark_int_sub__", "-"),
];

const SPARK_NAMES: &[(&str, &str)] = &[
    ("approx_distinct", "approx_count_distinct"),
    ("array_agg", "collect_list"),
    ("var", "var_samp"),
];

#[derive(Debug, Default)]
pub(crate) struct SparkDistinctWindow;

impl AnalyzerRule for SparkDistinctWindow {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let mut distinct = None;
        plan.apply_with_subqueries(|node| {
            match node {
                LogicalPlan::Aggregate(aggregate) => {
                    for expr in &aggregate.aggr_expr {
                        boolean_filters(expr, aggregate.input.schema())?;
                    }
                }
                LogicalPlan::Window(window) => {
                    for expr in &window.window_expr {
                        boolean_filters(expr, window.input.schema())?;
                        if distinct.is_none() {
                            expr.apply(|inner| match inner {
                                Expr::WindowFunction(function) if function.params.distinct => {
                                    distinct = Some(refusal(function));
                                    Ok(TreeNodeRecursion::Stop)
                                }
                                _ => Ok(TreeNodeRecursion::Continue),
                            })?;
                        }
                    }
                }
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        match distinct {
            Some(error) => Err(error),
            None => Ok(plan),
        }
    }

    fn name(&self) -> &'static str {
        "spark_distinct_window"
    }
}

fn boolean_filters(expr: &Expr, schema: &DFSchema) -> Result<()> {
    expr.apply(|inner| {
        let filter = match inner {
            Expr::AggregateFunction(function) => function.params.filter.as_deref(),
            Expr::WindowFunction(function) => function.params.filter.as_deref(),
            _ => None,
        };
        match filter {
            Some(filter) if filter.get_type(schema)? != DataType::Boolean => {
                Err(DataFusionError::Plan(format!(
                    "[INVALID_AGGREGATE_FILTER.NOT_BOOLEAN] The FILTER expression \"{}\" in an \
                     aggregate function is invalid. Expected a FILTER expression of the BOOLEAN \
                     type. SQLSTATE: 42903",
                    expr_text(filter)
                )))
            }
            _ => Ok(TreeNodeRecursion::Continue),
        }
    })
    .map(|_| ())
}

pub(crate) fn insert_after_coercion(
    mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
) -> Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
    let at = rules
        .iter()
        .position(|rule| rule.name() == "type_coercion")
        .ok_or_else(|| {
            DataFusionError::Internal(
                "the session's analyzer rules hold no type_coercion to seat spark_distinct_window after"
                    .to_string(),
            )
        })?;
    rules.insert(at + 1, Arc::new(SparkDistinctWindow));
    Ok(rules)
}

fn refusal(function: &WindowFunction) -> DataFusionError {
    let name = function.fun.name().to_ascii_lowercase();
    let params = &function.params;
    let refusal = if SPARK_WINDOW_FUNCTIONS.contains(&name.as_str()) {
        WindowRefusal::DistinctClause(name)
    } else if params.null_treatment == Some(NullTreatment::IgnoreNulls)
        && !TAKES_IGNORE_NULLS.contains(&name.as_str())
    {
        WindowRefusal::NullsClause(name)
    } else if params.filter.is_some() {
        WindowRefusal::Filter
    } else {
        WindowRefusal::Distinct(format!("\"{}\"", window_text(&name, function)))
    };
    DataFusionError::Plan(SPARK_WINDOWS.refuse(&refusal).message())
}

fn window_text(name: &str, function: &WindowFunction) -> String {
    let params = &function.params;
    let spark_name = SPARK_NAMES
        .iter()
        .find(|(ours, _)| *ours == name)
        .map_or(name, |(_, spark)| *spark);
    let arguments: Vec<String> = params.args.iter().map(expr_text).collect();
    let partition: Vec<String> = params.partition_by.iter().map(expr_text).collect();
    let order: Vec<(String, bool, bool)> = params
        .order_by
        .iter()
        .map(|sort| (expr_text(&sort.expr), sort.asc, sort.nulls_first))
        .collect();
    let frame = &params.window_frame;
    let ranged = frame.units == WindowFrameUnits::Range;
    let unit = if ranged {
        FrameUnit::Range
    } else {
        FrameUnit::Rows
    };
    let named = SPARK_WINDOWS.name(&WindowName {
        function: format!("{spark_name}(DISTINCT {})", arguments.join(", ")),
        partition: &partition,
        order: &order,
        unit,
        bounds: [bound_text(&frame.start_bound), bound_text(&frame.end_bound)],
    });
    groups_text(named, frame)
}

fn groups_text(named: String, frame: &WindowFrame) -> String {
    if frame.units != WindowFrameUnits::Groups {
        return named;
    }
    match named.rsplit_once(" ROWS BETWEEN ") {
        Some((head, tail)) => format!("{head} GROUPS BETWEEN {tail}"),
        None => named,
    }
}

fn bound_text(bound: &WindowFrameBound) -> BoundText {
    match bound {
        WindowFrameBound::CurrentRow => BoundText::Edge(Edge::CurrentRow),
        WindowFrameBound::Preceding(value) if value.is_null() => {
            BoundText::Edge(Edge::UnboundedPreceding)
        }
        WindowFrameBound::Following(value) if value.is_null() => {
            BoundText::Edge(Edge::UnboundedFollowing)
        }
        WindowFrameBound::Preceding(value) => BoundText::Preceding(offset_text(value)),
        WindowFrameBound::Following(value) => BoundText::Following(offset_text(value)),
    }
}

fn offset_text(value: &ScalarValue) -> String {
    match value {
        ScalarValue::IntervalMonthDayNano(Some(interval)) => interval_text(
            i64::from(interval.months),
            i64::from(interval.days),
            interval.nanoseconds,
        ),
        ScalarValue::IntervalDayTime(Some(interval)) => interval_text(
            0,
            i64::from(interval.days),
            i64::from(interval.milliseconds).saturating_mul(1_000_000),
        ),
        ScalarValue::IntervalYearMonth(Some(months)) => interval_text(i64::from(*months), 0, 0),
        other => literal_text(other),
    }
}

fn interval_text(months: i64, days: i64, nanos: i64) -> String {
    let mut parts = Vec::new();
    if months != 0 && months % 12 == 0 {
        parts.push((months / 12).to_string() + " YEAR");
    } else if months != 0 {
        parts.push(months.to_string() + " MONTH");
    }
    if days != 0 {
        parts.push(days.to_string() + " DAY");
    }
    if nanos != 0 {
        let unit = NANOS
            .iter()
            .find(|(size, _)| nanos % size == 0)
            .map(|(size, unit)| format!("{} {unit}", nanos / size));
        parts.push(unit.unwrap_or_else(|| {
            let fraction = format!("{:09}", (nanos % 1_000_000_000).abs());
            format!(
                "{}.{} SECOND",
                nanos / 1_000_000_000,
                fraction.trim_end_matches('0')
            )
        }));
    }
    match parts.as_slice() {
        [] => "INTERVAL '0' DAY".to_string(),
        [one] => match one.split_once(' ') {
            Some((count, unit)) => format!("INTERVAL '{count}' {unit}"),
            None => format!("INTERVAL '{one}'"),
        },
        many => format!("INTERVAL '{}'", many.join(" ")),
    }
}

fn expr_text(expr: &Expr) -> String {
    match expr {
        Expr::Column(column) => column.name.clone(),
        Expr::Literal(value, _) => literal_text(value),
        Expr::Cast(cast) => expr_text(&cast.expr),
        Expr::TryCast(cast) => expr_text(&cast.expr),
        Expr::Alias(alias) => expr_text(&alias.expr),
        Expr::ScalarFunction(call) => {
            let arguments: Vec<String> = call.args.iter().map(expr_text).collect();
            match (
                SPARK_OPERATORS
                    .iter()
                    .find(|(name, _)| *name == call.name()),
                arguments.as_slice(),
            ) {
                (Some((_, operator)), [left, right]) => format!("({left} {operator} {right})"),
                _ => format!("{}({})", call.name(), arguments.join(", ")),
            }
        }
        Expr::BinaryExpr(binary) => format!(
            "({} {} {})",
            expr_text(&binary.left),
            binary.op,
            expr_text(&binary.right)
        ),
        other => other.schema_name().to_string(),
    }
}

fn literal_text(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Utf8(Some(text))
        | ScalarValue::Utf8View(Some(text))
        | ScalarValue::LargeUtf8(Some(text)) => text.clone(),
        other if other.is_null() => "NULL".to_string(),
        other => other
            .to_array()
            .ok()
            .and_then(|array| array_value_to_string(&array, 0).ok())
            .unwrap_or_else(|| other.to_string()),
    }
}

#[cfg(test)]
mod tests;
