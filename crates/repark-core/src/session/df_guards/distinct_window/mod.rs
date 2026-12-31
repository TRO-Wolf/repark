use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DataFusionError, Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::expr::WindowFunction;
use datafusion::logical_expr::{
    Expr, ExprSchemable, LogicalPlan, WindowFrame, WindowFrameBound, WindowFunctionDefinition,
};
use datafusion::optimizer::AnalyzerRule;

const MOVING_STATE: &[&str] = &["sum", "min", "percentile_cont"];

const NANOS: [(i64, &str); 3] = [
    (3_600_000_000_000, "HOUR"),
    (60_000_000_000, "MINUTE"),
    (1_000_000_000, "SECOND"),
];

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
pub(crate) struct DistinctWindowGuard;

impl AnalyzerRule for DistinctWindowGuard {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DataFusionResult<LogicalPlan> {
        let mut distinct = None;
        plan.apply_with_subqueries(|node| {
            match node {
                LogicalPlan::Aggregate(aggregate) => {
                    for expr in &aggregate.aggr_expr {
                        boolean_filters(expr, aggregate.input.schema())?;
                    }
                }
                LogicalPlan::Window(window) => {
                    let inputs = window.input.schema().fields().len();
                    for (index, expr) in window.window_expr.iter().enumerate() {
                        boolean_filters(expr, window.input.schema())?;
                        if distinct.is_some() {
                            continue;
                        }
                        expr.apply(|inner| match inner {
                            Expr::WindowFunction(function) if function.params.distinct => {
                                match refusal(function) {
                                    Some(reason) => {
                                        let output = window.schema.fields().get(inputs + index);
                                        let name = written_name(
                                            &plan,
                                            output.map(|field| field.name().as_str()),
                                            function,
                                        );
                                        distinct = Some(refused(function, reason, &name));
                                        Ok(TreeNodeRecursion::Stop)
                                    }
                                    None => Ok(TreeNodeRecursion::Continue),
                                }
                            }
                            _ => Ok(TreeNodeRecursion::Continue),
                        })?;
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
        "distinct_window_guard"
    }
}

fn boolean_filters(expr: &Expr, schema: &DFSchema) -> DataFusionResult<()> {
    expr.apply(|inner| {
        let (name, filter) = match inner {
            Expr::AggregateFunction(function) => {
                (function.func.name(), function.params.filter.as_deref())
            }
            Expr::WindowFunction(function) => (function.fun.name(), function.params.filter.as_deref()),
            _ => return Ok(TreeNodeRecursion::Continue),
        };
        match filter {
            Some(filter) => {
                let found = filter.get_type(schema)?;
                if found == DataType::Boolean {
                    Ok(TreeNodeRecursion::Continue)
                } else {
                    Err(DataFusionError::Plan(format!(
                        "{name}(...) FILTER (WHERE {}) is refused: the FILTER predicate is {found}, \
                         and an aggregate FILTER takes a BOOLEAN predicate",
                        filter.schema_name()
                    )))
                }
            }
            None => Ok(TreeNodeRecursion::Continue),
        }
    })
    .map(|_| ())
}

pub(crate) fn insert_before_sliding_rescan(
    mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
) -> DataFusionResult<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
    let at = rules
        .iter()
        .position(|rule| rule.name() == "sliding_frame_rescan")
        .ok_or_else(|| {
            DataFusionError::Internal(
                "the session's analyzer rules hold no sliding_frame_rescan to seat distinct_window_guard before"
                    .to_string(),
            )
        })?;
    rules.insert(at, Arc::new(DistinctWindowGuard));
    Ok(rules)
}

fn refusal(function: &WindowFunction) -> Option<&'static str> {
    let name = function.fun.name().to_ascii_lowercase();
    let params = &function.params;
    let frame = &params.window_frame;
    let whole = frame.start_bound.is_unbounded() && frame.end_bound.is_unbounded();
    let growing = frame.start_bound.is_unbounded() && !whole;
    let moving_state =
        MOVING_STATE.contains(&name.as_str()) || (name == "count" && params.args.len() > 1);
    if IGNORES_DISTINCT.contains(&name.as_str()) {
        Some("the window computes it over every row of the frame and ignores DISTINCT")
    } else if moving_state && growing {
        Some(
            "a growing frame is evaluated in reverse, as a frame that rows leave, when its \
             input arrives in the opposite order, and there its moving DISTINCT state answers \
             wrong values; over the whole partition it answers",
        )
    } else if moving_state && !whole {
        Some(
            "its moving DISTINCT state answers wrong values as rows leave the frame; \
             over the whole partition it answers",
        )
    } else if name == "max" && params.filter.is_some() && growing {
        Some(
            "a growing frame is evaluated in reverse, as a frame that rows leave, when its \
             input arrives in the opposite order, and there its moving state keeps a value that \
             FILTER excludes once no row of the frame passes the filter; over the whole \
             partition it answers",
        )
    } else if name == "max" && params.filter.is_some() && !whole {
        Some(
            "its moving state keeps a value that FILTER excludes once no row of the frame \
             passes the filter; over the whole partition it answers",
        )
    } else {
        None
    }
}

fn refused(function: &WindowFunction, reason: &str, name: &str) -> DataFusionError {
    let frame = frame_text(&function.params.window_frame);
    DataFusionError::NotImplemented(format!(
        "{name}(DISTINCT ...) OVER (... {frame}) is refused: {reason}"
    ))
}

fn written_name(plan: &LogicalPlan, output: Option<&str>, function: &WindowFunction) -> String {
    let canonical = function.fun.name().to_ascii_lowercase();
    let aliases = match &function.fun {
        WindowFunctionDefinition::AggregateUDF(udaf) => udaf.aliases(),
        WindowFunctionDefinition::WindowUDF(udwf) => udwf.aliases(),
    };
    let Some(output) = output.filter(|_| !aliases.is_empty()) else {
        return canonical;
    };
    let mut written = None;
    let walked = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|inner| {
                if let Expr::Alias(alias) = inner
                    && matches!(alias.expr.as_ref(), Expr::Column(column) if column.name == output)
                    && let Some((head, _)) = alias.name.split_once('(')
                    && aliases.iter().any(|known| known.eq_ignore_ascii_case(head))
                {
                    written = Some(head.to_ascii_lowercase());
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    });
    match (walked, written) {
        (Ok(_), Some(name)) => name,
        _ => canonical,
    }
}

fn frame_text(frame: &WindowFrame) -> String {
    format!(
        "{} BETWEEN {} AND {}",
        frame.units,
        bound_text(&frame.start_bound),
        bound_text(&frame.end_bound)
    )
}

fn bound_text(bound: &WindowFrameBound) -> String {
    match bound {
        WindowFrameBound::CurrentRow => "CURRENT ROW".to_string(),
        WindowFrameBound::Preceding(value) if value.is_null() => "UNBOUNDED PRECEDING".to_string(),
        WindowFrameBound::Following(value) if value.is_null() => "UNBOUNDED FOLLOWING".to_string(),
        WindowFrameBound::Preceding(value) => format!("{} PRECEDING", offset_text(value)),
        WindowFrameBound::Following(value) => format!("{} FOLLOWING", offset_text(value)),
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
        other => other.to_string(),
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

#[cfg(test)]
mod tests;
