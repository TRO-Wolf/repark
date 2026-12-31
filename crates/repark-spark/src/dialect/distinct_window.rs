use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{Case, NullTreatment, ScalarFunction, WindowFunction};
use datafusion::logical_expr::{
    Expr, ExprSchemable, LogicalPlan, WindowFrame, WindowFrameBound, WindowFrameUnits,
};
use datafusion::optimizer::AnalyzerRule;
use repark_analyzer::{BoundText, Edge, FrameUnit, WindowName, WindowRefusal, WindowRules};
use repark_semantics_spark::SPARK_WINDOWS;

const TAKES_IGNORE_NULLS: &[&str] = &["any_value", "first", "first_value", "last", "last_value"];

const NON_DETERMINISTIC: &[&str] = &["rand", "randn", "randstr", "shuffle", "uniform", "uuid"];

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
    ("__repark_spark_decimal_add__", "+"),
    ("__repark_spark_decimal_div__", "/"),
    ("__repark_spark_decimal_mul__", "*"),
    ("__repark_spark_decimal_sub__", "-"),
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
        refuse_filters(&plan)?;
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Window(window) = node {
                for expr in &window.window_expr {
                    expr.apply(|inner| match inner {
                        Expr::WindowFunction(function) if function.params.distinct => {
                            Err(refusal(function))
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
        "spark_distinct_window"
    }
}

fn refuse_filters(plan: &LogicalPlan) -> Result<()> {
    for input in plan.inputs() {
        refuse_filters(input)?;
    }
    match plan {
        LogicalPlan::Aggregate(aggregate) => {
            for expr in &aggregate.aggr_expr {
                filters(expr, aggregate.input.schema())?;
            }
        }
        LogicalPlan::Window(window) => {
            for expr in &window.window_expr {
                filters(expr, window.input.schema())?;
            }
        }
        _ => {}
    }
    plan.apply_subqueries(|subquery| refuse_filters(subquery).map(|()| TreeNodeRecursion::Continue))
        .map(|_| ())
}

fn filters(expr: &Expr, schema: &DFSchema) -> Result<()> {
    expr.apply(|inner| {
        let filter = match inner {
            Expr::AggregateFunction(function) => function.params.filter.as_deref(),
            Expr::WindowFunction(function) => function.params.filter.as_deref(),
            _ => None,
        };
        let Some(filter) = filter else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let refused = if filter.exists(|part| {
            Ok(matches!(part, Expr::ScalarFunction(call) if NON_DETERMINISTIC.contains(&call.name())))
        })? {
            ("NON_DETERMINISTIC", "a deterministic FILTER expression")
        } else if filter.get_type(schema)? != DataType::Boolean {
            ("NOT_BOOLEAN", "a FILTER expression of the BOOLEAN type")
        } else {
            return Ok(TreeNodeRecursion::Continue);
        };
        Err(DataFusionError::Plan(format!(
            "[INVALID_AGGREGATE_FILTER.{}] The FILTER expression \"{}\" in an aggregate \
             function is invalid. Expected {}. SQLSTATE: 42903",
            refused.0,
            filter_text(filter),
            refused.1
        )))
    })
    .map(|_| ())
}

fn filter_text(expr: &Expr) -> String {
    let (inner, field) = match expr {
        Expr::Cast(cast) => (cast.expr.as_ref(), &cast.field),
        Expr::TryCast(cast) => (cast.expr.as_ref(), &cast.field),
        other => return expr_text(other),
    };
    let written = match inner {
        Expr::Literal(
            ScalarValue::Utf8(Some(text))
            | ScalarValue::Utf8View(Some(text))
            | ScalarValue::LargeUtf8(Some(text)),
            _,
        ) => Some(text),
        _ => None,
    };
    match (field.data_type(), written) {
        (DataType::Date32, Some(text)) => format!("DATE '{text}'"),
        (DataType::Timestamp(_, Some(_)), Some(text)) => format!("TIMESTAMP '{text}'"),
        (DataType::Timestamp(_, None), Some(text)) => format!("TIMESTAMP_NTZ '{text}'"),
        (data_type, _) => match spark_type(data_type) {
            Some(name) => format!("CAST({} AS {name})", expr_text(inner)),
            None => expr_text(inner),
        },
    }
}

fn spark_type(data_type: &DataType) -> Option<String> {
    let name = match data_type {
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 => "TINYINT",
        DataType::Int16 => "SMALLINT",
        DataType::Int32 => "INT",
        DataType::Int64 => "BIGINT",
        DataType::Float32 => "FLOAT",
        DataType::Float64 => "DOUBLE",
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => "STRING",
        DataType::Binary | DataType::BinaryView | DataType::LargeBinary => "BINARY",
        DataType::Date32 => "DATE",
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP",
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ",
        DataType::Decimal128(precision, scale) => {
            return Some(format!("DECIMAL({precision},{scale})"));
        }
        _ => return None,
    };
    Some(name.to_string())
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
        Expr::OuterReferenceColumn(_, column) => column.name.clone(),
        Expr::ScalarFunction(call) => call_text(call),
        Expr::AggregateFunction(function) => {
            let name = function.func.name().to_ascii_lowercase();
            let spark_name = SPARK_NAMES
                .iter()
                .find(|(ours, _)| *ours == name)
                .map_or(name.as_str(), |(_, spark)| *spark);
            let arguments: Vec<String> = function.params.args.iter().map(expr_text).collect();
            let distinct = if function.params.distinct {
                "DISTINCT "
            } else {
                ""
            };
            format!("{spark_name}({distinct}{})", arguments.join(", "))
        }
        Expr::Case(case) => case_text(case),
        Expr::IsNull(inner) => format!("({} IS NULL)", expr_text(inner)),
        Expr::IsNotNull(inner) => format!("({} IS NOT NULL)", expr_text(inner)),
        Expr::Negative(inner) => format!("(- {})", expr_text(inner)),
        Expr::Not(inner) => format!("(NOT {})", expr_text(inner)),
        Expr::ScalarSubquery(subquery) if subquery.outer_ref_columns.is_empty() => {
            "scalarsubquery()".to_string()
        }
        Expr::BinaryExpr(binary) => format!(
            "({} {} {})",
            expr_text(&binary.left),
            binary.op,
            expr_text(&binary.right)
        ),
        other => unqualified_text(other),
    }
}

fn call_text(call: &ScalarFunction) -> String {
    let name = call.name();
    let arguments: Vec<String> = call.args.iter().map(expr_text).collect();
    if let Some((_, operator)) = SPARK_OPERATORS.iter().find(|(ours, _)| *ours == name)
        && let [left, right] = arguments.as_slice()
    {
        return format!("({left} {operator} {right})");
    }
    match (name, call.args.as_slice(), arguments.as_slice()) {
        (
            "get_field",
            [
                _,
                Expr::Literal(
                    ScalarValue::Utf8(Some(field))
                    | ScalarValue::Utf8View(Some(field))
                    | ScalarValue::LargeUtf8(Some(field)),
                    _,
                ),
            ],
            [base, _],
        ) => format!("{base}.{field}"),
        (internal, _, _) if internal.starts_with("__repark_") => arguments.join(", "),
        _ => format!("{name}({})", arguments.join(", ")),
    }
}

fn case_text(case: &Case) -> String {
    let mut parts = vec!["CASE".to_string()];
    for (when, then) in &case.when_then_expr {
        let condition = match &case.expr {
            Some(base) => format!("({} = {})", expr_text(base), expr_text(when)),
            None => expr_text(when),
        };
        parts.push(format!("WHEN {condition} THEN {}", expr_text(then)));
    }
    if let Some(otherwise) = &case.else_expr {
        parts.push(format!("ELSE {}", expr_text(otherwise)));
    }
    parts.push("END".to_string());
    parts.join(" ")
}

fn unqualified_text(expr: &Expr) -> String {
    let bare = expr.clone().transform(|part| {
        Ok(match part {
            Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => {
                Transformed::yes(Expr::Column(Column::new_unqualified(column.name)))
            }
            Expr::ScalarFunction(call) if call.name().starts_with("__repark_") => Transformed::yes(
                call.args
                    .into_iter()
                    .next()
                    .unwrap_or(Expr::Literal(ScalarValue::Null, None)),
            ),
            other => Transformed::no(other),
        })
    });
    match bare {
        Ok(done) => done.data.schema_name().to_string(),
        Err(_) => String::new(),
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
