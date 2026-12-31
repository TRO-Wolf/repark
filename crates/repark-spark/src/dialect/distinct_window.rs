use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions, array_value_to_string};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{
    Case, Exists, InSubquery, NullTreatment, ScalarFunction, SetComparison, WindowFunction,
};
use datafusion::logical_expr::utils::grouping_set_to_exprlist;
use datafusion::logical_expr::{
    Aggregate, Expr, ExprSchemable, LogicalPlan, Operator, WindowFrame, WindowFrameBound,
    WindowFrameUnits,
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

const SPARK_CASTS: &[(&str, &str, &str)] = &[
    ("__repark_cast_timestamp_ntz__", "CAST", "TIMESTAMP_NTZ"),
    ("__repark_decimal_to_double__", "CAST", "DOUBLE"),
    ("__repark_float_to_string__", "CAST", "STRING"),
    ("__repark_narrow_to_bigint__", "CAST", "BIGINT"),
    ("__repark_narrow_to_int__", "CAST", "INT"),
    ("__repark_narrow_to_smallint__", "CAST", "SMALLINT"),
    ("__repark_narrow_to_tinyint__", "CAST", "TINYINT"),
    ("__repark_parse_java_double__", "CAST", "DOUBLE"),
    ("__repark_parse_java_float__", "CAST", "FLOAT"),
    ("__repark_string_to_bigint__", "CAST", "BIGINT"),
    ("__repark_string_to_date__", "CAST", "DATE"),
    ("__repark_string_to_int__", "CAST", "INT"),
    ("__repark_string_to_smallint__", "CAST", "SMALLINT"),
    ("__repark_string_to_tinyint__", "CAST", "TINYINT"),
    ("__repark_timestamp_to_string__", "CAST", "STRING"),
    ("__repark_try_string_to_date__", "TRY_CAST", "DATE"),
];

const SPARK_NAMES: &[(&str, &str)] = &[
    ("__repark_grouping", "grouping"),
    ("approx_distinct", "approx_count_distinct"),
    ("array_agg", "collect_list"),
    ("var", "var_samp"),
];

#[derive(Debug, Default)]
pub(crate) struct SparkDistinctWindow;

impl AnalyzerRule for SparkDistinctWindow {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        refuse_filters(&plan, None, None)?;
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

const NON_DETERMINISTIC_FILTER: (&str, &str) =
    ("NON_DETERMINISTIC", "a deterministic FILTER expression");

const NOT_BOOLEAN_FILTER: (&str, &str) = ("NOT_BOOLEAN", "a FILTER expression of the BOOLEAN type");

struct Found<'a> {
    filter: &'a Expr,
    schema: &'a DFSchema,
    below: Option<&'a Aggregate>,
    written: Option<&'a str>,
}

fn refuse_filters(
    plan: &LogicalPlan,
    parent: Option<&LogicalPlan>,
    above: Option<&LogicalPlan>,
) -> Result<()> {
    for input in plan.inputs() {
        refuse_filters(input, Some(plan), parent)?;
    }
    match plan {
        LogicalPlan::Aggregate(aggregate) => {
            let mut found = Vec::new();
            for expr in &aggregate.aggr_expr {
                filters_in(expr, aggregate.input.schema(), None, None, &mut found)?;
            }
            match (parent, above) {
                (Some(LogicalPlan::Filter(_)), Some(LogicalPlan::Projection(projection))) => {
                    if let Err(error) = refuse(&found, false) {
                        refuse_selected_first(aggregate, &projection.expr)?;
                        return Err(error);
                    }
                }
                (Some(LogicalPlan::Filter(_)), _) => refuse(&found, true)?,
                _ => refuse(&found, false)?,
            }
        }
        LogicalPlan::Window(_) if !matches!(parent, Some(LogicalPlan::Window(_))) => {
            let mut found = Vec::new();
            let mut node = plan;
            while let LogicalPlan::Window(window) = node {
                let below = aggregate_below(&window.input);
                let inputs = window.input.schema().fields().len();
                let mut own = Vec::new();
                for (index, expr) in window.window_expr.iter().enumerate() {
                    let written = window.schema.fields().get(inputs + index);
                    let written = written.map(|field| field.name().as_str());
                    filters_in(expr, window.input.schema(), below, written, &mut own)?;
                }
                found.splice(0..0, own);
                node = &window.input;
            }
            if let Some(LogicalPlan::Projection(projection)) = parent
                && found.len() > 1
            {
                let order = written_order(&projection.expr)?;
                found.sort_by_key(|found| {
                    found
                        .written
                        .and_then(|name| order.get(name).copied())
                        .unwrap_or(usize::MAX)
                });
            }
            refuse(&found, false)?;
        }
        _ => {}
    }
    plan.apply_subqueries(|subquery| {
        refuse_filters(subquery, None, None).map(|()| TreeNodeRecursion::Continue)
    })
    .map(|_| ())
}

fn written_order(items: &[Expr]) -> Result<HashMap<&str, usize>> {
    let mut order = HashMap::new();
    for item in items {
        item.apply(|part| {
            if let Expr::Column(column) = part {
                let next = order.len();
                order.entry(column.name.as_str()).or_insert(next);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    Ok(order)
}

fn refuse_selected_first(aggregate: &Aggregate, selected: &[Expr]) -> Result<()> {
    let order = written_order(selected)?;
    let fields = aggregate.schema.fields();
    let first = fields.len().saturating_sub(aggregate.aggr_expr.len());
    let (mut select, mut having) = (Vec::new(), Vec::new());
    for (index, expr) in aggregate.aggr_expr.iter().enumerate() {
        let written = fields.get(first + index);
        let found = if written.is_some_and(|field| order.contains_key(field.name().as_str())) {
            &mut select
        } else {
            &mut having
        };
        filters_in(expr, aggregate.input.schema(), None, None, found)?;
    }
    refuse(&select, false)?;
    refuse(&having, false)
}

fn aggregate_below(plan: &LogicalPlan) -> Option<&Aggregate> {
    match plan {
        LogicalPlan::Aggregate(aggregate) => Some(aggregate),
        LogicalPlan::Filter(filter) => aggregate_below(&filter.input),
        LogicalPlan::Window(window) => aggregate_below(&window.input),
        _ => None,
    }
}

fn filters_in<'a>(
    expr: &'a Expr,
    schema: &'a DFSchema,
    below: Option<&'a Aggregate>,
    written: Option<&'a str>,
    found: &mut Vec<Found<'a>>,
) -> Result<()> {
    expr.apply(|inner| {
        let filter = match inner {
            Expr::AggregateFunction(function) => function.params.filter.as_deref(),
            Expr::WindowFunction(function) => function.params.filter.as_deref(),
            _ => None,
        };
        if let Some(filter) = filter {
            found.push(Found {
                filter,
                schema,
                below,
                written,
            });
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map(|_| ())
}

fn refuse(found: &[Found<'_>], in_order: bool) -> Result<()> {
    let mut random = Vec::with_capacity(found.len());
    for one in found {
        let mut chance = false;
        one.filter.apply(|part| {
            match part {
                Expr::Exists(Exists { subquery, .. })
                | Expr::InSubquery(InSubquery { subquery, .. })
                | Expr::SetComparison(SetComparison { subquery, .. })
                | Expr::ScalarSubquery(subquery) => {
                    refuse_filters(&subquery.subquery, None, None)?;
                }
                Expr::ScalarFunction(call) if NON_DETERMINISTIC.contains(&call.name()) => {
                    chance = true;
                }
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if chance && in_order {
            return Err(invalid(NON_DETERMINISTIC_FILTER, one));
        }
        if one.filter.get_type(one.schema)? != DataType::Boolean && !(chance && operated(one)) {
            let refused = if chance {
                NON_DETERMINISTIC_FILTER
            } else {
                NOT_BOOLEAN_FILTER
            };
            return Err(invalid(refused, one));
        }
        random.push(chance);
    }
    match found.iter().zip(random).find(|(_, chance)| *chance) {
        Some((one, _)) => Err(invalid(NON_DETERMINISTIC_FILTER, one)),
        None => Ok(()),
    }
}

fn operated(found: &Found<'_>) -> bool {
    let random = |part: &Expr| {
        Ok(matches!(part, Expr::ScalarFunction(call) if NON_DETERMINISTIC.contains(&call.name())))
    };
    found
        .filter
        .exists(|part| match part {
            Expr::BinaryExpr(binary) if !matches!(binary.op, Operator::And | Operator::Or) => {
                part.exists(random)
            }
            _ => Ok(false),
        })
        .unwrap_or(false)
}

fn invalid(refused: (&str, &str), found: &Found<'_>) -> DataFusionError {
    DataFusionError::Plan(format!(
        "[INVALID_AGGREGATE_FILTER.{}] The FILTER expression \"{}\" in an aggregate function is \
         invalid. Expected {}. SQLSTATE: 42903",
        refused.0,
        filter_text(&through_aggregate(found.filter, found.schema, found.below)),
        refused.1
    ))
}

fn through_aggregate(filter: &Expr, schema: &DFSchema, below: Option<&Aggregate>) -> Expr {
    let Some(aggregate) = below else {
        return filter.clone();
    };
    let Ok(grouped) = grouping_set_to_exprlist(&aggregate.group_expr) else {
        return filter.clone();
    };
    let outputs = aggregate.schema.fields().len();
    let first_aggregate = outputs.saturating_sub(aggregate.aggr_expr.len());
    let written = filter.clone().transform(|part| {
        let found = match &part {
            Expr::Column(column) => match schema.index_of_column(column) {
                Ok(index) if index < grouped.len() => grouped.get(index).copied(),
                Ok(index) if index >= first_aggregate && index < outputs => {
                    aggregate.aggr_expr.get(index - first_aggregate)
                }
                _ => None,
            },
            _ => None,
        };
        Ok(match found {
            Some(expr) => Transformed::yes(expr.clone()),
            None => Transformed::no(part),
        })
    });
    written.map_or_else(|_| filter.clone(), |done| done.data)
}

fn filter_text(expr: &Expr) -> String {
    let (inner, field, written_as) = match expr {
        Expr::Cast(cast) => (cast.expr.as_ref(), &cast.field, "CAST"),
        Expr::TryCast(cast) => (cast.expr.as_ref(), &cast.field, "TRY_CAST"),
        Expr::ScalarFunction(call) => {
            return match (
                SPARK_CASTS.iter().find(|(ours, ..)| *ours == call.name()),
                call.args.as_slice(),
            ) {
                (Some((_, written_as, name)), [argument]) => {
                    format!("{written_as}({} AS {name})", filter_text(argument))
                }
                _ => expr_text(expr),
            };
        }
        other => return expr_text(other),
    };
    if written_as == "CAST"
        && let Some(text) = typed_literal(inner, field.data_type())
    {
        return text;
    }
    match spark_type(field.data_type()) {
        Some(name) => format!("{written_as}({} AS {name})", filter_text(inner)),
        None => expr_text(inner),
    }
}

fn typed_literal(inner: &Expr, data_type: &DataType) -> Option<String> {
    let Expr::Literal(
        ScalarValue::Utf8(Some(text))
        | ScalarValue::Utf8View(Some(text))
        | ScalarValue::LargeUtf8(Some(text)),
        _,
    ) = inner
    else {
        return None;
    };
    let keyword = match data_type {
        DataType::Date32 => "DATE",
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP",
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ",
        _ => return None,
    };
    let value = ScalarValue::Utf8(Some(text.clone()))
        .cast_to(data_type)
        .ok();
    let normal = value
        .as_ref()
        .and_then(spark_instant)
        .unwrap_or_else(|| text.clone());
    Some(format!("{keyword} '{normal}'"))
}

fn spark_instant(value: &ScalarValue) -> Option<String> {
    let array = value.to_array().ok()?;
    let options = FormatOptions::default()
        .with_date_format(Some("%Y-%m-%d"))
        .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.f"))
        .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.f"));
    let formatter = ArrayFormatter::try_new(array.as_ref(), &options).ok()?;
    let text = formatter.value(0).try_to_string().ok()?;
    Some(match text.split_once('.') {
        Some((whole, fraction)) => match fraction.trim_end_matches('0') {
            "" => whole.to_string(),
            kept => format!("{whole}.{kept}"),
        },
        None => text,
    })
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
        Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => column.name.clone(),
        Expr::Literal(value, _) => literal_text(value),
        Expr::Cast(cast) => typed_literal(&cast.expr, cast.field.data_type())
            .unwrap_or_else(|| expr_text(&cast.expr)),
        Expr::TryCast(cast) => expr_text(&cast.expr),
        Expr::Alias(alias) => expr_text(&alias.expr),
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
        ("__repark_timestamp_ntz__", [Expr::Literal(ScalarValue::Int64(Some(micros)), _)], _) => {
            spark_instant(&ScalarValue::TimestampMicrosecond(Some(*micros), None)).map_or_else(
                || arguments.join(", "),
                |text| format!("TIMESTAMP_NTZ '{text}'"),
            )
        }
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
        ScalarValue::Binary(Some(bytes))
        | ScalarValue::BinaryView(Some(bytes))
        | ScalarValue::LargeBinary(Some(bytes)) => {
            let hex = bytes
                .iter()
                .fold(String::new(), |hex, byte| hex + &format!("{byte:02X}"));
            format!("X'{hex}'")
        }
        other => other
            .to_array()
            .ok()
            .and_then(|array| array_value_to_string(&array, 0).ok())
            .unwrap_or_else(|| other.to_string()),
    }
}

#[cfg(test)]
mod tests;
