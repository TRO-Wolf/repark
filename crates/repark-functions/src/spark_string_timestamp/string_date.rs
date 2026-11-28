use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use arrow::array::{ArrayRef, AsArray, Date32Array};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Date32Type, Field, FieldRef};
use arrow::temporal_conversions::date32_to_datetime;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::utils::take_function_args;
use datafusion::common::{DFSchema, NullEquality, Result, ScalarValue, exec_err};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

use crate::ansi::spark_ansi_enabled_from_options;
use crate::csv::field::spark_string_to_date;
use crate::datetime::spark_date_part::cast_strings_to_date32;
use crate::decimal_cast::DECIMAL_CAST_NULLABLE_NAME;
use crate::spark_string_timestamp::{StringCastFailure, is_string_type};

static CAST_UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| string_date_udf(false, false));

static FOLD_UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| string_date_udf(false, true));

static TRY_CAST_UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| string_date_udf(true, false));

fn string_date_udf(try_mode: bool, fold_refuse: bool) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::from(SparkStringToDate {
        signature: Signature::any(1, Volatility::Immutable),
        try_mode,
        fold_refuse,
    }))
}

#[must_use]
pub(crate) fn string_date_cast_rule() -> Arc<dyn AnalyzerRule + Send + Sync> {
    Arc::new(SparkStringDateCast)
}

pub(crate) fn local_dates(array: &ArrayRef, options: &ConfigOptions) -> Result<ArrayRef> {
    if !is_string_type(array.data_type()) {
        return Ok(cast(array.as_ref(), &DataType::Date32)?);
    }
    let failure = failure_mode(false, options);
    representable(
        cast_strings_to_date32(array, failure)?,
        failure == StringCastFailure::Raise,
    )
}

fn representable(dates: ArrayRef, refuse: bool) -> Result<ArrayRef> {
    let days = dates.as_primitive::<Date32Type>();
    if days.iter().flatten().all(in_range) {
        return Ok(dates);
    }
    if refuse {
        return exec_err!(
            "[DATETIME_OVERFLOW] Datetime operation overflow: the DATE is outside the supported range."
        );
    }
    let kept: Date32Array = days
        .iter()
        .map(|day| day.filter(|value| in_range(*value)))
        .collect();
    Ok(Arc::new(kept))
}

fn in_range(day: i32) -> bool {
    date32_to_datetime(day).is_some()
}

fn failure_mode(try_mode: bool, options: &ConfigOptions) -> StringCastFailure {
    if !try_mode && spark_ansi_enabled_from_options(options) {
        StringCastFailure::Raise
    } else {
        StringCastFailure::Null
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkStringToDate {
    signature: Signature,
    try_mode: bool,
    fold_refuse: bool,
}

impl ScalarUDFImpl for SparkStringToDate {
    fn name(&self) -> &'static str {
        match (self.try_mode, self.fold_refuse) {
            (true, _) => "__repark_try_string_to_date__",
            (false, true) => "__repark_string_to_date_folded__",
            (false, false) => "__repark_string_to_date__",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Date32)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Date32, true)))
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if self.fold_refuse
            && spark_ansi_enabled_from_options(info.config_options())
            && let [Expr::Literal(value, _)] = args.as_slice()
            && value.try_as_str().flatten().is_some()
        {
            cast_strings_to_date32(&value.to_array()?, StringCastFailure::Raise)?;
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let failure = failure_mode(self.try_mode, args.config_options.as_ref());
        let [value] = take_function_args(self.name(), args.args)?;
        let scalar = matches!(value, ColumnarValue::Scalar(_));
        let dates = representable(
            cast_strings_to_date32(&value.into_array(1)?, failure)?,
            !self.try_mode,
        )?;
        if scalar {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                dates.as_ref(),
                0,
            )?));
        }
        Ok(ColumnarValue::Array(dates))
    }
}

#[derive(Debug, Default)]
pub(crate) struct SparkStringDateCast;

impl AnalyzerRule for SparkStringDateCast {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let ansi = spark_ansi_enabled_from_options(config);
        let mut kept = HashSet::new();
        let mut deferred = HashSet::new();
        let mut found = false;
        plan.apply_with_subqueries(|node| {
            if !ansi {
                keep_set_operation_casts(node, &mut kept);
            }
            node.apply_expressions(|expr| {
                expr.apply(|leaf| {
                    found |= is_date_cast(leaf);
                    keep_widening_casts(leaf, ansi, &mut kept);
                    defer_conditional_casts(leaf, &mut deferred)?;
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })?;
        if !found {
            return Ok(plan);
        }
        plan.transform_up_with_subqueries(|node| rewrite_plan(node, ansi, &kept, &deferred))
            .data()
    }

    fn name(&self) -> &'static str {
        "spark_string_date_cast"
    }
}

fn is_date_cast(expr: &Expr) -> bool {
    match expr {
        Expr::Cast(cast) => cast.field.data_type() == &DataType::Date32,
        Expr::TryCast(cast) => cast.field.data_type() == &DataType::Date32,
        _ => false,
    }
}

fn keep_set_operation_casts(node: &LogicalPlan, kept: &mut HashSet<Expr>) {
    match node {
        LogicalPlan::Union(union) => {
            for input in &union.inputs {
                if let LogicalPlan::Projection(projection) = input.as_ref() {
                    kept.extend(projection.expr.iter().map(|expr| expr.clone().unalias()));
                }
            }
        }
        LogicalPlan::Join(join) if join.null_equality == NullEquality::NullEqualsNull => {
            for (left, right) in &join.on {
                kept.extend([left.clone(), right.clone()]);
            }
        }
        _ => {}
    }
}

fn keep_widening_casts(expr: &Expr, ansi: bool, kept: &mut HashSet<Expr>) {
    match expr {
        Expr::Case(case) if !ansi => {
            let thens = case.when_then_expr.iter().map(|(_, then)| then.as_ref());
            kept.extend(thens.chain(case.else_expr.as_deref()).cloned());
        }
        Expr::InList(in_list) if !ansi => kept.extend(in_list.list.iter().cloned()),
        Expr::ScalarFunction(function) if matches!(function.name(), "greatest" | "least") => {
            kept.extend(function.args.iter().cloned());
        }
        _ => {}
    }
}

fn defer_conditional_casts(expr: &Expr, deferred: &mut HashSet<Expr>) -> Result<()> {
    let conditional = matches!(expr, Expr::Case(_))
        || matches!(expr, Expr::ScalarFunction(function)
            if matches!(function.name(), "coalesce" | "nvl" | "nvl2" | "ifnull" | "if"));
    if conditional {
        expr.apply(|inner| {
            if is_date_cast(inner) {
                deferred.insert(inner.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    Ok(())
}

fn bound_texts(plan: &LogicalPlan) -> HashMap<String, String> {
    let mut node = plan;
    while let [input] = node.inputs().as_slice() {
        match input {
            LogicalPlan::Filter(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Limit(_) => node = input,
            LogicalPlan::Projection(projection) => {
                return projection
                    .expr
                    .iter()
                    .filter_map(|expr| match expr {
                        Expr::Alias(alias) => literal_text(&alias.expr)
                            .map(|(text, _)| (alias.name.clone(), text.to_owned())),
                        _ => None,
                    })
                    .collect();
            }
            _ => break,
        }
    }
    HashMap::new()
}

fn rewrite_plan(
    plan: LogicalPlan,
    ansi: bool,
    kept: &HashSet<Expr>,
    deferred: &HashSet<Expr>,
) -> Result<Transformed<LogicalPlan>> {
    let bound = bound_texts(&plan);
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let rewritten = expr.transform_down(|node| {
            if kept.contains(&node) {
                return Ok(Transformed::no(node));
            }
            Ok(
                match string_date_replacement(&node, &schema, ansi, &bound, deferred)? {
                    Some(replacement) => Transformed::yes(replacement),
                    None => Transformed::no(node),
                },
            )
        })?;
        Ok(rewritten.update_data(|node| saved_name.restore(node)))
    })?;
    transformed.map_data(LogicalPlan::recompute_schema)
}

fn string_date_replacement(
    expr: &Expr,
    schema: &DFSchema,
    ansi: bool,
    bound: &HashMap<String, String>,
    deferred: &HashSet<Expr>,
) -> Result<Option<Expr>> {
    let (input, try_mode) = match expr {
        Expr::Cast(cast) => (cast.expr.as_ref(), false),
        Expr::TryCast(cast) => (cast.expr.as_ref(), true),
        _ => return Ok(None),
    };
    if !is_date_cast(expr)
        || !input
            .get_type(schema)
            .is_ok_and(|kind| is_string_type(&kind))
    {
        return Ok(None);
    }
    if try_mode {
        return Ok(Some(string_date_call(input.clone(), true)));
    }
    if let Some((text, wrapper)) = literal_text(input) {
        if let Some(day) = spark_string_to_date(text.as_bytes()).filter(|day| in_range(*day)) {
            return Ok(Some(rewrap(wrapper, ScalarValue::Date32(Some(day)))));
        }
        if !ansi {
            return Ok(None);
        }
    }
    let peeled = match input {
        Expr::ScalarFunction(function) if function.name() == DECIMAL_CAST_NULLABLE_NAME => {
            function.args.first()
        }
        other => Some(other),
    };
    let constant = match peeled {
        Some(Expr::Column(column)) => bound.get(&column.name).map(String::as_str),
        _ => literal_text(input).map(|(text, _)| text),
    };
    if ansi
        && !deferred.contains(expr)
        && let Some(text) = constant
        && spark_string_to_date(text.as_bytes()).is_none()
    {
        let literal = Expr::Literal(ScalarValue::from(text), None);
        let call = ScalarFunction::new_udf(Arc::clone(&FOLD_UDF), vec![literal]);
        return Ok(Some(Expr::ScalarFunction(call)));
    }
    Ok(Some(string_date_call(input.clone(), false)))
}

fn string_date_call(input: Expr, try_mode: bool) -> Expr {
    let udf = if try_mode { &TRY_CAST_UDF } else { &CAST_UDF };
    Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(udf), vec![input]))
}

fn literal_text(input: &Expr) -> Option<(&str, Option<&ScalarFunction>)> {
    match input {
        Expr::Literal(value, _) => value.try_as_str().flatten().map(|text| (text, None)),
        Expr::ScalarFunction(function) if function.name() == DECIMAL_CAST_NULLABLE_NAME => {
            match function.args.as_slice() {
                [Expr::Literal(value, _)] => value
                    .try_as_str()
                    .flatten()
                    .map(|text| (text, Some(function))),
                _ => None,
            }
        }
        _ => None,
    }
}

fn rewrap(wrapper: Option<&ScalarFunction>, value: ScalarValue) -> Expr {
    let literal = Expr::Literal(value, None);
    match wrapper {
        Some(function) => Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::clone(&function.func),
            vec![literal],
        )),
        None => literal,
    }
}
