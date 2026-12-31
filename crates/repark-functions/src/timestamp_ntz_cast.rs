use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock};

use chrono::DateTime;
use datafusion::arrow::array::{Array, AsArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, TimeUnit};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{Alias, ScalarFunction, TryCast};
use datafusion::logical_expr::{
    ColumnarValue, DmlStatement, Expr, ExprSchemable, LogicalPlan, Projection, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Values, Volatility,
};

use crate::ansi::spark_ansi_enabled_from_options;
use crate::timestamp_cast::format_spark_timestamp_string;

pub use repark_common::udf_names::TIMESTAMP_NTZ_CAST_NAME;
pub const TRY_TIMESTAMP_NTZ_CAST_NAME: &str = "__repark_try_cast_timestamp_ntz__";
pub const FRAGMENT_TIMESTAMP_NTZ_CAST_NAME: &str = "__repark_fragment_cast_timestamp_ntz__";
pub const TIMESTAMP_NTZ_LITERAL_NAME: &str = "__repark_timestamp_ntz__";

static TIMESTAMP_NTZ_CAST: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::from(SparkTimestampNtzCast::new(false))));
static TRY_TIMESTAMP_NTZ_CAST: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::from(SparkTimestampNtzCast::new(true))));
static FRAGMENT_TIMESTAMP_NTZ_CAST: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::from(SparkTimestampNtzCast::fragment())));
static RENDERED_TIMESTAMP_NTZ_CAST: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::from(SparkTimestampNtzCast::rendered())));
static TIMESTAMP_NTZ_LITERAL: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::from(SparkTimestampNtzLiteral::new())));

#[must_use]
pub fn timestamp_ntz_cast_udf(try_cast: bool) -> Arc<ScalarUDF> {
    if try_cast {
        Arc::clone(&TRY_TIMESTAMP_NTZ_CAST)
    } else {
        Arc::clone(&TIMESTAMP_NTZ_CAST)
    }
}

#[must_use]
pub fn fragment_timestamp_ntz_cast_udf() -> Arc<ScalarUDF> {
    Arc::clone(&FRAGMENT_TIMESTAMP_NTZ_CAST)
}

#[must_use]
pub fn timestamp_text_is_wall(text: &str) -> bool {
    crate::spark_string_timestamp::grammar::parse_timestamp_string(text)
        .is_some_and(|parsed| parsed.zone.is_none())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampLiteralText<'text> {
    Kept,
    Instant,
    InvalidZone(&'text str),
    Unreadable,
}

const SPECIAL_TIMESTAMP_WORDS: [&str; 5] = ["epoch", "now", "today", "yesterday", "tomorrow"];

#[must_use]
pub fn timestamp_literal_text(text: &str) -> TimestampLiteralText<'_> {
    let trimmed = text.trim_matches(|character: char| character <= ' ' || character == '\u{7f}');
    let Some(parsed) = crate::spark_string_timestamp::grammar::parse_timestamp_string(text) else {
        let first = trimmed.split(' ').next().unwrap_or("");
        if SPECIAL_TIMESTAMP_WORDS
            .iter()
            .any(|word| first.eq_ignore_ascii_case(word))
        {
            return TimestampLiteralText::Kept;
        }
        return TimestampLiteralText::Unreadable;
    };
    if parsed.just_time {
        return if parsed.zone.is_none() && !trimmed.starts_with(['T', 't']) {
            TimestampLiteralText::Unreadable
        } else {
            TimestampLiteralText::Kept
        };
    }
    match parsed.zone {
        None => TimestampLiteralText::Kept,
        Some(zone) if crate::spark_string_timestamp::zone::spark_zone_id(zone).is_some() => {
            TimestampLiteralText::Instant
        }
        Some(zone) => {
            TimestampLiteralText::InvalidZone(zone.trim_matches(|character: char| character <= ' '))
        }
    }
}

#[must_use]
pub fn invalid_timestamp_literal_zone(zone: &str) -> DataFusionError {
    crate::temporal_ctor::invalid_timezone(zone)
}

pub(crate) fn session_wall_cast(expr: Expr) -> Expr {
    session_wall_text(expr, false)
}

pub(crate) fn session_wall_try_cast(expr: Expr) -> Expr {
    session_wall_text(expr, true)
}

fn session_wall_text(expr: Expr, try_cast: bool) -> Expr {
    if let Expr::Literal(
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)),
        _,
    ) = &expr
        && let Some(wall) = parse_timestamp_ntz_wall(text)
    {
        let literal = Expr::Literal(ScalarValue::TimestampMicrosecond(Some(wall), None), None);
        return if try_cast {
            nullable_literal(literal)
        } else {
            literal
        };
    }
    timestamp_ntz_cast_expr(expr, try_cast)
}

pub(crate) fn nullable_literal(literal: Expr) -> Expr {
    let Expr::Literal(value, _) = &literal else {
        return literal;
    };
    let data_type = value.data_type();
    Expr::TryCast(TryCast::new(Box::new(literal), data_type))
}

pub(crate) fn rendered_text_cast(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let Expr::ScalarFunction(function) = &expr else {
        return Transformed::no(expr);
    };
    let plain = function
        .func
        .inner()
        .downcast_ref::<SparkTimestampNtzCast>()
        .is_some_and(|cast| !cast.try_cast && !cast.fragment && !cast.rendered);
    let [text] = function.args.as_slice() else {
        return Transformed::no(expr);
    };
    let fallback = matches!(unaliased(text), Expr::ScalarFunction(inner)
        if matches!(inner.func.name(), "nvl" | "ifnull" | "coalesce"));
    if !plain || !fallback || !rendered_timestamp_text(text) {
        return Transformed::no(expr);
    }
    let mut kinds = (false, false);
    rendered_kinds(text, schema, &mut kinds);
    let text = if kinds == (true, true) {
        through_instants(text.clone(), schema)
    } else {
        text.clone()
    };
    Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::clone(&RENDERED_TIMESTAMP_NTZ_CAST),
        vec![text],
    )))
}

pub(crate) fn unaliased(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(Alias { expr, .. }) => unaliased(expr),
        other => other,
    }
}

fn rendered_timestamp_text(expr: &Expr) -> bool {
    match unaliased(expr) {
        Expr::ScalarFunction(function) => match function.func.name() {
            "__repark_timestamp_to_string__" => true,
            "nvl" | "ifnull" | "coalesce" => function.args.iter().all(rendered_timestamp_text),
            _ => false,
        },
        Expr::Literal(value, _) => value.is_null(),
        _ => false,
    }
}

fn rendered_kinds(expr: &Expr, schema: &DFSchema, kinds: &mut (bool, bool)) {
    let Expr::ScalarFunction(function) = unaliased(expr) else {
        return;
    };
    match (function.func.name(), function.args.as_slice()) {
        ("__repark_timestamp_to_string__", [value]) => match value.get_type(schema) {
            Ok(DataType::Timestamp(TimeUnit::Microsecond, None)) => kinds.0 = true,
            Ok(DataType::Timestamp(_, Some(_))) => kinds.1 = true,
            _ => {}
        },
        ("nvl" | "ifnull" | "coalesce", args) => {
            for arg in args {
                rendered_kinds(arg, schema, kinds);
            }
        }
        _ => {}
    }
}

fn through_instants(expr: Expr, schema: &DFSchema) -> Expr {
    match expr {
        Expr::Alias(alias) => Expr::Alias(Alias {
            expr: Box::new(through_instants(*alias.expr, schema)),
            ..alias
        }),
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let args = match func.name() {
                "__repark_timestamp_to_string__" => args
                    .into_iter()
                    .map(|value| instant_of_wall(value, schema))
                    .collect(),
                "nvl" | "ifnull" | "coalesce" => args
                    .into_iter()
                    .map(|arg| through_instants(arg, schema))
                    .collect(),
                _ => args,
            };
            Expr::ScalarFunction(ScalarFunction { func, args })
        }
        other => other,
    }
}

fn instant_of_wall(value: Expr, schema: &DFSchema) -> Expr {
    if !matches!(
        value.get_type(schema),
        Ok(DataType::Timestamp(TimeUnit::Microsecond, None))
    ) {
        return value;
    }
    let instant = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
    crate::zone_seam::seam_call(value.clone(), &instant, false).unwrap_or(value)
}

#[must_use]
pub fn timestamp_ntz_cast_expr(expr: Expr, try_cast: bool) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        timestamp_ntz_cast_udf(try_cast),
        vec![expr],
    ))
}

#[must_use]
pub fn timestamp_ntz_literal_udf() -> Arc<ScalarUDF> {
    Arc::clone(&TIMESTAMP_NTZ_LITERAL)
}

#[must_use]
pub(crate) fn rewrite_ntz_target_cast(expr: &Expr, schema: &DFSchema) -> Option<Expr> {
    let Expr::Cast(cast) = expr else {
        return None;
    };
    if !matches!(
        cast.field.data_type(),
        DataType::Timestamp(TimeUnit::Microsecond, None)
    ) {
        return None;
    }
    let source = cast.expr.get_type(schema).ok()?;
    let retarget = match &source {
        DataType::Timestamp(unit, None) => !matches!(unit, TimeUnit::Microsecond),
        DataType::Timestamp(_, Some(_))
        | DataType::Date32
        | DataType::Date64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View => true,
        _ => false,
    };
    retarget.then(|| timestamp_ntz_cast_expr((*cast.expr).clone(), false))
}

pub(crate) fn retarget_dml_store_casts(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up(|node| match node {
        LogicalPlan::Dml(statement) => retarget_dml_input(statement).map(Transformed::yes),
        node => Ok(Transformed::no(node)),
    })
    .map(|transformed| transformed.data)
}

fn retarget_dml_input(statement: DmlStatement) -> Result<LogicalPlan> {
    let LogicalPlan::Projection(projection) = statement.input.as_ref() else {
        return Ok(LogicalPlan::Dml(statement));
    };
    let targets = statement.target.schema();
    if projection.expr.len() != targets.fields().len() {
        return Ok(LogicalPlan::Dml(statement));
    }
    let inner = retarget_values_source(projection.input.as_ref())
        .map_or_else(|| Arc::clone(&projection.input), Arc::new);
    let mut schema = DFSchema::empty();
    schema.merge(inner.schema());
    let expr = projection
        .expr
        .iter()
        .zip(targets.fields())
        .map(|(item, field)| {
            let ntz = matches!(
                field.data_type(),
                DataType::Timestamp(TimeUnit::Microsecond, None)
            );
            retarget_top(item.clone(), &schema, ntz)
        })
        .collect();
    let rebuilt = Projection::try_new(expr, inner)?;
    Ok(LogicalPlan::Dml(DmlStatement {
        input: Arc::new(LogicalPlan::Projection(rebuilt)),
        ..statement
    }))
}

fn retarget_values_source(plan: &LogicalPlan) -> Option<LogicalPlan> {
    match plan {
        LogicalPlan::Values(values) => Some(LogicalPlan::Values(Values {
            schema: Arc::clone(&values.schema),
            values: retarget_rows(&values.values, values.schema.as_ref()),
        })),
        LogicalPlan::SubqueryAlias(_) => rebuild_over_retargeted_input(plan),
        LogicalPlan::Projection(inner) if inner.expr.iter().all(is_passthrough_column) => {
            rebuild_over_retargeted_input(plan)
        }
        _ => None,
    }
}

fn rebuild_over_retargeted_input(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let inputs = plan.inputs();
    if inputs.len() != 1 {
        return None;
    }
    let rebuilt = retarget_values_source(inputs[0])?;
    plan.with_new_exprs(plan.expressions(), vec![rebuilt]).ok()
}

fn is_passthrough_column(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) => true,
        Expr::Alias(alias) => matches!(alias.expr.as_ref(), Expr::Column(_)),
        _ => false,
    }
}

fn retarget_rows(rows: &[Vec<Expr>], values_schema: &DFSchema) -> Vec<Vec<Expr>> {
    let schema = DFSchema::empty();
    rows.iter()
        .map(|row| {
            row.iter()
                .zip(values_schema.fields())
                .map(|(item, field)| {
                    let ntz = matches!(
                        field.data_type(),
                        DataType::Timestamp(TimeUnit::Microsecond, None)
                    );
                    retarget_top(item.clone(), &schema, ntz)
                })
                .collect()
        })
        .collect()
}

fn retarget_top(expr: Expr, schema: &DFSchema, wrap_bare: bool) -> Expr {
    match expr {
        Expr::Alias(alias) => Expr::Alias(Alias {
            expr: Box::new(retarget_top(*alias.expr, schema, wrap_bare)),
            ..alias
        }),
        Expr::ScalarFunction(function)
            if function.func.name() == crate::decimal_cast::SPARK_NONNULL_NAME =>
        {
            Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::clone(&function.func),
                function
                    .args
                    .into_iter()
                    .map(|arg| retarget_top(arg, schema, wrap_bare))
                    .collect(),
            ))
        }
        _ => rewrite_ntz_target_cast(&expr, schema).unwrap_or_else(|| store_wrap(expr, wrap_bare)),
    }
}

fn store_wrap(expr: Expr, wrap_bare: bool) -> Expr {
    if !wrap_bare || is_ntz_cast_call(&expr) {
        return expr;
    }
    timestamp_ntz_cast_expr(expr, false)
}

fn is_ntz_cast_call(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::ScalarFunction(function) if function.func.name() == TIMESTAMP_NTZ_CAST_NAME
    )
}

#[must_use]
pub fn parse_timestamp_ntz_wall(text: &str) -> Option<i64> {
    crate::spark_string_timestamp::string_to_wall_micros(text)
}

fn ntz_timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

fn is_string_source(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_cast_source(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Null)
        || is_string_source(data_type)
        || matches!(
            data_type,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
        )
}

fn spark_source_name(data_type: &DataType, scalar: Option<&ScalarValue>) -> String {
    if let Some(ScalarValue::Int64(Some(value))) = scalar
        && i32::try_from(*value).is_ok()
    {
        return "INT".to_string();
    }
    crate::cast_map::spark_sql_name(data_type)
}

fn cast_refusal(
    try_cast: bool,
    arg: &str,
    source: &DataType,
    scalar: Option<&ScalarValue>,
) -> DataFusionError {
    let keyword = if try_cast { "TRY_CAST" } else { "CAST" };
    DataFusionError::Plan(format!(
        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"{keyword}({arg} AS \
         TIMESTAMP_NTZ)\" due to data type mismatch: cannot cast \"{}\" to \"TIMESTAMP_NTZ\". \
         SQLSTATE: 42K09",
        spark_source_name(source, scalar)
    ))
}

#[derive(Debug)]
struct SparkTimestampNtzCast {
    try_cast: bool,
    fragment: bool,
    rendered: bool,
    signature: Signature,
}

impl SparkTimestampNtzCast {
    fn new(try_cast: bool) -> Self {
        Self {
            try_cast,
            fragment: false,
            rendered: false,
            signature: Signature::any(1, Volatility::Volatile),
        }
    }

    fn rendered() -> Self {
        Self {
            rendered: true,
            ..Self::new(false)
        }
    }

    fn fragment() -> Self {
        Self {
            fragment: true,
            signature: Signature::any(1, Volatility::Stable),
            ..Self::new(false)
        }
    }

    fn forces_null(source: &DataType) -> bool {
        is_string_source(source) || matches!(source, DataType::Date32 | DataType::Date64)
    }
}

impl PartialEq for SparkTimestampNtzCast {
    fn eq(&self, other: &Self) -> bool {
        self.try_cast == other.try_cast
            && self.fragment == other.fragment
            && self.rendered == other.rendered
    }
}

impl Eq for SparkTimestampNtzCast {}

impl Hash for SparkTimestampNtzCast {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl ScalarUDFImpl for SparkTimestampNtzCast {
    fn name(&self) -> &str {
        if self.fragment {
            FRAGMENT_TIMESTAMP_NTZ_CAST_NAME
        } else if self.try_cast {
            TRY_TIMESTAMP_NTZ_CAST_NAME
        } else {
            TIMESTAMP_NTZ_CAST_NAME
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if let Some(source) = arg_types.first()
            && !is_cast_source(source)
        {
            return Err(cast_refusal(self.try_cast, "value", source, None));
        }
        Ok(ntz_timestamp_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let nullable = match args.arg_fields.first() {
            Some(field) => {
                if !is_cast_source(field.data_type()) {
                    let scalar = args.scalar_arguments.first().copied().flatten();
                    let arg = scalar.map_or_else(|| field.name().to_owned(), ToString::to_string);
                    return Err(cast_refusal(self.try_cast, &arg, field.data_type(), scalar));
                }
                field.is_nullable()
                    || self.try_cast
                    || (!self.rendered && Self::forces_null(field.data_type()))
            }
            None => true,
        };
        Ok(Arc::new(Field::new(
            self.name(),
            ntz_timestamp_type(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi = spark_ansi_enabled_from_options(args.config_options.as_ref());
        let tolerate = self.try_cast || !ansi;
        match args.args.first() {
            Some(ColumnarValue::Array(array)) => {
                crate::timestamp_ltz_ntz::ntz_single(array, &args, tolerate)
            }
            Some(ColumnarValue::Scalar(scalar)) => {
                let single =
                    crate::timestamp_ltz_ntz::ntz_single(&scalar.to_array()?, &args, tolerate)?;
                let arrays = ColumnarValue::values_to_arrays(std::slice::from_ref(&single))?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &arrays[0], 0,
                )?))
            }
            None => Err(DataFusionError::Plan(format!(
                "'{}' expects one argument",
                self.name()
            ))),
        }
    }
}

#[derive(Debug)]
struct SparkTimestampNtzLiteral {
    signature: Signature,
}

impl SparkTimestampNtzLiteral {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl PartialEq for SparkTimestampNtzLiteral {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for SparkTimestampNtzLiteral {}

impl Hash for SparkTimestampNtzLiteral {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

fn literal_wall_name(arg: &Expr) -> String {
    let wall = match arg {
        Expr::Literal(ScalarValue::Int64(Some(micros)), _) => {
            DateTime::from_timestamp_micros(*micros).map(|utc| utc.naive_utc())
        }
        Expr::Literal(ScalarValue::Int32(Some(micros)), _) => {
            DateTime::from_timestamp_micros(i64::from(*micros)).map(|utc| utc.naive_utc())
        }
        _ => None,
    };
    match wall {
        Some(naive) => format!("TIMESTAMP_NTZ '{}'", format_spark_timestamp_string(naive)),
        None => format!("TIMESTAMP_NTZ '{}'", arg.schema_name()),
    }
}

#[must_use]
pub(crate) fn literal_display_name(expr: &Expr) -> Option<String> {
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    if function.func.name() == TIMESTAMP_NTZ_LITERAL_NAME {
        return function.args.first().map(literal_wall_name);
    }
    if function.func.name() == crate::decimal_cast::DECIMAL_CAST_NULLABLE_NAME {
        return function.args.first().and_then(literal_display_name);
    }
    let keyword = if function.func.name() == TIMESTAMP_NTZ_CAST_NAME {
        "CAST"
    } else if function.func.name() == TRY_TIMESTAMP_NTZ_CAST_NAME {
        "TRY_CAST"
    } else {
        return None;
    };
    let arg = function.args.first().and_then(cast_arg_name)?;
    Some(format!("{keyword}({arg} AS TIMESTAMP_NTZ)"))
}

fn cast_arg_name(arg: &Expr) -> Option<String> {
    match arg {
        Expr::Literal(
            ScalarValue::Utf8(Some(text))
            | ScalarValue::LargeUtf8(Some(text))
            | ScalarValue::Utf8View(Some(text)),
            _,
        ) => Some(text.clone()),
        Expr::Column(column) => Some(column.name.clone()),
        _ => None,
    }
}

impl ScalarUDFImpl for SparkTimestampNtzLiteral {
    fn name(&self) -> &str {
        TIMESTAMP_NTZ_LITERAL_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        match args.first() {
            Some(arg) => Ok(literal_wall_name(arg)),
            None => Err(DataFusionError::Plan(format!(
                "'{TIMESTAMP_NTZ_LITERAL_NAME}' expects one argument"
            ))),
        }
    }

    #[allow(deprecated)]
    fn display_name(&self, args: &[Expr]) -> Result<String> {
        self.schema_name(args)
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(ntz_timestamp_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let nullable = args
            .arg_fields
            .first()
            .is_none_or(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            ntz_timestamp_type(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.args.first() {
            Some(ColumnarValue::Array(array)) => {
                let ticks = datafusion::arrow::compute::cast(array.as_ref(), &DataType::Int64)?;
                let ticks = ticks.as_primitive::<Int64Type>();
                let mut builder = TimestampMicrosecondArray::builder(ticks.len());
                for row in 0..ticks.len() {
                    if ticks.is_null(row) {
                        builder.append_null();
                    } else {
                        builder.append_value(ticks.value(row));
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(builder.finish())))
            }
            Some(ColumnarValue::Scalar(ScalarValue::Int64(micros))) => Ok(ColumnarValue::Scalar(
                ScalarValue::TimestampMicrosecond(*micros, None),
            )),
            Some(ColumnarValue::Scalar(ScalarValue::Int32(micros))) => Ok(ColumnarValue::Scalar(
                ScalarValue::TimestampMicrosecond(micros.map(i64::from), None),
            )),
            Some(ColumnarValue::Scalar(other)) => Err(DataFusionError::Plan(format!(
                "'{TIMESTAMP_NTZ_LITERAL_NAME}' expects an Int64 wall, got {other}"
            ))),
            None => Err(DataFusionError::Plan(format!(
                "'{TIMESTAMP_NTZ_LITERAL_NAME}' expects one argument"
            ))),
        }
    }
}

#[cfg(test)]
mod tests;
