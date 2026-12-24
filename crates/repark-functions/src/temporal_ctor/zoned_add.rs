use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::timezone::Tz;
use arrow::array::{Array, ArrayRef, AsArray, TimestampMicrosecondArray};
use arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Field, FieldRef, IntervalDayTimeType, IntervalMonthDayNanoType,
    IntervalUnit, IntervalYearMonthType, TimeUnit, TimestampMicrosecondType,
};
use chrono::{Months, NaiveDateTime};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, lit,
};
use datafusion::optimizer::AnalyzerRule;

use crate::datetime::{local_datetime_from_micros, micros_from_local_datetime, offset_at_instant};

const NAME: &str = "__repark_timestamp_add_interval__";
const MICROS_PER_DAY: i64 = 86_400_000_000;

#[must_use]
pub fn zoned_add_udf() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(ZonedIntervalAdd::new()))
}

#[must_use]
pub fn zoned_add_rule() -> Arc<dyn AnalyzerRule + Send + Sync> {
    Arc::new(SparkZonedIntervalAdd)
}

#[derive(Debug)]
struct ZonedIntervalAdd {
    signature: Signature,
}

impl ZonedIntervalAdd {
    fn new() -> Self {
        Self {
            signature: Signature::any(4, Volatility::Immutable),
        }
    }
}

impl PartialEq for ZonedIntervalAdd {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for ZonedIntervalAdd {}

impl Hash for ZonedIntervalAdd {
    fn hash<H: Hasher>(&self, state: &mut H) {
        NAME.hash(state);
    }
}

impl ScalarUDFImpl for ZonedIntervalAdd {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        arg_types
            .first()
            .cloned()
            .ok_or_else(|| super::plan_error(format!("'{NAME}' expects a timestamp")))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let [timestamp, interval, ..] = args.arg_fields else {
            return Err(super::plan_error(format!(
                "'{NAME}' expects four arguments"
            )));
        };
        Ok(Arc::new(Field::new(
            NAME,
            timestamp.data_type().clone(),
            timestamp.is_nullable() || interval.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let negate = flag(&args.args, 2)?;
        let day_time = flag(&args.args, 3)?;
        let zone = super::resolve_session_zone(args.config_options.as_ref())?;
        let scalar = args
            .args
            .iter()
            .take(2)
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let timestamps = args.args[0].to_array(rows)?;
        let DataType::Timestamp(TimeUnit::Microsecond, label) = timestamps.data_type().clone()
        else {
            return Err(super::exec_error(format!(
                "'{NAME}' expects a microsecond timestamp, got {}",
                timestamps.data_type()
            )));
        };
        let intervals = args.args[1].to_array(rows)?;
        let parts = interval_parts(&intervals, day_time)?;
        let timestamps = timestamps.as_primitive::<TimestampMicrosecondType>();
        let mut values: Vec<Option<i64>> = Vec::with_capacity(rows);
        for (row, part) in parts.into_iter().enumerate() {
            let (Some(part), false) = (part, timestamps.is_null(row)) else {
                values.push(None);
                continue;
            };
            let part = if negate { part.negated() } else { Some(part) };
            let result = part.and_then(|part| add_in_zone(timestamps.value(row), part, zone));
            values.push(Some(result.ok_or_else(overflow)?));
        }
        let array: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(values).with_timezone_opt(label));
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn overflow() -> datafusion::error::DataFusionError {
    super::exec_error("long overflow".to_string())
}

fn flag(args: &[ColumnarValue], index: usize) -> Result<bool> {
    match args.get(index) {
        Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(value)))) => Ok(*value),
        _ => Err(super::exec_error(format!(
            "'{NAME}' expects a boolean flag at argument {index}"
        ))),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Parts {
    months: i32,
    days: i64,
    micros: i64,
}

impl Parts {
    fn negated(self) -> Option<Self> {
        Some(Self {
            months: self.months.checked_neg()?,
            days: self.days.checked_neg()?,
            micros: self.micros.checked_neg()?,
        })
    }

    fn day_time(total: i64) -> Self {
        Self {
            months: 0,
            days: total / MICROS_PER_DAY,
            micros: total % MICROS_PER_DAY,
        }
    }
}

fn duration_parts(micros: Option<i64>) -> Option<Parts> {
    micros.map(Parts::day_time)
}

fn interval_parts(intervals: &ArrayRef, day_time: bool) -> Result<Vec<Option<Parts>>> {
    let parts = match intervals.data_type() {
        DataType::Interval(IntervalUnit::MonthDayNano) => intervals
            .as_primitive::<IntervalMonthDayNanoType>()
            .iter()
            .map(|value| {
                value.and_then(|value| {
                    let micros = value.nanoseconds / super::NANOS_PER_MICRO;
                    if day_time && value.months == 0 {
                        i64::from(value.days)
                            .checked_mul(MICROS_PER_DAY)
                            .and_then(|days| days.checked_add(micros))
                            .map(Parts::day_time)
                    } else {
                        Some(Parts {
                            months: value.months,
                            days: i64::from(value.days),
                            micros,
                        })
                    }
                })
            })
            .collect(),
        DataType::Interval(IntervalUnit::YearMonth) => intervals
            .as_primitive::<IntervalYearMonthType>()
            .iter()
            .map(|value| {
                value.map(|months| Parts {
                    months,
                    days: 0,
                    micros: 0,
                })
            })
            .collect(),
        DataType::Interval(IntervalUnit::DayTime) => intervals
            .as_primitive::<IntervalDayTimeType>()
            .iter()
            .map(|value| {
                value.and_then(|value| {
                    i64::from(value.days)
                        .checked_mul(MICROS_PER_DAY)
                        .and_then(|days| {
                            days.checked_add(i64::from(value.milliseconds).checked_mul(1_000)?)
                        })
                        .map(Parts::day_time)
                })
            })
            .collect(),
        DataType::Duration(TimeUnit::Second) => intervals
            .as_primitive::<DurationSecondType>()
            .iter()
            .map(|value| duration_parts(value.and_then(|v| v.checked_mul(1_000_000))))
            .collect(),
        DataType::Duration(TimeUnit::Millisecond) => intervals
            .as_primitive::<DurationMillisecondType>()
            .iter()
            .map(|value| duration_parts(value.and_then(|v| v.checked_mul(1_000))))
            .collect(),
        DataType::Duration(TimeUnit::Microsecond) => intervals
            .as_primitive::<DurationMicrosecondType>()
            .iter()
            .map(duration_parts)
            .collect(),
        DataType::Duration(TimeUnit::Nanosecond) => intervals
            .as_primitive::<DurationNanosecondType>()
            .iter()
            .map(|value| duration_parts(value.map(|v| v / super::NANOS_PER_MICRO)))
            .collect(),
        DataType::Null => vec![None; intervals.len()],
        other => {
            return Err(super::exec_error(format!(
                "'{NAME}' expects an interval, got {other}"
            )));
        }
    };
    Ok(parts)
}

fn add_in_zone(instant: i64, parts: Parts, zone: Tz) -> Option<i64> {
    let mut moved = instant;
    if parts.months != 0 {
        moved = shift_wall(moved, zone, |local| {
            if parts.months > 0 {
                local.checked_add_months(Months::new(parts.months.unsigned_abs()))
            } else {
                local.checked_sub_months(Months::new(parts.months.unsigned_abs()))
            }
        })?;
    }
    if parts.days != 0 {
        moved = match shift_wall(moved, zone, |local| {
            let span = chrono::Days::new(parts.days.unsigned_abs());
            if parts.days > 0 {
                local.checked_add_days(span)
            } else {
                local.checked_sub_days(span)
            }
        }) {
            Some(value) => value,
            None if parts.months == 0 => parts
                .days
                .checked_mul(MICROS_PER_DAY)
                .and_then(|days| moved.checked_add(days))?,
            None => return None,
        };
    }
    moved.checked_add(parts.micros)
}

fn shift_wall(
    instant: i64,
    zone: Tz,
    shift: impl Fn(NaiveDateTime) -> Option<NaiveDateTime>,
) -> Option<i64> {
    let local = local_datetime_from_micros(instant, zone)?;
    let offset = offset_at_instant(instant, zone)?;
    micros_from_local_datetime(shift(local)?, zone, Some(offset))
}

#[derive(Debug, Default)]
struct SparkZonedIntervalAdd;

impl AnalyzerRule for SparkZonedIntervalAdd {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(rewrite_node).data()
    }

    fn name(&self) -> &'static str {
        "spark_zoned_interval_add"
    }
}

fn rewrite_node(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let name_preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved_name = name_preserver.save(&expr);
        let rewritten = expr.transform_up(|node| Ok(rewrite_expr(node, &schema)))?;
        Ok(rewritten.update_data(|node| saved_name.restore(node)))
    })?;
    if transformed.transformed {
        transformed.map_data(LogicalPlan::recompute_schema)
    } else {
        Ok(transformed)
    }
}

fn is_zoned_micros(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_))
    )
}

fn is_interval(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Interval(_) | DataType::Duration(_))
}

fn rewrite_expr(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &expr else {
        return Transformed::no(expr);
    };
    if !matches!(op, Operator::Plus | Operator::Minus) {
        return Transformed::no(expr);
    }
    let (Ok(left_type), Ok(right_type)) = (left.get_type(schema), right.get_type(schema)) else {
        return Transformed::no(expr);
    };
    let (timestamp, interval, interval_type, negate) =
        if is_zoned_micros(&left_type) && is_interval(&right_type) {
            (left, right, right_type, *op == Operator::Minus)
        } else if *op == Operator::Plus && is_interval(&left_type) && is_zoned_micros(&right_type) {
            (right, left, left_type, false)
        } else {
            return Transformed::no(expr);
        };
    let day_time = is_day_time(interval, &interval_type);
    Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(
        zoned_add_udf(),
        vec![
            timestamp.as_ref().clone(),
            interval.as_ref().clone(),
            lit(negate),
            lit(day_time),
        ],
    )))
}

fn is_day_time(expr: &Expr, data_type: &DataType) -> bool {
    match data_type {
        DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime) => true,
        DataType::Interval(IntervalUnit::MonthDayNano) => day_time_literal(expr),
        _ => false,
    }
}

fn day_time_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(value)), _) => value.months == 0,
        Expr::Alias(alias) => day_time_literal(&alias.expr),
        Expr::Negative(inner) => day_time_literal(inner),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Plus | Operator::Minus,
            right,
        }) => day_time_literal(left) && day_time_literal(right),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::TimestampMicrosecondType;
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn context(zone: &str) -> SessionContext {
        let config = crate::session_time_zone::with_session_time_zone(SessionConfig::new(), zone);
        let ctx = crate::spark_type_planner::planned_context(config);
        crate::register_all(&ctx);
        for rule in crate::analyzer_rules() {
            ctx.add_analyzer_rule(rule);
        }
        ctx
    }

    async fn instant(ctx: &SessionContext, expr: &str) -> i64 {
        let sql = format!("SELECT {expr} AS v");
        let batches = ctx
            .sql(&sql)
            .await
            .expect(&sql)
            .collect()
            .await
            .expect(&sql);
        batches[0]
            .column(0)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0)
    }

    async fn check(zone: &str, cases: &[(&str, i64)]) {
        let ctx = context(zone);
        for (expr, want) in cases {
            assert_eq!(instant(&ctx, expr).await, *want, "{zone}: {expr}");
        }
    }

    #[tokio::test]
    async fn a_day_time_interval_adds_its_whole_days_on_the_session_calendar() {
        check(
            "America/Los_Angeles",
            &[
                (
                    "TIMESTAMP'2024-03-09 12:00:00' + INTERVAL 1 DAY",
                    1_710_097_200_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-09 12:00:00' + INTERVAL 24 HOURS",
                    1_710_097_200_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-09 12:00:00' + INTERVAL 25 HOURS",
                    1_710_100_800_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-09 12:00:00' + make_dt_interval(0, 24, 0, 0)",
                    1_710_097_200_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-11 12:00:00' - INTERVAL 1 DAY",
                    1_710_097_200_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-11 12:00:00' - INTERVAL 48 HOURS",
                    1_710_014_400_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-11 12:00:00' + INTERVAL -36 HOURS",
                    1_710_054_000_000_000,
                ),
                (
                    "INTERVAL 1 DAY + TIMESTAMP'2024-03-09 12:00:00'",
                    1_710_097_200_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-09 12:00:00' + (INTERVAL 12 HOURS + INTERVAL 12 HOURS)",
                    1_710_097_200_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-09 12:00:00' + (- INTERVAL 1 DAY)",
                    1_709_928_000_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-09 02:30:00' + INTERVAL 1 DAY",
                    1_710_066_600_000_000,
                ),
                (
                    "TIMESTAMP'2024-11-02 01:30:00' + INTERVAL 1 DAY",
                    1_730_622_600_000_000,
                ),
                (
                    "TIMESTAMP'2024-11-04 01:30:00' - INTERVAL 1 DAY",
                    1_730_626_200_000_000,
                ),
                (
                    "TIMESTAMP'2024-11-03 01:30:00' + INTERVAL 1 DAY",
                    1_730_712_600_000_000,
                ),
                (
                    "TIMESTAMP'1969-12-31 23:00:00' + INTERVAL 2 DAYS",
                    198_000_000_000,
                ),
                (
                    "TIMESTAMP'1900-01-01 12:00:00' + INTERVAL 1 DAY",
                    -2_208_830_400_000_000,
                ),
                (
                    "TIMESTAMP'2100-03-13 12:00:00' + INTERVAL 1 DAY",
                    4_108_734_000_000_000,
                ),
                (
                    "TIMESTAMP'2100-11-06 12:00:00' + INTERVAL 1 DAY",
                    4_129_300_800_000_000,
                ),
                (
                    "TIMESTAMP'2200-03-08 12:00:00' + INTERVAL 1 DAY",
                    7_263_975_600_000_000,
                ),
            ],
        )
        .await;
        check(
            "Asia/Kolkata",
            &[
                (
                    "TIMESTAMP'1942-08-31 12:00:00' + INTERVAL 1 DAY",
                    -862_597_800_000_000,
                ),
                (
                    "TIMESTAMP'1945-10-14 12:00:00' + INTERVAL 1 DAY",
                    -764_098_200_000_000,
                ),
            ],
        )
        .await;
        check(
            "Europe/London",
            &[
                (
                    "TIMESTAMP'2024-03-30 12:00:00' + INTERVAL 1 DAY",
                    1_711_882_800_000_000,
                ),
                (
                    "TIMESTAMP'2024-10-26 12:00:00' + INTERVAL 24 HOURS",
                    1_730_030_400_000_000,
                ),
            ],
        )
        .await;
        check(
            "Australia/Lord_Howe",
            &[(
                "TIMESTAMP'2024-04-06 12:00:00' + INTERVAL 1 DAY",
                1_712_453_400_000_000,
            )],
        )
        .await;
        check(
            "UTC",
            &[(
                "TIMESTAMP'2024-03-09 12:00:00' + INTERVAL 1 DAY",
                1_710_072_000_000_000,
            )],
        )
        .await;
    }

    #[tokio::test]
    async fn a_calendar_interval_adds_months_then_days_then_exact_time() {
        check(
            "America/Los_Angeles",
            &[
                (
                    "TIMESTAMP'2024-03-09 12:00:00' + make_interval(0, 0, 0, 0, 24, 0, 0)",
                    1_710_100_800_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-09 12:00:00' + INTERVAL 1 YEAR",
                    1_741_546_800_000_000,
                ),
                (
                    "TIMESTAMP'2024-01-31 12:00:00' + INTERVAL 1 MONTH",
                    1_709_236_800_000_000,
                ),
                (
                    "TIMESTAMP'2024-02-10 02:30:00' + INTERVAL 1 MONTH",
                    1_710_066_600_000_000,
                ),
                (
                    "TIMESTAMP'2024-03-31 12:00:00' + make_interval(0, 1, 0, 1, 0, 0, 0)",
                    1_714_590_000_000_000,
                ),
            ],
        )
        .await;
    }
}
