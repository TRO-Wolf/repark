use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::timezone::Tz;
use arrow::array::{Array, ArrayRef, BooleanArray, Float64Array, TimestampMicrosecondArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, TimeUnit};
use chrono::{Datelike, NaiveDate, NaiveTime};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

use super::{
    WallFields, broadcast_arrays, datetime_overflow, exec_error, is_last_day, nullable_wall,
    plan_error, resolve_session_zone,
};
use crate::ansi::spark_ansi_enabled_from_options;
use crate::datetime::{
    datetime_from_micros, local_datetime_from_micros, micros_from_local_datetime,
};
use crate::spark_string_timestamp::{StringCastFailure, cast_strings_to_ltz, is_string_type};

#[must_use]
pub fn functions() -> Vec<Arc<ScalarUDF>> {
    vec![
        Arc::new(ScalarUDF::new_from_impl(MonthsBetween::new())),
        Arc::new(ScalarUDF::new_from_impl(ConvertTimezone::new())),
        Arc::new(ScalarUDF::new_from_impl(LocalTimestamp::new())),
    ]
}

#[must_use]
pub fn months_between_udf() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(MonthsBetween::new()))
}

#[must_use]
pub fn convert_timezone_udf() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(ConvertTimezone::new()))
}

#[must_use]
pub fn localtimestamp_udf() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(LocalTimestamp::new()))
}

#[derive(Debug)]
struct MonthsBetween {
    signature: Signature,
}

impl MonthsBetween {
    fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl PartialEq for MonthsBetween {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for MonthsBetween {}

impl Hash for MonthsBetween {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl ScalarUDFImpl for MonthsBetween {
    crate::shim_udf_boilerplate!("months_between");

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if matches!(arg_types.len(), 2 | 3) {
            Ok(arg_types.to_vec())
        } else {
            Err(plan_error(format!(
                "'months_between' expects 2 or 3 arguments, got {}",
                arg_types.len()
            )))
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let arrays = broadcast_arrays(&arrays);
        let ansi = spark_ansi_enabled_from_options(args.config_options.as_ref());
        let zone = resolve_session_zone(args.config_options.as_ref())?;
        let width = arrays.first().map_or(args.number_rows, Array::len);
        let mut values: Vec<Option<f64>> = Vec::with_capacity(width);
        for row in 0..width {
            let round = if arrays.len() > 2 {
                if let Some(round) = round_argument(arrays[2].as_ref(), row)? {
                    round
                } else {
                    values.push(None);
                    continue;
                }
            } else {
                true
            };
            let first = day_seconds(&arrays[0], row, zone, ansi)?;
            let second = day_seconds(&arrays[1], row, zone, ansi)?;
            match (first, second) {
                (Some(first), Some(second)) => {
                    values.push(Some(months_between_days(&first, &second, round)));
                }
                _ => values.push(None),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(Float64Array::from(values))))
    }
}

fn round_argument(array: &dyn Array, row: usize) -> Result<Option<bool>> {
    if array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Boolean => {
            let casted = cast(array, &DataType::Boolean)
                .map_err(|_| exec_error("boolean cast failed".to_string()))?;
            let values = casted
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| exec_error("boolean cast failed".to_string()))?;
            Ok(Some(values.value(row)))
        }
        DataType::Null => Ok(None),
        other => Err(plan_error(format!(
            "'months_between' expects a BOOLEAN roundOff argument, got {other}"
        ))),
    }
}

struct DaySeconds {
    year: i32,
    month: u32,
    day: u32,
    seconds: i64,
}

fn day_seconds(array: &ArrayRef, row: usize, zone: Tz, ansi: bool) -> Result<Option<DaySeconds>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let instant = match array.data_type() {
        DataType::Timestamp(_, Some(_)) => timestamp_micros(array, row)?,
        DataType::Timestamp(_, None) => {
            let wall = timestamp_micros(array, row)?.and_then(datetime_from_micros);
            wall.and_then(|wall| micros_from_local_datetime(wall, zone, None))
        }
        data_type if is_string_type(data_type) => {
            let failure = if ansi {
                StringCastFailure::Raise
            } else {
                StringCastFailure::Null
            };
            let one = array.slice(row, 1);
            timestamp_micros(&cast_strings_to_ltz(&one, zone, failure)?, 0)?
        }
        _ => {
            return Ok(
                nullable_wall(array.as_ref(), row, zone, ansi)?.map(|wall| DaySeconds {
                    year: wall.year,
                    month: wall.month,
                    day: wall.day,
                    seconds: wall.day_micros / super::MICROS_PER_SECOND,
                }),
            );
        }
    };
    let Some(instant) = instant else {
        return Ok(None);
    };
    let Some(local) = local_datetime_from_micros(instant, zone) else {
        return Ok(None);
    };
    let date = local.date();
    let Some(start) = micros_from_local_datetime(date.and_time(NaiveTime::MIN), zone, None) else {
        return Ok(None);
    };
    Ok(Some(DaySeconds {
        year: date.year(),
        month: date.month(),
        day: date.day(),
        seconds: (instant - start) / super::MICROS_PER_SECOND,
    }))
}

fn timestamp_micros(array: &ArrayRef, row: usize) -> Result<Option<i64>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let micros = cast(
        array.as_ref(),
        &DataType::Timestamp(TimeUnit::Microsecond, None),
    )
    .map_err(|_| exec_error("timestamp cast failed".to_string()))?;
    let micros = micros
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| exec_error("timestamp cast failed".to_string()))?;
    Ok(Some(micros.value(row)))
}

fn java_round(value: f64) -> f64 {
    let floor = value.floor();
    if value - floor >= 0.5 {
        floor + 1.0
    } else {
        floor
    }
}

fn months_between_days(first: &DaySeconds, second: &DaySeconds, round: bool) -> f64 {
    let months =
        i64::from(first.year - second.year) * 12 + i64::from(first.month) - i64::from(second.month);
    #[allow(clippy::cast_precision_loss)]
    let month_diff = months as f64;
    if first.day == second.day
        || (is_last_day(first.year, first.month, first.day)
            && is_last_day(second.year, second.month, second.day))
    {
        return month_diff;
    }
    let seconds_diff =
        (i64::from(first.day) - i64::from(second.day)) * 86_400 + first.seconds - second.seconds;
    #[allow(clippy::cast_precision_loss)]
    let diff = month_diff + seconds_diff as f64 / 2_678_400.0;
    if round {
        java_round(diff * 1e8) / 1e8
    } else {
        diff
    }
}

#[derive(Debug)]
struct ConvertTimezone {
    signature: Signature,
}

impl ConvertTimezone {
    fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl PartialEq for ConvertTimezone {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for ConvertTimezone {}

impl Hash for ConvertTimezone {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl ScalarUDFImpl for ConvertTimezone {
    crate::shim_udf_boilerplate!("convert_timezone");

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Timestamp(TimeUnit::Microsecond, None))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if matches!(arg_types.len(), 2 | 3) {
            Ok(arg_types.to_vec())
        } else {
            Err(plan_error(format!(
                "'convert_timezone' expects 2 or 3 arguments, got {}",
                arg_types.len()
            )))
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let session_fixed = super::ZoneSource::Fixed(Some(super::ZoneOffset::Named(
            resolve_session_zone(args.config_options.as_ref())?,
        )));
        let (first_source, second_source) = if args.args.len() == 3 {
            (
                super::hoisted_zone(zone_scalar(&args.args, 0)?)?,
                super::hoisted_zone(zone_scalar(&args.args, 1)?)?,
            )
        } else {
            (
                session_fixed,
                super::hoisted_zone(zone_scalar(&args.args, 0)?)?,
            )
        };
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let arrays = broadcast_arrays(&arrays);
        let ansi = spark_ansi_enabled_from_options(args.config_options.as_ref());
        let session_zone = resolve_session_zone(args.config_options.as_ref())?;
        let zone_error =
            || super::plan_error("make_timestamp timezone expects a STRING".to_string());
        let worked: Vec<ArrayRef> = arrays
            .iter()
            .enumerate()
            .map(|(index, array)| {
                if index < arrays.len().saturating_sub(1) {
                    super::precast_column(array, &DataType::Utf8, zone_error())
                } else {
                    Ok(ArrayRef::clone(array))
                }
            })
            .collect::<Result<_>>()?;
        let width = worked.first().map_or(args.number_rows, Array::len);
        let mut values: Vec<Option<i64>> = Vec::with_capacity(width);
        for row in 0..width {
            let zones = if worked.len() == 3 {
                (
                    resolve_zone(&first_source, worked[0].as_ref(), row)?,
                    resolve_zone(&second_source, worked[1].as_ref(), row)?,
                )
            } else {
                (
                    resolve_zone(&first_source, worked[0].as_ref(), row)?,
                    resolve_zone(&second_source, worked[0].as_ref(), row)?,
                )
            };
            let wall = nullable_wall(&worked[worked.len() - 1], row, session_zone, ansi)?;
            match (zones, wall) {
                ((Some(source), Some(target)), Some(wall)) => {
                    match shift_wall(&wall, source, target, ansi)? {
                        Some(micros) => values.push(Some(micros)),
                        None => values.push(None),
                    }
                }
                _ => values.push(None),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(
            TimestampMicrosecondArray::from(values),
        )))
    }
}

fn shift_zone(array: &dyn Array, row: usize) -> Result<Option<super::ZoneOffset>> {
    super::zone_argument(array, row)
}

fn zone_scalar(args: &[ColumnarValue], index: usize) -> Result<&ColumnarValue> {
    args.get(index)
        .ok_or_else(|| plan_error("'convert_timezone' expects 2 or 3 arguments".to_string()))
}

fn resolve_zone(
    source: &super::ZoneSource,
    array: &dyn Array,
    row: usize,
) -> Result<Option<super::ZoneOffset>> {
    match source {
        super::ZoneSource::Rows => shift_zone(array, row),
        super::ZoneSource::Fixed(zone) => Ok(*zone),
    }
}

fn shift_wall(
    wall: &WallFields,
    source: super::ZoneOffset,
    target: super::ZoneOffset,
    ansi: bool,
) -> Result<Option<i64>> {
    let date = NaiveDate::from_ymd_opt(wall.year, wall.month, wall.day);
    let time = chrono::NaiveTime::from_num_seconds_from_midnight_opt(
        u32::try_from(wall.day_micros.div_euclid(1_000_000)).unwrap_or(0),
        u32::try_from(wall.day_micros.rem_euclid(1_000_000) * 1_000).unwrap_or(0),
    );
    let (Some(date), Some(time)) = (date, time) else {
        if ansi {
            return Err(super::invalid_date_text(wall.month, wall.day));
        }
        return Ok(None);
    };
    let instant = super::wall_to_instant_micros(date.and_time(time), source);
    match instant.and_then(|at| super::instant_to_wall_micros(at, target)) {
        Some(wall) => Ok(Some(wall.and_utc().timestamp_micros())),
        None => {
            if ansi {
                Err(datetime_overflow())
            } else {
                Ok(None)
            }
        }
    }
}

#[derive(Debug)]
struct LocalTimestamp {
    signature: Signature,
}

impl LocalTimestamp {
    fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Volatile),
        }
    }
}

impl PartialEq for LocalTimestamp {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for LocalTimestamp {}

impl Hash for LocalTimestamp {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl ScalarUDFImpl for LocalTimestamp {
    crate::shim_udf_boilerplate!("localtimestamp");

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Timestamp(TimeUnit::Microsecond, None))
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs<'_>,
    ) -> Result<arrow::datatypes::FieldRef> {
        let _ = args;
        Ok(Arc::new(arrow::datatypes::Field::new(
            self.name(),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() {
            Ok(Vec::new())
        } else {
            Err(plan_error(format!(
                "'localtimestamp' expects no arguments, got {}",
                arg_types.len()
            )))
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let zone = resolve_session_zone(args.config_options.as_ref())?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let micros = i64::try_from(now.as_micros()).map_err(|_| {
            DataFusionError::Execution("localtimestamp: system time overflows i64".to_string())
        })?;
        let wall = local_datetime_from_micros(micros, zone).ok_or_else(|| {
            DataFusionError::Execution("localtimestamp: system time out of range".to_string())
        })?;
        Ok(ColumnarValue::Scalar(
            datafusion::common::ScalarValue::TimestampMicrosecond(
                Some(wall.and_utc().timestamp_micros()),
                None,
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn ctx_with(ansi: bool, zone: &str) -> SessionContext {
        let config = crate::ansi::with_spark_ansi_config(SessionConfig::new(), ansi);
        let config = crate::session_time_zone::with_session_time_zone(config, zone);
        let ctx = SessionContext::new_with_config(config);
        crate::register_all(&ctx);
        ctx
    }

    async fn one(ctx: &SessionContext, sql: &str) -> Vec<String> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let mut out = Vec::new();
        for batch in batches {
            let column = batch.column(0);
            for row in 0..batch.num_rows() {
                out.push(
                    datafusion::arrow::util::display::array_value_to_string(column, row).unwrap(),
                );
            }
        }
        out
    }

    fn planned_with(ansi: bool, zone: &str) -> SessionContext {
        let config = crate::ansi::with_spark_ansi_config(SessionConfig::new(), ansi);
        let config = crate::session_time_zone::with_session_time_zone(config, zone);
        let ctx = crate::spark_type_planner::planned_context(config);
        crate::register_all(&ctx);
        for rule in crate::analyzer_rules() {
            ctx.add_analyzer_rule(rule);
        }
        ctx
    }

    async fn float(ctx: &SessionContext, sql: &str) -> f64 {
        let batches = ctx.sql(sql).await.expect(sql).collect().await.expect(sql);
        datafusion::arrow::array::AsArray::as_primitive::<
            datafusion::arrow::datatypes::Float64Type,
        >(batches[0].column(0))
        .value(0)
    }

    #[tokio::test]
    async fn months_between_counts_elapsed_whole_seconds_since_the_local_midnight() {
        for ansi in [true, false] {
            for (zone, sql, want) in [
                (
                    "America/Los_Angeles",
                    "SELECT months_between(TIMESTAMP'2024-11-03 23:00:00', TIMESTAMP'2024-02-29 00:00:00', false)",
                    8.193_548_387_096_774,
                ),
                (
                    "America/Los_Angeles",
                    "SELECT months_between(TIMESTAMP'2024-03-10 23:00:00', TIMESTAMP'2024-02-29 00:00:00', false)",
                    0.416_666_666_666_666_63,
                ),
                (
                    "America/Los_Angeles",
                    "SELECT months_between(TIMESTAMP'2024-03-10 23:00:00', TIMESTAMP'2024-02-29 00:00:00')",
                    0.416_666_67,
                ),
                (
                    "America/Los_Angeles",
                    "SELECT months_between(TIMESTAMP_NTZ'2024-03-10 02:30:00', TIMESTAMP_NTZ'2024-02-29 00:00:00', false)",
                    0.390_456_989_247_311_87,
                ),
                (
                    "America/Los_Angeles",
                    "SELECT months_between(TIMESTAMP_NTZ'2024-11-03 01:30:00', TIMESTAMP_NTZ'2024-02-29 00:00:00', false)",
                    8.163_306_451_612_904,
                ),
                (
                    "America/Los_Angeles",
                    "SELECT months_between(TIMESTAMP'2100-11-07 23:00:00', TIMESTAMP'2100-10-01 00:00:00', false)",
                    1.225_806_451_612_903_2,
                ),
                (
                    "America/Los_Angeles",
                    "SELECT months_between(TIMESTAMP'2100-03-14 23:00:00', TIMESTAMP'2100-02-28 00:00:00', false)",
                    0.577_956_989_247_311_8,
                ),
                (
                    "America/Los_Angeles",
                    "SELECT months_between(TIMESTAMP'2024-03-31 23:59:59', TIMESTAMP'2024-02-29 01:00:00', false)",
                    1.0,
                ),
                (
                    "UTC",
                    "SELECT months_between(TIMESTAMP'2024-01-15 10:00:00.5', TIMESTAMP'2024-02-01 00:00:00.7', false)",
                    -0.534_946_236_559_139_8,
                ),
                (
                    "UTC",
                    "SELECT months_between(TIMESTAMP'1969-12-31 23:59:59.5', TIMESTAMP'1970-01-15 00:00:00', false)",
                    -0.451_613_276_583_034_63,
                ),
                (
                    "UTC",
                    "SELECT months_between('2024-01-01T03:04:05+05:30', '2024-02-15 00:00:00', false)",
                    -1.454_881_645_758_662,
                ),
                (
                    "UTC",
                    "SELECT months_between(DATE'2024-01-10', TIMESTAMP'2024-02-15 12:00:00', false)",
                    -1.177_419_354_838_709_7,
                ),
                (
                    "UTC",
                    "SELECT months_between(TIMESTAMP'2024-03-15 00:00:00', TIMESTAMP'2024-01-14 12:00:00')",
                    2.016_129_03,
                ),
                (
                    "UTC",
                    "SELECT months_between(TIMESTAMP'2024-01-14 12:00:00', TIMESTAMP'2024-03-15 00:00:00')",
                    -2.016_129_03,
                ),
                (
                    "UTC",
                    "SELECT months_between(TIMESTAMP'9999-12-31 23:59:59', TIMESTAMP'0001-01-01 00:00:00', false)",
                    119_987.999_999_626_64,
                ),
                (
                    "UTC",
                    "SELECT months_between(TIMESTAMP'2100-07-10 12:00:00', TIMESTAMP'1900-02-28 06:30:00')",
                    2_404.426_747_31,
                ),
                (
                    "Asia/Kolkata",
                    "SELECT months_between('2024-01-01T03:04:05+05:30', '2024-02-15 00:00:00', false)",
                    -1.447_489_172_640_382_2,
                ),
                (
                    "Asia/Kolkata",
                    "SELECT months_between(TIMESTAMP'1945-10-14 12:00:00', TIMESTAMP'1945-10-20 00:00:00', false)",
                    -0.177_419_354_838_709_7,
                ),
            ] {
                let ctx = planned_with(ansi, zone);
                let got = float(&ctx, sql).await;
                assert_eq!(got.to_bits(), f64::to_bits(want), "{zone}: {sql}: {got}");
            }
        }
    }

    #[tokio::test]
    async fn months_between_last_days_is_whole() {
        let ctx = ctx_with(true, "UTC");
        assert_eq!(
            one(
                &ctx,
                "SELECT months_between(DATE'2024-03-31', DATE'2024-02-29') AS v"
            )
            .await,
            vec!["1.0".to_string()]
        );
    }

    #[tokio::test]
    async fn months_between_garbage_names_cast_input() {
        let ctx = ctx_with(true, "UTC");
        let error = ctx
            .sql("SELECT months_between('garbage', '1996-10-30') AS v")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("[CAST_INVALID_INPUT]"), "{error}");
    }

    #[tokio::test]
    async fn convert_timezone_shifts_wall() {
        let ctx = ctx_with(true, "UTC");
        assert_eq!(
            one(
                &ctx,
                "SELECT convert_timezone('Europe/Brussels', 'America/Los_Angeles',                  TIMESTAMP'2024-03-10 01:30:00') AS v"
            )
            .await,
            vec!["2024-03-09T16:30:00".to_string()]
        );
    }

    #[tokio::test]
    async fn localtimestamp_is_not_null() {
        let ctx = ctx_with(true, "UTC");
        assert_eq!(
            one(&ctx, "SELECT localtimestamp() IS NOT NULL AS v").await,
            vec!["true".to_string()]
        );
    }
}
