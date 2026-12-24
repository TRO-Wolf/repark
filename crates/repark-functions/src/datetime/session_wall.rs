use std::str::FromStr;
use std::sync::Arc;

use arrow::array::temporal_conversions::{
    timestamp_ms_to_datetime, timestamp_ns_to_datetime, timestamp_s_to_datetime,
    timestamp_us_to_datetime,
};
use arrow::array::timezone::Tz;
use arrow::array::{ArrayRef, AsArray, Int32Array, TimestampMicrosecondArray};
use arrow::compute::{DatePart, cast, date_part};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Int32Type, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use chrono::{
    DateTime, Datelike, FixedOffset, MappedLocalTime, NaiveDateTime, TimeDelta, Timelike,
};
use datafusion::common::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use repark_common::zone_horizon::{self, offsets_at_wall, wall_at_instant, zoned_at_instant};

use crate::ansi::spark_ansi_enabled_from_options;
use crate::session_time_zone::session_time_zone_from_options;
use crate::spark_string_timestamp::{StringCastFailure, cast_strings_to_ltz, is_string_type};

pub(crate) fn extraction_time_zone(options: &ConfigOptions) -> Result<Tz> {
    let zone = session_time_zone_from_options(options);
    Tz::from_str(zone).map_err(|error| {
        DataFusionError::Execution(format!(
            "session timezone {zone:?} could not be resolved at query time ({error})"
        ))
    })
}

pub(super) fn local_source(
    array: &ArrayRef,
    zone: Tz,
    options: &ConfigOptions,
) -> Result<(ArrayRef, super::LocalSource)> {
    Ok(match array.data_type() {
        DataType::Timestamp(_, Some(_)) => (Arc::clone(array), super::LocalSource::Instant),
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            let walls = array.as_primitive::<TimestampMicrosecondType>();
            let instants: TimestampMicrosecondArray =
                walls.unary_opt(|wall| localize_wall_micros_in_zone(wall, zone));
            (
                Arc::new(instants.with_timezone("UTC")),
                super::LocalSource::Instant,
            )
        }
        DataType::Timestamp(_, None) => (Arc::clone(array), super::LocalSource::NaiveTimestamp),
        data_type if is_string_type(data_type) => {
            let failure = if spark_ansi_enabled_from_options(options) {
                StringCastFailure::Raise
            } else {
                StringCastFailure::Null
            };
            let instants = cast_strings_to_ltz(array, zone, failure)?;
            (instants, super::LocalSource::Instant)
        }
        _ => (Arc::clone(array), super::LocalSource::ZoneFree),
    })
}

pub(crate) fn is_instant(arg: &DataType) -> bool {
    matches!(arg, DataType::Timestamp(_, Some(_)))
}

pub(crate) fn unpack_dictionary(array: &ArrayRef) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Dictionary(_, value_type) => Ok(cast(array.as_ref(), value_type.as_ref())?),
        _ => Ok(Arc::clone(array)),
    }
}

pub(crate) fn resolve_instant_in_zone(array: &ArrayRef, zone: &str) -> Result<ArrayRef> {
    let DataType::Timestamp(unit, Some(current)) = array.data_type() else {
        return Ok(Arc::clone(array));
    };
    if current.as_ref() == zone {
        return Ok(Arc::clone(array));
    }
    Ok(cast(
        array.as_ref(),
        &DataType::Timestamp(*unit, Some(zone.into())),
    )?)
}

pub(crate) fn extract_calendar_part(
    array: &ArrayRef,
    options: &ConfigOptions,
    part: DatePart,
    shift: i32,
) -> Result<ArrayRef> {
    let unpacked = unpack_dictionary(array)?;
    if matches!(unpacked.data_type(), DataType::Null) {
        return Ok(Arc::new(Int32Array::new_null(unpacked.len())));
    }
    if is_instant(unpacked.data_type()) && !within_the_tables(&unpacked) {
        let zone = extraction_time_zone(options)?;
        return instant_part(&unpacked, zone, part, shift);
    }
    let zone = session_time_zone_from_options(options);
    let resolved = resolve_instant_in_zone(&unpacked, zone)?;
    let extracted = date_part(resolved.as_ref(), part)?;
    let extracted = if extracted.data_type() == &DataType::Int32 {
        extracted
    } else {
        cast(extracted.as_ref(), &DataType::Int32)?
    };
    if shift == 0 {
        Ok(extracted)
    } else {
        let shifted = extracted
            .as_primitive::<Int32Type>()
            .unary::<_, Int32Type>(|value| value + shift);
        Ok(Arc::new(shifted))
    }
}

pub(crate) fn datetime_from_micros(micros: i64) -> Option<NaiveDateTime> {
    DateTime::from_timestamp_micros(micros).map(|instant| instant.naive_utc())
}

pub(crate) fn localize_wall_micros_in_zone(wall_micros: i64, zone: Tz) -> Option<i64> {
    datetime_from_micros(wall_micros)
        .and_then(|naive| micros_from_local_datetime(naive, zone, None))
}

pub(crate) fn local_datetime_from_micros(micros: i64, zone: Tz) -> Option<NaiveDateTime> {
    DateTime::from_timestamp_micros(micros)
        .and_then(|instant| wall_at_instant(&zone, &instant.naive_utc()))
}

pub(crate) fn offset_at_instant(micros: i64, zone: Tz) -> Option<FixedOffset> {
    DateTime::from_timestamp_micros(micros)
        .map(|instant| zone_horizon::offset_at_instant(&zone, &instant.naive_utc()))
}

const GAP_LOOKBACK_HOURS: i64 = 26;

fn offset_before_gap(local: NaiveDateTime, zone: Tz) -> Option<FixedOffset> {
    let probe = local.checked_sub_signed(TimeDelta::try_hours(GAP_LOOKBACK_HOURS)?)?;
    Some(zone_horizon::offset_at_instant(&zone, &probe))
}

pub(crate) fn micros_from_local_datetime(
    local: NaiveDateTime,
    zone: Tz,
    preferred: Option<FixedOffset>,
) -> Option<i64> {
    let offset = match offsets_at_wall(&zone, &local) {
        MappedLocalTime::Single(single) => single,
        MappedLocalTime::Ambiguous(earliest, latest) => match preferred {
            Some(source) if source == earliest || source == latest => source,
            _ => earliest,
        },
        MappedLocalTime::None => offset_before_gap(local, zone)?,
    };
    let utc =
        local.checked_sub_signed(TimeDelta::try_seconds(i64::from(offset.local_minus_utc()))?)?;
    Some(utc.and_utc().timestamp_micros())
}

fn wall_parts<T: ArrowTimestampType>(
    instants: &ArrayRef,
    zone: Tz,
    decode: fn(i64) -> Option<NaiveDateTime>,
    read: impl Fn(&DateTime<FixedOffset>) -> i32,
) -> ArrayRef {
    let parts: Int32Array = instants
        .as_primitive::<T>()
        .unary_opt(|ticks| decode(ticks).map(|utc| read(&zoned_at_instant(&zone, &utc))));
    Arc::new(parts)
}

fn wall_parts_of(
    instants: &ArrayRef,
    zone: Tz,
    read: impl Fn(&DateTime<FixedOffset>) -> i32,
) -> Result<ArrayRef> {
    match instants.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => Ok(wall_parts::<TimestampSecondType>(
            instants,
            zone,
            timestamp_s_to_datetime,
            read,
        )),
        DataType::Timestamp(TimeUnit::Millisecond, _) => Ok(
            wall_parts::<TimestampMillisecondType>(instants, zone, timestamp_ms_to_datetime, read),
        ),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(
            wall_parts::<TimestampMicrosecondType>(instants, zone, timestamp_us_to_datetime, read),
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(wall_parts::<TimestampNanosecondType>(
            instants,
            zone,
            timestamp_ns_to_datetime,
            read,
        )),
        other => Err(DataFusionError::Internal(format!(
            "a session-zone calendar field needs a timestamp, got {other}"
        ))),
    }
}

fn every_tick_is_tabulated<T: ArrowTimestampType>(instants: &ArrayRef, per_second: i64) -> bool {
    let tabulated = zone_horizon::tabulated_utc_seconds();
    let first = tabulated.start.saturating_mul(per_second);
    let width = tabulated
        .end
        .saturating_mul(per_second)
        .wrapping_sub(first)
        .cast_unsigned();
    !instants
        .as_primitive::<T>()
        .values()
        .iter()
        .fold(false, |outside, ticks| {
            outside | (ticks.wrapping_sub(first).cast_unsigned() >= width)
        })
}

pub(crate) fn within_the_tables(instants: &ArrayRef) -> bool {
    match instants.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            every_tick_is_tabulated::<TimestampSecondType>(instants, 1)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            every_tick_is_tabulated::<TimestampMillisecondType>(instants, 1_000)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            every_tick_is_tabulated::<TimestampMicrosecondType>(instants, 1_000_000)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            every_tick_is_tabulated::<TimestampNanosecondType>(instants, 1_000_000_000)
        }
        _ => true,
    }
}

pub(crate) fn instant_part(
    instants: &ArrayRef,
    zone: Tz,
    part: DatePart,
    shift: i32,
) -> Result<ArrayRef> {
    let signed = |field: u32| field.cast_signed() + shift;
    match part {
        DatePart::Year => wall_parts_of(instants, zone, |wall| wall.year() + shift),
        DatePart::YearISO => wall_parts_of(instants, zone, |wall| wall.iso_week().year() + shift),
        DatePart::Quarter => wall_parts_of(instants, zone, |wall| signed(wall.month0() / 3 + 1)),
        DatePart::Month => wall_parts_of(instants, zone, |wall| signed(wall.month())),
        DatePart::WeekISO => wall_parts_of(instants, zone, |wall| signed(wall.iso_week().week())),
        DatePart::Day => wall_parts_of(instants, zone, |wall| signed(wall.day())),
        DatePart::DayOfYear => wall_parts_of(instants, zone, |wall| signed(wall.ordinal())),
        DatePart::DayOfWeekSunday0 => wall_parts_of(instants, zone, |wall| {
            signed(wall.weekday().num_days_from_sunday())
        }),
        DatePart::DayOfWeekMonday0 => wall_parts_of(instants, zone, |wall| {
            signed(wall.weekday().num_days_from_monday())
        }),
        DatePart::Hour => wall_parts_of(instants, zone, |wall| signed(wall.hour())),
        DatePart::Minute => wall_parts_of(instants, zone, |wall| signed(wall.minute())),
        DatePart::Second => wall_parts_of(instants, zone, |wall| signed(wall.second())),
        other => Err(DataFusionError::Internal(format!(
            "the calendar field {other} has no session-zone reader"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::TimestampMicrosecondType;
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn context(ansi: bool, zone: &str) -> SessionContext {
        let config = crate::ansi::with_spark_ansi_config(SessionConfig::new(), ansi);
        let config = crate::session_time_zone::with_session_time_zone(config, zone);
        let ctx = crate::spark_type_planner::planned_context(config);
        crate::register_all(&ctx);
        for rule in crate::analyzer_rules() {
            ctx.add_analyzer_rule(rule);
        }
        ctx
    }

    async fn run(
        ctx: &SessionContext,
        sql: &str,
    ) -> datafusion::common::Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
        ctx.sql(sql).await?.collect().await
    }

    async fn text(ctx: &SessionContext, sql: &str) -> Option<String> {
        let batches = run(ctx, sql).await.expect(sql);
        let column = batches[0].column(0);
        let strings =
            datafusion::arrow::compute::cast(column, &datafusion::arrow::datatypes::DataType::Utf8)
                .expect(sql);
        let strings = strings.as_string::<i32>();
        (!strings.is_null(0)).then(|| strings.value(0).to_string())
    }

    async fn instant(ctx: &SessionContext, sql: &str) -> i64 {
        let batches = run(ctx, sql).await.expect(sql);
        batches[0]
            .column(0)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0)
    }

    #[tokio::test]
    async fn a_string_formats_as_a_timestamp_read_in_the_session_zone() {
        let cases = [
            (
                "UTC",
                [
                    "2023-12-31 21:34",
                    "2024-01-01 03:04",
                    "2024-01-01 03:04",
                    "2024-01-01 00:00",
                ],
            ),
            (
                "America/Los_Angeles",
                [
                    "2023-12-31 13:34",
                    "2023-12-31 19:04",
                    "2024-01-01 03:04",
                    "2024-01-01 00:00",
                ],
            ),
            (
                "Asia/Kolkata",
                [
                    "2024-01-01 03:04",
                    "2024-01-01 08:34",
                    "2024-01-01 03:04",
                    "2024-01-01 00:00",
                ],
            ),
        ];
        let inputs = [
            "2024-01-01T03:04:05.123456+05:30",
            "2024-01-01T03:04:05Z",
            "2024-01-01 03:04",
            " 2024-01-01 ",
        ];
        for ansi in [true, false] {
            for (zone, wants) in cases {
                let ctx = context(ansi, zone);
                for (input, want) in inputs.iter().zip(wants) {
                    let sql = format!("SELECT date_format('{input}', 'yyyy-MM-dd HH:mm') AS v");
                    assert_eq!(
                        text(&ctx, &sql).await.as_deref(),
                        Some(want),
                        "{zone}: {sql}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn a_string_truncates_as_a_timestamp_read_in_the_session_zone() {
        let inputs = [
            "2024-01-01T03:04:05.123456+05:30",
            "1969-12-31 23:59:59.123456",
            "2024-03-10 02:30:00.123456",
            "2024-11-03 01:30:00",
        ];
        let cases = [
            (
                "UTC",
                [
                    1_703_980_800_000_000_i64,
                    -86_400_000_000,
                    1_710_028_800_000_000,
                    1_730_592_000_000_000,
                ],
            ),
            (
                "America/Los_Angeles",
                [
                    1_704_009_600_000_000,
                    -57_600_000_000,
                    1_710_057_600_000_000,
                    1_730_617_200_000_000,
                ],
            ),
            (
                "Asia/Kolkata",
                [
                    1_704_047_400_000_000,
                    -106_200_000_000,
                    1_710_009_000_000_000,
                    1_730_572_200_000_000,
                ],
            ),
        ];
        for ansi in [true, false] {
            for (zone, wants) in cases {
                let ctx = context(ansi, zone);
                for (input, want) in inputs.iter().zip(wants) {
                    let sql = format!("SELECT date_trunc('DAY', '{input}') AS v");
                    assert_eq!(instant(&ctx, &sql).await, want, "{zone}: {sql}");
                }
            }
        }
    }

    #[tokio::test]
    async fn a_malformed_string_raises_under_ansi_and_is_null_without() {
        let sql = "SELECT date_format('not-a-date', 'yyyy-MM-dd HH:mm') AS v";
        let error = run(&context(true, "America/Los_Angeles"), sql)
            .await
            .expect_err(sql)
            .to_string();
        assert!(error.contains("[CAST_INVALID_INPUT]"), "{error}");
        assert!(error.contains("cannot be cast to \"TIMESTAMP\""), "{error}");
        assert_eq!(
            text(&context(false, "America/Los_Angeles"), sql).await,
            None
        );
    }

    #[tokio::test]
    async fn optional_sections_print_their_contents_and_a_stray_close_raises() {
        for ansi in [true, false] {
            let utc = context(ansi, "UTC");
            let los_angeles = context(ansi, "America/Los_Angeles");
            let cases = [
                (
                    &utc,
                    "SELECT date_format(timestamp_micros(1704078245000000), 'yyyy-MM-dd[ HH:mm]') AS v",
                    "2024-01-01 03:04",
                ),
                (
                    &utc,
                    "SELECT date_format(timestamp_micros(0), 'yyyy-MM-dd[ HH:mm]') AS v",
                    "1970-01-01 00:00",
                ),
                (
                    &los_angeles,
                    "SELECT date_format('2024-03-10 02:30:00.123456', 'yyyy-MM-dd[ HH:mm]') AS v",
                    "2024-03-10 03:30",
                ),
            ];
            for (ctx, sql, want) in cases {
                assert_eq!(text(ctx, sql).await.as_deref(), Some(want), "{sql}");
            }
            let sql = "SELECT date_format(timestamp_micros(0), 'yyyy-MM-dd]') AS v";
            let error = run(&utc, sql).await.expect_err(sql).to_string();
            assert!(
                error.contains("Fail to recognize 'yyyy-MM-dd]' pattern in the DateTimeFormatter."),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn a_timestamp_ntz_formats_as_its_session_zone_instant() {
        let cases = [
            ("2024-03-10 02:30:00.123456", "2024-03-10 03:30"),
            ("2024-11-03 01:30:00", "2024-11-03 01:30"),
        ];
        for ansi in [true, false] {
            let ctx = context(ansi, "America/Los_Angeles");
            for (input, want) in cases {
                let sql = format!(
                    "SELECT date_format(CAST('{input}' AS TIMESTAMP_NTZ), 'yyyy-MM-dd HH:mm') AS v"
                );
                assert_eq!(text(&ctx, &sql).await.as_deref(), Some(want), "{sql}");
            }
        }
    }
}
