use repark_error::Condition;
use repark_types::DayTimeField;

use super::{Calendar, Failure, MICROS_PER_HOUR, MICROS_PER_MINUTE, MICROS_PER_SECOND, ranged};

struct Groups<'a> {
    negative: bool,
    day: Option<&'a str>,
    hour: Option<&'a str>,
    first: &'a str,
    second: &'a str,
    fraction: Option<&'a str>,
}

fn numeric(part: &str) -> bool {
    !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit())
}

fn groups(text: &str) -> Option<Groups<'_>> {
    let (negative, body) = match text.as_bytes().first() {
        Some(b'-') => (true, text.get(1..)?),
        Some(b'+' | b'|') => (false, text.get(1..)?),
        Some(_) | None => (false, text),
    };
    let (day, clock) = match body.split_once(' ') {
        Some((day, clock)) if numeric(day) => (Some(day), clock),
        Some(_) => return None,
        None => (None, body),
    };
    let (clock, fraction) = match clock.split_once('.') {
        Some((clock, fraction)) if numeric(fraction) => (clock, Some(fraction)),
        Some(_) => return None,
        None => (clock, None),
    };
    let pieces: Vec<&str> = clock.split(':').collect();
    if !pieces.iter().all(|piece| numeric(piece)) {
        return None;
    }
    let (hour, first, second) = match pieces.as_slice() {
        [hour, first, second] => (Some(*hour), *first, *second),
        [first, second] => (None, *first, *second),
        _ => return None,
    };
    Some(Groups {
        negative,
        day,
        hour,
        first,
        second,
        fraction,
    })
}

fn optional(name: &str, text: Option<&str>, high: i64) -> Result<i64, Failure> {
    text.map_or(Ok(0), |text| ranged(name, text, 0, high))
}

fn fields(found: &Groups<'_>, low: DayTimeField) -> Result<(i64, i64, i64), Failure> {
    if found.hour.is_some() || low == DayTimeField::Minute {
        Ok((
            optional("hour", found.hour, 23)?,
            ranged("minute", found.first, 0, 59)?,
            ranged("second", found.second, 0, 59)?,
        ))
    } else if found.fraction.is_some() {
        Ok((
            0,
            ranged("minute", found.first, 0, 59)?,
            ranged("second", found.second, 0, 59)?,
        ))
    } else {
        Ok((
            ranged("hour", found.first, 0, 23)?,
            ranged("second", found.second, 0, 59)?,
            0,
        ))
    }
}

fn nanos(fraction: Option<&str>) -> Result<i64, Failure> {
    let Some(fraction) = fraction else {
        return Ok(0);
    };
    let aligned = if fraction.len() < 9 {
        format!("{fraction:0<9}")
    } else {
        fraction.to_string()
    };
    Ok(ranged("nanosecond", &aligned, 0, 999_999_999)? / 1000)
}

fn read(found: &Groups<'_>, low: DayTimeField, high: DayTimeField) -> Result<Calendar, Failure> {
    let days = optional("day", found.day, i64::from(i32::MAX))?;
    let (hours, minutes, seconds) = fields(found, low)?;
    let fraction = nanos(found.fraction)?;
    let (minutes, seconds, fraction) = match high {
        DayTimeField::Hour => (0, 0, 0),
        DayTimeField::Minute => (minutes, 0, 0),
        DayTimeField::Second | DayTimeField::Day => (minutes, seconds, fraction),
    };
    let micros = fraction
        + hours * MICROS_PER_HOUR
        + minutes * MICROS_PER_MINUTE
        + seconds * MICROS_PER_SECOND;
    let sign = if found.negative { -1 } else { 1 };
    Ok(Calendar {
        months: 0,
        days: i32::try_from(sign * days).unwrap_or_default(),
        micros: sign * micros,
    })
}

pub(super) fn day_time(
    input: &str,
    low: DayTimeField,
    high: DayTimeField,
) -> Result<Calendar, Failure> {
    if input.trim_matches(|c: char| c <= ' ') != input {
        return Err(Failure::Spark(
            Condition::InternalError,
            vec![(
                "message",
                "assertion failed: the pre-3.0 day-time reader takes no text with spaces around it"
                    .to_string(),
            )],
        ));
    }
    let Some(found) = groups(input) else {
        return Err(Failure::Plain(format!(
            "requirement failed: Interval string must match day-time format of 'd h:m:s.n': {input}, set spark.sql.legacy.fromDayTimeString.enabled to true to restore the behavior before Spark 3.0."
        )));
    };
    read(&found, low, high).map_err(|failure| match failure {
        Failure::Plain(message) => Failure::Spark(
            Condition::InvalidIntervalFormatDayTimeParsing,
            vec![("input", input.to_string()), ("msg", message)],
        ),
        Failure::Spark(condition, parameters) => Failure::Spark(condition, parameters),
    })
}
