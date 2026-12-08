use repark_types::Scalar;

use crate::cells::Written_;

fn interval(part: &str) -> Option<Written_> {
    use repark_types::{
        DayTimeField, DayTimeRange, DayTimeValue, YearMonthField, YearMonthRange, YearMonthValue,
    };
    let body = part.strip_prefix("INTERVAL ")?;
    let (amount, unit) = body.rsplit_once(' ')?;
    let count: i64 = amount.trim_matches('\'').parse().ok()?;
    let shown = format!("INTERVAL '{count}' {unit}");
    let day_time = |field: DayTimeField, micros: i64| {
        let range = DayTimeRange::new(field, field).ok()?;
        let value = DayTimeValue::new(count.checked_mul(micros)?, range).ok()?;
        Some(Written_::Value(
            Scalar::DayTimeInterval(value),
            shown.clone(),
        ))
    };
    match unit {
        "DAY" => day_time(DayTimeField::Day, 86_400_000_000),
        "HOUR" => day_time(DayTimeField::Hour, 3_600_000_000),
        "MINUTE" => day_time(DayTimeField::Minute, 60_000_000),
        "SECOND" => day_time(DayTimeField::Second, 1_000_000),
        "MONTH" | "YEAR" => {
            let field = if unit == "MONTH" {
                YearMonthField::Month
            } else {
                YearMonthField::Year
            };
            let months = if unit == "MONTH" {
                count
            } else {
                count.checked_mul(12)?
            };
            let range = YearMonthRange::new(field, field).ok()?;
            let value = YearMonthValue::new(i32::try_from(months).ok()?, range).ok()?;
            Some(Written_::Value(Scalar::YearMonthInterval(value), shown))
        }
        _ => None,
    }
}

fn dated(part: &str) -> Option<Written_> {
    let squeezed = part.replacen(' ', "", 1);
    if let Some(text) = squeezed.strip_prefix("DATE'") {
        return Some(Written_::Value(Scalar::Date(0), format!("DATE '{text}")));
    }
    if let Some(text) = squeezed.strip_prefix("TIMESTAMP'") {
        return Some(Written_::Value(
            Scalar::Timestamp(0),
            format!("TIMESTAMP '{text}"),
        ));
    }
    None
}

pub fn number(part: &str) -> Option<Written_> {
    if part.starts_with("INTERVAL ") {
        return interval(part);
    }
    if part.starts_with("DATE") || part.starts_with("TIMESTAMP") {
        return dated(part);
    }
    if let Some(byte) = part.strip_suffix('Y').and_then(|n| n.parse::<i8>().ok()) {
        return Some(Written_::Value(Scalar::Byte(byte), byte.to_string()));
    }
    if let Some(short) = part.strip_suffix('S').and_then(|n| n.parse::<i16>().ok()) {
        return Some(Written_::Value(Scalar::Short(short), short.to_string()));
    }
    if let Some(long) = part.strip_suffix('L').and_then(|n| n.parse::<i64>().ok()) {
        return Some(Written_::Value(Scalar::Long(long), long.to_string()));
    }
    if let Some(double) = part.strip_suffix('D').and_then(|n| n.parse::<f64>().ok()) {
        return Some(Written_::Value(
            Scalar::Double(double),
            crate::printing::java_double(double),
        ));
    }
    if let Some(text) = part.strip_suffix("BD") {
        return number(text);
    }
    let (whole, fraction) = part.split_once('.')?;
    let digits = format!("{whole}{fraction}");
    let unscaled: i128 = digits.parse().ok()?;
    let precision = u32::try_from(
        digits
            .trim_start_matches('0')
            .len()
            .max(fraction.len())
            .max(1),
    )
    .ok()?;
    let scale = u32::try_from(fraction.len()).ok()?;
    let data_type = repark_types::DecimalType::new(precision, scale).ok()?;
    let value = repark_types::DecimalValue::new(unscaled, data_type).ok()?;
    Some(Written_::Value(Scalar::Decimal(value), part.to_string()))
}
