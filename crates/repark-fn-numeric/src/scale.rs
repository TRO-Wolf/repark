use repark_error::Condition;
use repark_function_api::{Argument, Fill, Refusal};
use repark_types::{DataType, Scalar};

use crate::rules::internal;

fn overflow(value: String, source: &str) -> Refusal {
    Refusal::new(
        Condition::CastOverflow,
        vec![
            ("value", Fill::Text(value)),
            ("sourceType", Fill::Text(format!("\"{source}\""))),
            ("targetType", Fill::Text("\"INT\"".to_string())),
            (
                "ansiConfig",
                Fill::Text("\"spark.sql.ansi.enabled\"".to_string()),
            ),
        ],
    )
}

fn malformed(text: &str) -> Refusal {
    Refusal::new(
        Condition::CastInvalidInput,
        vec![
            ("expression", Fill::Text(format!("'{text}'"))),
            ("sourceType", Fill::Text("\"STRING\"".to_string())),
            ("targetType", Fill::Text("\"INT\"".to_string())),
            (
                "ansiConfig",
                Fill::Text("\"spark.sql.ansi.enabled\"".to_string()),
            ),
        ],
    )
}

fn not_yet(what: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(what.to_string())),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

fn java_double(value: f64) -> String {
    let magnitude = value.abs();
    if magnitude != 0.0 && !(1e-3..1e7).contains(&magnitude) {
        let text = format!("{value:e}");
        let (mantissa, exponent) = text.split_once('e').unwrap_or((&text, "0"));
        let mantissa = if mantissa.contains('.') {
            mantissa.to_string()
        } else {
            format!("{mantissa}.0")
        };
        return format!("{mantissa}E{exponent}");
    }
    format!("{value:?}")
}

fn from_double(value: f64, ansi: bool, source: &str, shown: String) -> Result<i32, Refusal> {
    let fits = value.floor() <= f64::from(i32::MAX) && value.ceil() >= f64::from(i32::MIN);
    if ansi && !fits {
        return Err(overflow(shown, source));
    }
    Ok(truncated(value))
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "Spark's cast of a fractional value to INT truncates toward zero and saturates"
)]
fn truncated(value: f64) -> i32 {
    value as i32
}

fn low_bits(value: i64) -> i32 {
    let low = u32::try_from(value & 0xFFFF_FFFF).unwrap_or(0);
    i32::from_ne_bytes(low.to_ne_bytes())
}

fn from_text(text: &str, ansi: bool) -> Result<i32, Refusal> {
    let trimmed = text.trim_matches(|c: char| c <= ' ');
    let (whole, fraction) = trimmed.split_once('.').unwrap_or((trimmed, ""));
    let digits = whole.strip_prefix(['+', '-']).unwrap_or(whole);
    let plain = !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && fraction.bytes().all(|b| b.is_ascii_digit());
    if ansi {
        if !plain || trimmed.contains('.') {
            return Err(malformed(text));
        }
        return whole.parse::<i32>().map_err(|_| malformed(text));
    }
    if !plain {
        return Ok(0);
    }
    Ok(whole.parse::<i32>().unwrap_or(0))
}

pub(crate) fn read_scale(argument: &Argument, ansi: bool) -> Result<i32, Refusal> {
    let Some(value) = &argument.value else {
        return Err(not_yet("a scale that is foldable but not a literal"));
    };
    match value {
        Scalar::Null(_) => Ok(0),
        Scalar::Byte(v) => Ok(i32::from(*v)),
        Scalar::Short(v) => Ok(i32::from(*v)),
        Scalar::Integer(v) => Ok(*v),
        Scalar::Long(v) => match i32::try_from(*v) {
            Ok(fits) => Ok(fits),
            Err(_) if ansi => Err(overflow(format!("{v}L"), "BIGINT")),
            Err(_) => Ok(low_bits(*v)),
        },
        Scalar::Double(v) => from_double(*v, ansi, "DOUBLE", format!("{}D", java_double(*v))),
        Scalar::Float(v) => from_double(
            f64::from(*v),
            ansi,
            "FLOAT",
            format!("{}F", java_double(f64::from(*v))),
        ),
        Scalar::Decimal(v) => {
            let scale = u32::from(v.data_type().scale());
            let whole = v.unscaled() / 10_i128.pow(scale);
            match i32::try_from(whole) {
                Ok(fits) => Ok(fits),
                Err(_) if ansi => Err(overflow(
                    format!("{}BD", decimal_text(v.unscaled(), scale)),
                    &DataType::Decimal(v.data_type()).sql(),
                )),
                Err(_) => Err(not_yet(
                    "a rounding scale written as a decimal outside the INT range",
                )),
            }
        }
        Scalar::String(text, _) => from_text(text, ansi),
        Scalar::Boolean(_)
        | Scalar::Char(_)
        | Scalar::Binary(_)
        | Scalar::Date(_)
        | Scalar::Timestamp(_)
        | Scalar::TimestampNtz(_)
        | Scalar::Time(_)
        | Scalar::CalendarInterval(_)
        | Scalar::YearMonthInterval(_)
        | Scalar::DayTimeInterval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Struct(_) => Err(not_yet(
            "a rounding scale of a type Spark's cast to INT does not take",
        )),
    }
}

fn decimal_text(unscaled: i128, scale: u32) -> String {
    let digits = unscaled.unsigned_abs().to_string();
    let sign = if unscaled < 0 { "-" } else { "" };
    let width = usize::try_from(scale).unwrap_or(0);
    if width == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{digits:0>width$}", width = width + 1);
    let (whole, fraction) = padded.split_at(padded.len() - width);
    format!("{sign}{whole}.{fraction}")
}

pub(crate) fn rounded(data_type: &DataType, scale: i32) -> Result<DataType, Refusal> {
    let DataType::Decimal(decimal) = data_type else {
        return Ok(data_type.clone());
    };
    let (p, s) = (i32::from(decimal.precision()), i32::from(decimal.scale()));
    let integral = p - s + 1;
    let (precision, new_scale) = if scale < 0 {
        (
            integral.max(scale.wrapping_neg().wrapping_add(1)).min(38),
            0,
        )
    } else {
        let new_scale = s.min(scale);
        ((integral + new_scale).min(38), new_scale)
    };
    let precision = u32::try_from(precision).map_err(|_| internal("a rounded precision"))?;
    let new_scale = u32::try_from(new_scale).map_err(|_| internal("a rounded scale"))?;
    DataType::decimal(precision, new_scale)
        .map_err(|_| internal("a rounded decimal left the decimal range"))
}
