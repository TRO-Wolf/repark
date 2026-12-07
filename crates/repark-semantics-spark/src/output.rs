use repark_analyzer::{OutputNames, Shape};
use repark_types::{DecimalValue, Scalar};

pub struct SparkOutputNames;

pub const OUTPUT_CELLS: &[(&str, &str)] = &[
    ("alias", "n.ci.0019"),
    ("column as written", "b.ci.0002"),
    ("path, last written part", "b.ci.0004"),
    ("map value by a dotted name", "n.ci.0014"),
    ("element", "b.ci.0008"),
    ("struct field by key", "n.ci.0016"),
    ("nested path in an element", "n.ci.0018"),
    ("star", "b.ci.0121"),
    ("integer literal", "n.ci.0029"),
    ("decimal literal", "n.ci.0031"),
    ("string literal", "n.ci.0034"),
    ("null literal", "n.ci.0036"),
    ("boolean literal", "n.ci.0037"),
    ("date literal", "n.ci.0038"),
    ("binary literal", "n.ci.0040"),
    ("interval literal", "n.ci.0041"),
];

const PLAIN_EXPONENT: i64 = -6;

fn decimal(value: DecimalValue) -> Option<String> {
    let scale = usize::from(value.data_type().scale());
    let unscaled = value.unscaled();
    let digits = unscaled.unsigned_abs().to_string();
    let adjusted = i64::try_from(digits.len()).ok()? - 1 - i64::try_from(scale).ok()?;
    if adjusted < PLAIN_EXPONENT {
        return None;
    }
    let sign = if unscaled < 0 { "-" } else { "" };
    if scale == 0 {
        return Some(format!("{sign}{digits}"));
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    Some(format!("{sign}{whole}.{fraction}"))
}

fn literal(value: &Scalar) -> Option<String> {
    match value {
        Scalar::Null(_) => Some("NULL".to_string()),
        Scalar::String(text, _) => Some(text.clone()),
        Scalar::Boolean(flag) => Some(flag.to_string()),
        Scalar::Byte(number) => Some(number.to_string()),
        Scalar::Short(number) => Some(number.to_string()),
        Scalar::Integer(number) => Some(number.to_string()),
        Scalar::Long(number) => Some(number.to_string()),
        Scalar::Decimal(number) => decimal(*number),
        Scalar::Date(_)
        | Scalar::Binary(_)
        | Scalar::YearMonthInterval(_)
        | Scalar::DayTimeInterval(_) => Some(value.sql()),
        Scalar::Float(_)
        | Scalar::Double(_)
        | Scalar::Char(_)
        | Scalar::Timestamp(_)
        | Scalar::TimestampNtz(_)
        | Scalar::Time(_)
        | Scalar::CalendarInterval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Struct(_) => None,
    }
}

fn printed(shape: &Shape) -> Option<String> {
    match shape {
        Shape::Alias(name) | Shape::Column(name) | Shape::Expanded(name) => Some(name.clone()),
        Shape::Path(parts) => Some(parts.join(".")),
        Shape::Field { input, key } => Some(format!("{}.{key}", printed(input)?)),
        Shape::Element { input, key } => Some(format!("{}[{}]", printed(input)?, printed(key)?)),
        Shape::Literal(value) => literal(value),
        Shape::Call { .. } => None,
    }
}

impl OutputNames for SparkOutputNames {
    fn name(&self, shape: &Shape) -> Option<String> {
        match shape {
            Shape::Alias(name) | Shape::Column(name) | Shape::Expanded(name) => Some(name.clone()),
            Shape::Path(parts) => parts.last().cloned(),
            Shape::Field { .. }
            | Shape::Element { .. }
            | Shape::Literal(_)
            | Shape::Call { .. } => printed(shape),
        }
    }
}
