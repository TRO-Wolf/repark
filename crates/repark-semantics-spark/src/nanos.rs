use repark_analyzer::{CastForm, Nanos, Operand, Shape, Unsupported};
use repark_error::Error;
use repark_types::DataType;

use crate::relations::not_yet;

pub const NULL_CARRIERS: [&str; 1] = ["coalesce"];

pub(crate) fn cast(
    input: &Operand<'_>,
    to: &DataType,
    form: CastForm,
) -> Option<Result<bool, Error>> {
    if !input.data_type.holds_nanos() && !to.holds_nanos() {
        return None;
    }
    Some(
        match (form, nullable(input.data_type, to, input.nullable)) {
            (CastForm::Cast, Some(nullable)) => Ok(nullable),
            (CastForm::Try, _) => Err(not_yet(&Unsupported::Nanosecond("a TRY_CAST"))),
            (CastForm::Cast, None) => Err(not_yet(&Unsupported::Nanosecond("a cast"))),
        },
    )
}

#[must_use]
pub fn nullable(from: &DataType, to: &DataType, input: bool) -> Option<bool> {
    match to {
        DataType::TimestampNs | DataType::TimestampTzNs => into_nanos(from, to, input),
        DataType::Timestamp => floored(from, input),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Date
        | DataType::TimestampNtz
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => None,
    }
}

fn into_nanos(from: &DataType, to: &DataType, input: bool) -> Option<bool> {
    match from {
        DataType::Null => Some(input),
        DataType::TimestampNs | DataType::TimestampTzNs => Some(input || from != to),
        DataType::String(_) | DataType::Timestamp | DataType::TimestampNtz | DataType::Date => {
            Some(true)
        }
        DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => None,
    }
}

fn floored(from: &DataType, input: bool) -> Option<bool> {
    match from {
        DataType::TimestampNs | DataType::TimestampTzNs => Some(input),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => None,
    }
}

#[must_use]
pub fn refused(site: &Nanos<'_>) -> Option<&'static str> {
    match site {
        Nanos::Read | Nanos::Literal => None,
        Nanos::Cast {
            from,
            to,
            implicit: false,
        } => nullable(from, to, true).is_none().then_some("a cast"),
        Nanos::Cast {
            from,
            to,
            implicit: true,
        } => (!(matches!(from, DataType::Null) && to.is_nanos())).then_some("a coercion"),
        Nanos::Call {
            function,
            arguments,
            result,
        } => (!(NULL_CARRIERS.contains(&function.name())
            && result.is_nanos()
            && arguments.iter().all(|argument| argument == result)))
        .then_some("a function"),
        Nanos::Case { arguments, result } => (!(result.is_nanos()
            && arguments
                .iter()
                .all(|argument| argument == result || !argument.holds_nanos())))
        .then_some("a CASE"),
        Nanos::Kind(what) => Some(what),
    }
}

#[must_use]
pub fn unnamed(shape: &Shape) -> Option<&'static str> {
    match shape {
        Shape::Alias(_) | Shape::Column(_) | Shape::Expanded(_) | Shape::Path(_) => None,
        Shape::Cast { .. } => Some("the output name of a cast"),
        Shape::Call { .. } => Some("the output name of a function"),
        Shape::Outer(_)
        | Shape::Field { .. }
        | Shape::Element { .. }
        | Shape::Literal(_)
        | Shape::Filtered { .. }
        | Shape::WithinGroup { .. }
        | Shape::Case { .. }
        | Shape::Collate { .. }
        | Shape::Subquery(_)
        | Shape::Lambda { .. }
        | Shape::Variable => Some("the output name of an expression"),
    }
}

#[cfg(test)]
mod tests;
