use repark_analyzer::{CastForm, Nanos, Operand, Shape, Unsupported};
use repark_error::Error;
use repark_types::{DataType, Scalar};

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
    match (from, to) {
        (DataType::Null, DataType::TimestampNs | DataType::TimestampTzNs) => Some(input),
        (DataType::TimestampNs, DataType::TimestampNs)
        | (DataType::TimestampTzNs, DataType::TimestampTzNs)
        | (DataType::TimestampNs | DataType::TimestampTzNs, DataType::Timestamp) => Some(input),
        (
            DataType::String(_)
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Date
            | DataType::TimestampTzNs,
            DataType::TimestampNs,
        )
        | (
            DataType::String(_)
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Date
            | DataType::TimestampNs,
            DataType::TimestampTzNs,
        ) => Some(true),
        _ => None,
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
pub fn named(shape: &Shape) -> bool {
    match shape {
        Shape::Alias(_) | Shape::Column(_) | Shape::Expanded(_) | Shape::Path(_) => true,
        Shape::Cast { input, .. } => plain(input),
        Shape::Call {
            function,
            arguments,
            ..
        } => {
            NULL_CARRIERS.contains(&function.name())
                && arguments.iter().all(|argument| {
                    plain(argument) || matches!(argument, Shape::Literal(Scalar::Null(_)))
                })
        }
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
        | Shape::Variable => false,
    }
}

fn plain(shape: &Shape) -> bool {
    matches!(shape, Shape::Column(_) | Shape::Path(_) | Shape::Alias(_))
}

#[cfg(test)]
mod tests;
