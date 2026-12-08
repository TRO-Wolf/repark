use repark_error::{Condition, Error};

pub const MAX_NESTING: usize = 16_384;

pub(crate) fn refuse(condition: Condition, parameters: &[(&str, String)]) -> Error {
    Error::new(
        condition,
        parameters
            .iter()
            .map(|(name, value)| (*name, value.clone())),
    )
    .unwrap_or_else(Error::from)
}

pub(crate) fn too_deep() -> Error {
    refuse(
        Condition::ReparkTypeNestingTooDeep,
        &[("limit", MAX_NESTING.to_string())],
    )
}

pub(crate) fn integer_out_of_range(value: &str) -> Error {
    refuse(
        Condition::ReparkTypeIntegerOutOfRange,
        &[("value", value.to_string())],
    )
}

pub(crate) fn out_of_range(type_sql: &str, value: &dyn std::fmt::Display) -> Error {
    refuse(
        Condition::ReparkScalarOutOfRange,
        &[("value", value.to_string()), ("type", type_sql.to_string())],
    )
}

pub(crate) fn mismatch(expected: &str, found: &str) -> Error {
    refuse(
        Condition::ReparkScalarTypeMismatch,
        &[
            ("found", found.to_string()),
            ("expected", expected.to_string()),
        ],
    )
}

pub(crate) fn text_too_long(type_sql: &str, bytes: usize) -> Error {
    refuse(
        Condition::ReparkScalarTextTooLong,
        &[
            ("type", type_sql.to_string()),
            ("bytes", bytes.to_string()),
            ("limit", repark_error::text::MAX_TEXT_BYTES.to_string()),
        ],
    )
}

pub(crate) fn undecided(collation: &str) -> Error {
    refuse(
        Condition::ReparkCollationEqualityUndecided,
        &[("collationName", collation.to_string())],
    )
}
