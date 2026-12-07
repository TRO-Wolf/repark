use repark_error::{Condition, Error};

pub const MAX_ARGUMENTS: usize = 65_536;

pub(crate) fn refuse(condition: Condition, parameters: &[(&str, String)]) -> Error {
    Error::new(
        condition,
        parameters
            .iter()
            .map(|(name, value)| (*name, value.clone())),
    )
    .unwrap_or_else(Error::from)
}

pub(crate) fn invalid(reason: &str) -> Error {
    refuse(
        Condition::ReparkFunctionInvalid,
        &[("reason", reason.to_string())],
    )
}

pub(crate) fn too_many_arguments() -> Error {
    refuse(
        Condition::ReparkFunctionArgumentsTooMany,
        &[("limit", MAX_ARGUMENTS.to_string())],
    )
}

#[must_use]
pub fn quoted_id(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

#[must_use]
pub fn quoted_type(sql: &str) -> String {
    format!("\"{sql}\"")
}

#[must_use]
pub fn ordinal(index: usize) -> String {
    const WORDS: [&str; 3] = ["first", "second", "third"];
    WORDS
        .get(index)
        .map_or_else(|| format!("{}th", index + 1), |word| (*word).to_string())
}
