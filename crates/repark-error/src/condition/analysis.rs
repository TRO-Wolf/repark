use super::{Entry, Family};

pub(super) const INVALID_EXTRACT_BASE_FIELD_TYPE: Entry = Entry {
    name: "INVALID_EXTRACT_BASE_FIELD_TYPE",
    sql_state: Some("42000"),
    message: &[
        "Can't extract a value from <base>. Need a complex type [STRUCT, ARRAY, MAP] but got <other>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const CANNOT_RESOLVE_STAR_EXPAND: Entry = Entry {
    name: "CANNOT_RESOLVE_STAR_EXPAND",
    sql_state: Some("42704"),
    message: &[
        "Cannot resolve <targetString>.* given input columns <columns>. Please check that the specified table or struct exists and is accessible in the input columns.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const LEGACY_ERROR_TEMP_1050: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_1050",
    sql_state: None,
    message: &["Can only star expand struct data types. Attribute: `<attributes>`."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const REPARK_NOT_SUPPORTED_YET: Entry = Entry {
    name: "REPARK_NOT_SUPPORTED_YET",
    sql_state: Some("0A000"),
    message: &["The new analyzer does not bind <construct> yet; engine unit <unit> adds it."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};
