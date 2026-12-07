use super::{DATATYPE_MISMATCH, Entry, Family};

pub(super) const DATATYPE_MISMATCH_CAST_WITH_CONF_SUGGESTION: Entry = Entry {
    name: "DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "cannot cast <srcType> to <targetType> with ANSI mode on.",
        "If you have to cast <srcType> to <targetType>, you can set <config> as <configVal>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_CAST_WITH_FUNC_SUGGESTION: Entry = Entry {
    name: "DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "cannot cast <srcType> to <targetType>.",
        "To convert values from <srcType> to <targetType>, you can use the functions <functionNames> instead.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INDETERMINATE_COLLATION_IN_EXPRESSION: Entry = Entry {
    name: "INDETERMINATE_COLLATION_IN_EXPRESSION",
    sql_state: Some("42P22"),
    message: &[
        "Data type of <expr> has indeterminate collation. Use COLLATE clause to set the collation explicitly.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const COLLATION_MISMATCH: &[&str] =
    &["Could not determine which collation to use for string functions and operators."];

pub(super) const COLLATION_MISMATCH_EXPLICIT: Entry = Entry {
    name: "COLLATION_MISMATCH.EXPLICIT",
    sql_state: Some("42P21"),
    message: COLLATION_MISMATCH,
    sub_message: Some(&[
        "Error occurred due to the mismatch between explicit collations: [<explicitTypes>]. Decide on a single explicit collation and remove others.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNSUPPORTED_TIME_TYPE: Entry = Entry {
    name: "UNSUPPORTED_TIME_TYPE",
    sql_state: Some("0A000"),
    message: &["The data type TIME is not supported."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNSUPPORTED_FEATURE_GEOSPATIAL_DISABLED: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.GEOSPATIAL_DISABLED",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["Geospatial feature is disabled."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const DATATYPE_MISMATCH_CREATE_MAP_VALUE_DIFF_TYPES: Entry = Entry {
    name: "DATATYPE_MISMATCH.CREATE_MAP_VALUE_DIFF_TYPES",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "The given values of function <functionName> should all be the same type, but they are <dataType>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};
