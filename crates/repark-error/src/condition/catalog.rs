use super::{Entry, Family};

pub(super) const REQUIRES_SINGLE_PART_NAMESPACE: Entry = Entry {
    name: "REQUIRES_SINGLE_PART_NAMESPACE",
    sql_state: Some("42K05"),
    message: &["<sessionCatalog> requires a single-part namespace, but got <namespace>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNSUPPORTED_FEATURE_TIME_TRAVEL: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.TIME_TRAVEL",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["Time travel on the relation: <relationId>."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_TIME_TRAVEL_TIMESTAMP_EXPR_INPUT: Entry = Entry {
    name: "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT",
    sql_state: Some("42K0E"),
    message: &["The time travel timestamp expression <expr> is invalid."],
    sub_message: Some(&["Cannot be casted to the \"TIMESTAMP\" type."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const REPARK_TABLE_VERSION_NOT_FOUND: Entry = Entry {
    name: "REPARK_TABLE_VERSION_NOT_FOUND",
    sql_state: None,
    message: &["Cannot find the version <version> of the table <relationName>."],
    sub_message: None,
    unprinted: &[],
    family: Family::IllegalArgument,
};
