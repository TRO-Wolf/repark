use super::{Entry, Family};

pub(super) const JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE: Entry = Entry {
    name: "JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE",
    sql_state: Some("42K0E"),
    message: &[
        "The join condition <joinCondition> has the invalid type <conditionType>, expected \"BOOLEAN\".",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNRESOLVED_USING_COLUMN_FOR_JOIN: Entry = Entry {
    name: "UNRESOLVED_USING_COLUMN_FOR_JOIN",
    sql_state: Some("42703"),
    message: &[
        "USING column <colName> cannot be resolved on the <side> side of the join. The <side>-side columns: [<suggestion>].",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_NON_DETERMINISTIC_EXPRESSIONS: Entry = Entry {
    name: "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
    sql_state: Some("42K0E"),
    message: &[
        "The operator expects a deterministic expression, but the actual expression is <sqlExprs>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};
