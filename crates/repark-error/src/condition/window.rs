use super::relation::UNSUPPORTED_FEATURE;
use super::{DATATYPE_MISMATCH, Entry, Family};

const fn mismatch(name: &'static str, sub_message: &'static [&'static str]) -> Entry {
    Entry {
        name,
        sql_state: Some("42K09"),
        message: DATATYPE_MISMATCH,
        sub_message: Some(sub_message),
        unprinted: &[],
        family: Family::Analysis,
    }
}

const fn plain(
    name: &'static str,
    sql_state: Option<&'static str>,
    message: &'static [&'static str],
) -> Entry {
    Entry {
        name,
        sql_state,
        message,
        sub_message: None,
        unprinted: &[],
        family: Family::Analysis,
    }
}

pub(super) const SPECIFIED_WINDOW_FRAME_INVALID_BOUND: Entry = mismatch(
    "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_INVALID_BOUND",
    &["Window frame upper bound <upper> does not follow the lower bound <lower>."],
);

pub(super) const SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE: Entry = mismatch(
    "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE",
    &[
        "The data type of the <location> bound <exprType> does not match the expected data type <expectedType>.",
    ],
);

pub(super) const SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON: Entry = mismatch(
    "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON",
    &["The lower bound of a window frame must be <comparison> to the upper bound."],
);

pub(super) const SPECIFIED_WINDOW_FRAME_DIFF_TYPES: Entry = mismatch(
    "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_DIFF_TYPES",
    &[
        "Window frame bounds <lower> and <upper> do not have the same type: <lowerType> <> <upperType>.",
    ],
);

pub(super) const RANGE_FRAME_WITHOUT_ORDER: Entry = mismatch(
    "DATATYPE_MISMATCH.RANGE_FRAME_WITHOUT_ORDER",
    &["A range window frame cannot be used in an unordered window specification."],
);

pub(super) const RANGE_FRAME_INVALID_TYPE: Entry = mismatch(
    "DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE",
    &[
        "The data type <orderSpecType> used in the order specification does not support the data type <valueBoundaryType> which is used in the range frame.",
    ],
);

pub(super) const RANGE_FRAME_MULTI_ORDER: Entry = mismatch(
    "DATATYPE_MISMATCH.RANGE_FRAME_MULTI_ORDER",
    &[
        "A range window frame with value boundaries cannot be used in a window specification with multiple order by expressions: <orderSpec>.",
    ],
);

pub(super) const MISSING_WINDOW_SPECIFICATION: Entry = plain(
    "MISSING_WINDOW_SPECIFICATION",
    Some("42P20"),
    &[
        "Window specification is not defined in the WINDOW clause for <windowName>. For more information about WINDOW clauses, please refer to '<docroot>/sql-ref-syntax-qry-select-window.html'.",
    ],
);

pub(super) const UNSUPPORTED_EXPR_FOR_WINDOW: Entry = plain(
    "UNSUPPORTED_EXPR_FOR_WINDOW",
    Some("42P20"),
    &["Expression <sqlExpr> not supported within a window function."],
);

pub(super) const UNSUPPORTED_FEATURE_LATERAL_COLUMN_ALIAS_IN_WINDOW: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW",
    sql_state: Some("0A000"),
    message: UNSUPPORTED_FEATURE,
    sub_message: Some(&[
        "Referencing a lateral column alias <lca> in window expression <windowExpr>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const EXPRESSION_TYPE_IS_NOT_ORDERABLE: Entry = plain(
    "EXPRESSION_TYPE_IS_NOT_ORDERABLE",
    Some("42822"),
    &["Column expression <expr> cannot be sorted because its type <exprType> is not orderable."],
);

pub(super) const DISTINCT_WINDOW_FUNCTION_UNSUPPORTED: Entry = plain(
    "DISTINCT_WINDOW_FUNCTION_UNSUPPORTED",
    Some("0A000"),
    &["Distinct window functions are not supported: <windowExpr>."],
);

pub(super) const LEGACY_1030: Entry = plain(
    "_LEGACY_ERROR_TEMP_1030",
    None,
    &["Window aggregate function with filter predicate is not supported yet."],
);

pub(super) const LEGACY_1031: Entry = plain(
    "_LEGACY_ERROR_TEMP_1031",
    None,
    &[
        "It is not allowed to use a window function inside an aggregate function. Please use the inner window function in a sub-query.",
    ],
);

pub(super) const LEGACY_1034: Entry = plain(
    "_LEGACY_ERROR_TEMP_1034",
    None,
    &["It is not allowed to use window functions inside <clauseName> clause."],
);

pub(super) const LEGACY_1036: Entry = plain(
    "_LEGACY_ERROR_TEMP_1036",
    None,
    &["Window Frame <wf> must match the required frame <required>."],
);

pub(super) const LEGACY_1037: Entry = plain(
    "_LEGACY_ERROR_TEMP_1037",
    None,
    &[
        "Window function <wf> requires window to be ordered, please add ORDER BY clause. For example SELECT <wf>(value_expr) OVER (PARTITION BY window_partition ORDER BY window_ordering) from table.",
    ],
);
