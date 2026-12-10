use super::{Entry, Family};

pub(super) const MISSING_AGGREGATION: Entry = Entry {
    name: "MISSING_AGGREGATION",
    sql_state: Some("42803"),
    message: &[
        "The non-aggregating expression <expression> is based on columns which are not participating in the GROUP BY clause.",
        "Add the columns or the expression to the GROUP BY, aggregate the expression, or use <expressionAnyValue> if you do not care which of the values within a group is returned.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const MISSING_GROUP_BY: Entry = Entry {
    name: "MISSING_GROUP_BY",
    sql_state: Some("42803"),
    message: &[
        "The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const GROUP_BY_POS_AGGREGATE: Entry = Entry {
    name: "GROUP_BY_POS_AGGREGATE",
    sql_state: Some("42903"),
    message: &[
        "GROUP BY <index> refers to an expression <aggExpr> that contains an aggregate function. Aggregate functions are not allowed in GROUP BY.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const STAR_GROUP_BY_POS: Entry = Entry {
    name: "STAR_GROUP_BY_POS",
    sql_state: Some("0A000"),
    message: &[
        "Star (*) is not allowed in a select list when GROUP BY an ordinal position is used.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const NESTED_AGGREGATE_FUNCTION: Entry = Entry {
    name: "NESTED_AGGREGATE_FUNCTION",
    sql_state: Some("42607"),
    message: &[
        "It is not allowed to use an aggregate function in the argument of another aggregate function. Please use the inner aggregate function in a sub-query.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const GROUP_BY_POS_OUT_OF_RANGE: Entry = Entry {
    name: "GROUP_BY_POS_OUT_OF_RANGE",
    sql_state: Some("42805"),
    message: &["GROUP BY position <index> is not in select list (valid range is [1, <size>])."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const GROUP_BY_AGGREGATE: Entry = Entry {
    name: "GROUP_BY_AGGREGATE",
    sql_state: Some("42903"),
    message: &["Aggregate functions are not allowed in GROUP BY, but found <sqlExpr>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_WHERE_CONDITION: Entry = Entry {
    name: "INVALID_WHERE_CONDITION",
    sql_state: Some("42903"),
    message: &[
        "The WHERE condition <condition> contains invalid expressions: <expressionList>.",
        "Rewrite the query to avoid window functions, aggregate functions, and generator functions in the WHERE clause.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNSUPPORTED_EXPR_FOR_OPERATOR: Entry = Entry {
    name: "UNSUPPORTED_EXPR_FOR_OPERATOR",
    sql_state: Some("42K0E"),
    message: &[
        "A query operator contains one or more unsupported expressions.",
        "Consider to rewrite it to avoid window functions, aggregate functions, and generator functions in the WHERE clause.",
        "Invalid expressions: [<invalidExprSqls>]",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION: Entry = Entry {
    name: "AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION",
    sql_state: Some("42845"),
    message: &[
        "Non-deterministic expression <sqlExpr> should not appear in the arguments of an aggregate function.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const ORDER_BY_POS_OUT_OF_RANGE: Entry = Entry {
    name: "ORDER_BY_POS_OUT_OF_RANGE",
    sql_state: Some("42805"),
    message: &["ORDER BY position <index> is not in select list (valid range is [1, <size>])."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const GROUPING_COLUMN_MISMATCH: Entry = Entry {
    name: "GROUPING_COLUMN_MISMATCH",
    sql_state: Some("42803"),
    message: &[
        "Column of grouping (<grouping>) can't be found in grouping columns <groupingColumns>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const GROUPING_ID_COLUMN_MISMATCH: Entry = Entry {
    name: "GROUPING_ID_COLUMN_MISMATCH",
    sql_state: Some("42803"),
    message: &[
        "Columns of grouping_id (<groupingIdColumn>) does not match grouping columns (<groupByColumns>).",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNSUPPORTED_GROUPING_EXPRESSION: Entry = Entry {
    name: "UNSUPPORTED_GROUPING_EXPRESSION",
    sql_state: Some("42K0E"),
    message: &["grouping()/grouping_id() can only be used with GroupingSets/Cube/Rollup."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};
