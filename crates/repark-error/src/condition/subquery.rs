use super::{DATATYPE_MISMATCH, Entry, Family};

const INVALID_SUBQUERY_EXPRESSION: &[&str] = &["Invalid subquery:"];
const UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY: &[&str] = &["Unsupported subquery expression:"];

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

const fn category(name: &'static str, sub_message: &'static [&'static str]) -> Entry {
    Entry {
        name,
        sql_state: Some("0A000"),
        message: UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY,
        sub_message: Some(sub_message),
        unprinted: &[],
        family: Family::Analysis,
    }
}

pub(super) const IN_SUBQUERY_DATA_TYPE_MISMATCH: Entry = mismatch(
    "DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH",
    &[
        "The data type of one or more elements in the left hand side of an IN subquery is not compatible with the data type of the output of the subquery. Mismatched columns: [<mismatchedColumns>], left side: [<leftType>], right side: [<rightType>].",
    ],
);

pub(super) const IN_SUBQUERY_LENGTH_MISMATCH: Entry = mismatch(
    "DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH",
    &[
        "The number of columns in the left hand side of an IN subquery does not match the number of columns in the output of subquery. Left hand side columns(length: <leftLength>): [<leftColumns>], right hand side columns(length: <rightLength>): [<rightColumns>].",
    ],
);

pub(super) const SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN: Entry = Entry {
    name: "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
    sql_state: Some("42823"),
    message: INVALID_SUBQUERY_EXPRESSION,
    sub_message: Some(&["Scalar subquery must return only one column, but got <number>."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNSUPPORTED_IN_EXISTS_SUBQUERY: Entry = category(
    "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY",
    &[
        "IN/EXISTS predicate subqueries can only be used in filters, joins, aggregations, window functions, projections, and UPDATE/MERGE/DELETE commands:",
        "<treeNode>",
    ],
);

pub(super) const SCALAR_SUBQUERY_IN_VALUES: Entry = category(
    "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SCALAR_SUBQUERY_IN_VALUES",
    &["Scalar subqueries in the VALUES clause."],
);
