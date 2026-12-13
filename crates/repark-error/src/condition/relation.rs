use super::{Entry, Family};

const INVALID_INLINE_TABLE: &[&str] = &["Invalid inline table."];
const INVALID_LIMIT_LIKE_EXPRESSION: &[&str] = &["The limit like expression <expr> is invalid."];
pub(super) const UNSUPPORTED_FEATURE: &[&str] = &["The feature is not supported:"];

pub(super) const ASSIGNMENT_ARITY_MISMATCH: Entry = Entry {
    name: "ASSIGNMENT_ARITY_MISMATCH",
    sql_state: Some("42802"),
    message: &[
        "The number of columns or variables assigned or aliased: <numTarget> does not match the number of source expressions: <numExpr>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_INLINE_TABLE_NUM_COLUMNS_MISMATCH: Entry = Entry {
    name: "INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH",
    sql_state: Some("42000"),
    message: INVALID_INLINE_TABLE,
    sub_message: Some(&[
        "Inline table expected <expectedNumCols> columns but found <actualNumCols> columns in row <rowIndex>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_INLINE_TABLE_CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE: Entry = Entry {
    name: "INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE",
    sql_state: Some("42000"),
    message: INVALID_INLINE_TABLE,
    sub_message: Some(&["Cannot evaluate the expression <expr> in inline table definition."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_INLINE_TABLE_INCOMPATIBLE_TYPES_IN_INLINE_TABLE: Entry = Entry {
    name: "INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE",
    sql_state: Some("42000"),
    message: INVALID_INLINE_TABLE,
    sub_message: Some(&["Found incompatible types in the column <colName> for inline table."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_LIMIT_LIKE_EXPRESSION_IS_UNFOLDABLE: Entry = Entry {
    name: "INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE",
    sql_state: Some("42K0E"),
    message: INVALID_LIMIT_LIKE_EXPRESSION,
    sub_message: Some(&["The <name> expression must evaluate to a constant value."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_LIMIT_LIKE_EXPRESSION_DATA_TYPE: Entry = Entry {
    name: "INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE",
    sql_state: Some("42K0E"),
    message: INVALID_LIMIT_LIKE_EXPRESSION,
    sub_message: Some(&["The <name> expression must be integer type, but got <dataType>."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_LIMIT_LIKE_EXPRESSION_IS_NULL: Entry = Entry {
    name: "INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL",
    sql_state: Some("42K0E"),
    message: INVALID_LIMIT_LIKE_EXPRESSION,
    sub_message: Some(&["The evaluated <name> expression must not be null."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INVALID_LIMIT_LIKE_EXPRESSION_IS_NEGATIVE: Entry = Entry {
    name: "INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE",
    sql_state: Some("42K0E"),
    message: INVALID_LIMIT_LIKE_EXPRESSION,
    sub_message: Some(&["The <name> expression must be equal to or greater than 0, but got <v>."]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT: Entry = Entry {
    name: "SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT",
    sql_state: Some("22003"),
    message: &[
        "The sum of the LIMIT clause and the OFFSET clause must not be greater than the maximum 32-bit integer value (2,147,483,647) but found limit = <limit>, offset = <offset>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const NUM_COLUMNS_MISMATCH: Entry = Entry {
    name: "NUM_COLUMNS_MISMATCH",
    sql_state: Some("42826"),
    message: &[
        "<operator> can only be performed on inputs with the same number of columns, but the first input has <firstNumColumns> columns and the <invalidOrdinalNum> input has <invalidNumColumns> columns.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const INCOMPATIBLE_COLUMN_TYPE: Entry = Entry {
    name: "INCOMPATIBLE_COLUMN_TYPE",
    sql_state: Some("42825"),
    message: &[
        "<operator> can only be performed on tables with compatible column types. The <columnOrdinalNumber> column of the <tableOrdinalNumber> table is <dataType1> type which is not compatible with <dataType2> at the same column of the first table.<hint>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNSUPPORTED_FEATURE_SET_OPERATION_ON_MAP_TYPE: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
    sql_state: Some("0A000"),
    message: UNSUPPORTED_FEATURE,
    sub_message: Some(&[
        "Cannot have MAP type columns in DataFrame which calls set operations (INTERSECT, EXCEPT, etc.), but the type of column <colName> is <dataType>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

pub(super) const UNSUPPORTED_FEATURE_SET_OPERATION_ON_VARIANT_TYPE: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
    sql_state: Some("0A000"),
    message: UNSUPPORTED_FEATURE,
    sub_message: Some(&[
        "Cannot have VARIANT type columns in DataFrame which calls set operations (INTERSECT, EXCEPT, etc.), but the type of column <colName> is <dataType>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};
