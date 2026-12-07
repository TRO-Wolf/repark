use crate::template;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Family {
    Analysis,
    Parse,
    Arithmetic,
    NumberFormat,
    ArrayIndexOutOfBounds,
    Runtime,
    IllegalArgument,
    NoSuchElement,
    Internal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Condition {
    UnresolvedColumnWithSuggestion,
    UnresolvedColumnWithoutSuggestion,
    AmbiguousReference,
    FieldNotFound,
    TableOrViewNotFound,
    UnresolvedRoutine,
    SchemaNotFound,
    ParseSyntaxError,
    ParseEmptyStatement,
    UnclosedBracketedComment,
    UnsupportedDatatype,
    DatatypeMissingSize,
    InvalidTypedLiteral,
    InvalidIdentifier,
    DatatypeMismatchBinaryOpDiffTypes,
    DatatypeMismatchUnexpectedInputType,
    DatatypeMismatchCastWithoutSuggestion,
    DivideByZero,
    CastInvalidInput,
    ArithmeticOverflow,
    NumericValueOutOfRangeWithSuggestion,
    InvalidArrayIndex,
    UserRaisedException,
    InternalError,
    InsertColumnArityMismatchNotEnoughDataColumns,
    SqlConfNotFound,
    InvalidConfValueTypeMismatch,
    InvalidConfValueRequirement,
    InvalidConfValueOutOfRangeOfOptions,
    InvalidConfValueTimeZone,
    CannotModifyStaticConfig,
}

struct Entry {
    name: &'static str,
    sql_state: &'static str,
    message: &'static [&'static str],
    sub_message: Option<&'static [&'static str]>,
    unprinted: &'static [&'static str],
    family: Family,
}

const UNRESOLVED_COLUMN: &[&str] =
    &["A column, variable, or function parameter with name <objectName> cannot be resolved."];
const DATATYPE_MISMATCH: &[&str] = &["Cannot resolve <sqlExpr> due to data type mismatch:"];
const INVALID_CONF_VALUE: &[&str] =
    &["The value '<confValue>' in the config \"<confName>\" is invalid."];

const UNRESOLVED_COLUMN_WITH_SUGGESTION: Entry = Entry {
    name: "UNRESOLVED_COLUMN.WITH_SUGGESTION",
    sql_state: "42703",
    message: UNRESOLVED_COLUMN,
    sub_message: Some(&["Did you mean one of the following? [<proposal>]."]),
    unprinted: &[],
    family: Family::Analysis,
};

const UNRESOLVED_COLUMN_WITHOUT_SUGGESTION: Entry = Entry {
    name: "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
    sql_state: "42703",
    message: UNRESOLVED_COLUMN,
    sub_message: Some(&[""]),
    unprinted: &[],
    family: Family::Analysis,
};

const AMBIGUOUS_REFERENCE: Entry = Entry {
    name: "AMBIGUOUS_REFERENCE",
    sql_state: "42704",
    message: &["Reference <name> is ambiguous, could be: <referenceNames>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const FIELD_NOT_FOUND: Entry = Entry {
    name: "FIELD_NOT_FOUND",
    sql_state: "42704",
    message: &["No such struct field <fieldName> in <fields>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const TABLE_OR_VIEW_NOT_FOUND: Entry = Entry {
    name: "TABLE_OR_VIEW_NOT_FOUND",
    sql_state: "42P01",
    message: &[
        "The table or view <relationName> cannot be found. Verify the spelling and correctness of the schema and catalog.",
        "If you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.",
        "To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const UNRESOLVED_ROUTINE: Entry = Entry {
    name: "UNRESOLVED_ROUTINE",
    sql_state: "42883",
    message: &["Cannot resolve routine <routineName> on search path <searchPath>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const SCHEMA_NOT_FOUND: Entry = Entry {
    name: "SCHEMA_NOT_FOUND",
    sql_state: "42704",
    message: &[
        "The schema <schemaName> cannot be found. Verify the spelling and correctness of the schema and catalog.",
        "If you did not qualify the name with a catalog, verify the current_schema() output, or qualify the name with the correct catalog.",
        "To tolerate the error on drop use DROP SCHEMA IF EXISTS.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const PARSE_SYNTAX_ERROR: Entry = Entry {
    name: "PARSE_SYNTAX_ERROR",
    sql_state: "42601",
    message: &["Syntax error at or near <error><hint>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const PARSE_EMPTY_STATEMENT: Entry = Entry {
    name: "PARSE_EMPTY_STATEMENT",
    sql_state: "42617",
    message: &["Syntax error, unexpected empty statement."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const UNCLOSED_BRACKETED_COMMENT: Entry = Entry {
    name: "UNCLOSED_BRACKETED_COMMENT",
    sql_state: "42601",
    message: &["Found an unclosed bracketed comment. Please, append */ at the end of the comment."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const UNSUPPORTED_DATATYPE: Entry = Entry {
    name: "UNSUPPORTED_DATATYPE",
    sql_state: "0A000",
    message: &["Unsupported data type <typeName>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const DATATYPE_MISSING_SIZE: Entry = Entry {
    name: "DATATYPE_MISSING_SIZE",
    sql_state: "42K01",
    message: &[
        "DataType <type> requires a length parameter, for example <type>(10). Please specify the length.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_TYPED_LITERAL: Entry = Entry {
    name: "INVALID_TYPED_LITERAL",
    sql_state: "42604",
    message: &["The value of the typed literal <valueType> is invalid: <value>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_IDENTIFIER: Entry = Entry {
    name: "INVALID_IDENTIFIER",
    sql_state: "42602",
    message: &[
        "The unquoted identifier <ident> is invalid and must be back quoted as: `<ident>`.",
        "Unquoted identifiers can only contain ASCII letters ('a' - 'z', 'A' - 'Z'), digits ('0' - '9'), and underbar ('_').",
        "Unquoted identifiers must also not start with a digit.",
        "Different data sources and meta stores may impose additional restrictions on valid identifiers.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const DATATYPE_MISMATCH_BINARY_OP_DIFF_TYPES: Entry = Entry {
    name: "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
    sql_state: "42K09",
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "the left and right operands of the binary operator have incompatible types (<left> and <right>).",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

const DATATYPE_MISMATCH_UNEXPECTED_INPUT_TYPE: Entry = Entry {
    name: "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
    sql_state: "42K09",
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "The <paramIndex> parameter requires the <requiredType> type, however <inputSql> has the type <inputType>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

const DATATYPE_MISMATCH_CAST_WITHOUT_SUGGESTION: Entry = Entry {
    name: "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
    sql_state: "42K09",
    message: DATATYPE_MISMATCH,
    sub_message: Some(&["cannot cast <srcType> to <targetType>."]),
    unprinted: &[],
    family: Family::Analysis,
};

const DIVIDE_BY_ZERO: Entry = Entry {
    name: "DIVIDE_BY_ZERO",
    sql_state: "22012",
    message: &[
        "Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead. If necessary set <config> to \"false\" to bypass this error.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Arithmetic,
};

const CAST_INVALID_INPUT: Entry = Entry {
    name: "CAST_INVALID_INPUT",
    sql_state: "22018",
    message: &[
        "The value <expression> of the type <sourceType> cannot be cast to <targetType> because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead.",
    ],
    sub_message: None,
    unprinted: &["ansiConfig"],
    family: Family::NumberFormat,
};

const ARITHMETIC_OVERFLOW: Entry = Entry {
    name: "ARITHMETIC_OVERFLOW",
    sql_state: "22003",
    message: &[
        "<message>.<alternative> If necessary set <config> to \"false\" to bypass this error.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Arithmetic,
};

const NUMERIC_VALUE_OUT_OF_RANGE_WITH_SUGGESTION: Entry = Entry {
    name: "NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION",
    sql_state: "22003",
    message: &[""],
    sub_message: Some(&[
        "<value> cannot be represented as Decimal(<precision>, <scale>). If necessary set <config> to \"false\" to bypass this error, and return NULL instead.",
    ]),
    unprinted: &[],
    family: Family::Arithmetic,
};

const INVALID_ARRAY_INDEX: Entry = Entry {
    name: "INVALID_ARRAY_INDEX",
    sql_state: "22003",
    message: &[
        "The index <indexValue> is out of bounds. The array has <arraySize> elements. Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::ArrayIndexOutOfBounds,
};

const USER_RAISED_EXCEPTION: Entry = Entry {
    name: "USER_RAISED_EXCEPTION",
    sql_state: "P0001",
    message: &["<errorMessage>"],
    sub_message: None,
    unprinted: &[],
    family: Family::Runtime,
};

const INTERNAL_ERROR: Entry = Entry {
    name: "INTERNAL_ERROR",
    sql_state: "XX000",
    message: &["<message>"],
    sub_message: None,
    unprinted: &[],
    family: Family::Internal,
};

const INSERT_COLUMN_ARITY_MISMATCH_NOT_ENOUGH_DATA_COLUMNS: Entry = Entry {
    name: "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
    sql_state: "21S01",
    message: &["Cannot write to <tableName>, the reason is"],
    sub_message: Some(&[
        "not enough data columns:",
        "Table columns: <tableColumns>.",
        "Data columns: <dataColumns>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

const SQL_CONF_NOT_FOUND: Entry = Entry {
    name: "SQL_CONF_NOT_FOUND",
    sql_state: "42K0I",
    message: &["The SQL config <sqlConf> cannot be found. Please verify that the config exists."],
    sub_message: None,
    unprinted: &[],
    family: Family::NoSuchElement,
};

const INVALID_CONF_VALUE_TYPE_MISMATCH: Entry = Entry {
    name: "INVALID_CONF_VALUE.TYPE_MISMATCH",
    sql_state: "22022",
    message: INVALID_CONF_VALUE,
    sub_message: Some(&["It should be a/an '<confType>' value."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_CONF_VALUE_REQUIREMENT: Entry = Entry {
    name: "INVALID_CONF_VALUE.REQUIREMENT",
    sql_state: "22022",
    message: INVALID_CONF_VALUE,
    sub_message: Some(&["<confRequirement>"]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_CONF_VALUE_OUT_OF_RANGE_OF_OPTIONS: Entry = Entry {
    name: "INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS",
    sql_state: "22022",
    message: INVALID_CONF_VALUE,
    sub_message: Some(&["It should be one of '<confOptions>'."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_CONF_VALUE_TIME_ZONE: Entry = Entry {
    name: "INVALID_CONF_VALUE.TIME_ZONE",
    sql_state: "22022",
    message: INVALID_CONF_VALUE,
    sub_message: Some(&["Cannot resolve the given timezone."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const CANNOT_MODIFY_STATIC_CONFIG: Entry = Entry {
    name: "CANNOT_MODIFY_STATIC_CONFIG",
    sql_state: "46110",
    message: &["Cannot modify the value of the static Spark config: <key>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

impl Condition {
    pub const ALL: [Condition; 31] = [
        Condition::UnresolvedColumnWithSuggestion,
        Condition::UnresolvedColumnWithoutSuggestion,
        Condition::AmbiguousReference,
        Condition::FieldNotFound,
        Condition::TableOrViewNotFound,
        Condition::UnresolvedRoutine,
        Condition::SchemaNotFound,
        Condition::ParseSyntaxError,
        Condition::ParseEmptyStatement,
        Condition::UnclosedBracketedComment,
        Condition::UnsupportedDatatype,
        Condition::DatatypeMissingSize,
        Condition::InvalidTypedLiteral,
        Condition::InvalidIdentifier,
        Condition::DatatypeMismatchBinaryOpDiffTypes,
        Condition::DatatypeMismatchUnexpectedInputType,
        Condition::DatatypeMismatchCastWithoutSuggestion,
        Condition::DivideByZero,
        Condition::CastInvalidInput,
        Condition::ArithmeticOverflow,
        Condition::NumericValueOutOfRangeWithSuggestion,
        Condition::InvalidArrayIndex,
        Condition::UserRaisedException,
        Condition::InternalError,
        Condition::InsertColumnArityMismatchNotEnoughDataColumns,
        Condition::SqlConfNotFound,
        Condition::InvalidConfValueTypeMismatch,
        Condition::InvalidConfValueRequirement,
        Condition::InvalidConfValueOutOfRangeOfOptions,
        Condition::InvalidConfValueTimeZone,
        Condition::CannotModifyStaticConfig,
    ];

    #[must_use]
    pub fn name(self) -> &'static str {
        self.entry().name
    }

    #[must_use]
    pub fn sql_state(self) -> &'static str {
        self.entry().sql_state
    }

    #[must_use]
    pub fn family(self) -> Family {
        self.entry().family
    }

    #[must_use]
    pub fn template(self) -> String {
        let entry = self.entry();
        let mut text = entry.message.join("\n");
        if let Some(sub_message) = entry.sub_message {
            text.push(' ');
            text.push_str(&sub_message.join("\n"));
        }
        text
    }

    #[must_use]
    pub fn parameters(self) -> Vec<&'static str> {
        let entry = self.entry();
        let lines = entry
            .message
            .iter()
            .chain(entry.sub_message.unwrap_or(&[]))
            .copied();
        let mut names: Vec<&'static str> = Vec::new();
        for line in lines {
            for piece in template::pieces(line) {
                if let template::Piece::Parameter(name) = piece
                    && !names.contains(&name)
                {
                    names.push(name);
                }
            }
        }
        for name in entry.unprinted {
            if !names.contains(name) {
                names.push(name);
            }
        }
        names
    }

    #[must_use]
    pub fn from_name(name: &str) -> Option<Condition> {
        Condition::ALL
            .into_iter()
            .find(|condition| condition.name() == name)
    }

    fn entry(self) -> &'static Entry {
        match self {
            Condition::UnresolvedColumnWithSuggestion => &UNRESOLVED_COLUMN_WITH_SUGGESTION,
            Condition::UnresolvedColumnWithoutSuggestion => &UNRESOLVED_COLUMN_WITHOUT_SUGGESTION,
            Condition::AmbiguousReference => &AMBIGUOUS_REFERENCE,
            Condition::FieldNotFound => &FIELD_NOT_FOUND,
            Condition::TableOrViewNotFound => &TABLE_OR_VIEW_NOT_FOUND,
            Condition::UnresolvedRoutine => &UNRESOLVED_ROUTINE,
            Condition::SchemaNotFound => &SCHEMA_NOT_FOUND,
            Condition::ParseSyntaxError => &PARSE_SYNTAX_ERROR,
            Condition::ParseEmptyStatement => &PARSE_EMPTY_STATEMENT,
            Condition::UnclosedBracketedComment => &UNCLOSED_BRACKETED_COMMENT,
            Condition::UnsupportedDatatype => &UNSUPPORTED_DATATYPE,
            Condition::DatatypeMissingSize => &DATATYPE_MISSING_SIZE,
            Condition::InvalidTypedLiteral => &INVALID_TYPED_LITERAL,
            Condition::InvalidIdentifier => &INVALID_IDENTIFIER,
            Condition::DatatypeMismatchBinaryOpDiffTypes => &DATATYPE_MISMATCH_BINARY_OP_DIFF_TYPES,
            Condition::DatatypeMismatchUnexpectedInputType => {
                &DATATYPE_MISMATCH_UNEXPECTED_INPUT_TYPE
            }
            Condition::DatatypeMismatchCastWithoutSuggestion => {
                &DATATYPE_MISMATCH_CAST_WITHOUT_SUGGESTION
            }
            Condition::DivideByZero => &DIVIDE_BY_ZERO,
            Condition::CastInvalidInput => &CAST_INVALID_INPUT,
            Condition::ArithmeticOverflow => &ARITHMETIC_OVERFLOW,
            Condition::NumericValueOutOfRangeWithSuggestion => {
                &NUMERIC_VALUE_OUT_OF_RANGE_WITH_SUGGESTION
            }
            Condition::InvalidArrayIndex => &INVALID_ARRAY_INDEX,
            Condition::UserRaisedException => &USER_RAISED_EXCEPTION,
            Condition::InternalError => &INTERNAL_ERROR,
            Condition::InsertColumnArityMismatchNotEnoughDataColumns => {
                &INSERT_COLUMN_ARITY_MISMATCH_NOT_ENOUGH_DATA_COLUMNS
            }
            Condition::SqlConfNotFound => &SQL_CONF_NOT_FOUND,
            Condition::InvalidConfValueTypeMismatch => &INVALID_CONF_VALUE_TYPE_MISMATCH,
            Condition::InvalidConfValueRequirement => &INVALID_CONF_VALUE_REQUIREMENT,
            Condition::InvalidConfValueOutOfRangeOfOptions => {
                &INVALID_CONF_VALUE_OUT_OF_RANGE_OF_OPTIONS
            }
            Condition::InvalidConfValueTimeZone => &INVALID_CONF_VALUE_TIME_ZONE,
            Condition::CannotModifyStaticConfig => &CANNOT_MODIFY_STATIC_CONFIG,
        }
    }
}

#[cfg(test)]
mod tests;
