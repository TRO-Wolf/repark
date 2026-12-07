use crate::template;

mod function;

use function::{
    DATATYPE_MISMATCH_ARRAY_FUNCTION_DIFF_TYPES, DATATYPE_MISMATCH_BINARY_OP_WRONG_TYPE,
    DATATYPE_MISMATCH_DATA_DIFF_TYPES, DATATYPE_MISMATCH_INVALID_ORDERING_TYPE,
    DATATYPE_MISMATCH_NON_FOLDABLE_INPUT, DATATYPE_MISMATCH_NULL_TYPE,
    DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT_BOTH_POSITIONAL_AND_NAMED,
    DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT_DOUBLE_NAMED_ARGUMENT_REFERENCE, LEGACY_ERROR_TEMP_1210,
    NAMED_PARAMETERS_NOT_SUPPORTED, NON_FOLDABLE_ARGUMENT, REPARK_FUNCTION_ARGUMENTS_TOO_MANY,
    REPARK_FUNCTION_INVALID, REQUIRED_PARAMETER_NOT_FOUND, UNEXPECTED_POSITIONAL_ARGUMENT,
    UNRECOGNIZED_PARAMETER_NAME, WRONG_NUM_ARGS_WITH_SUGGESTION, WRONG_NUM_ARGS_WITHOUT_SUGGESTION,
};

mod parsing;

use parsing::PARSING;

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
    Spark,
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
    IdentifierTooManyNameParts,
    LegacyMoreThanOneFromTo,
    LegacyInvalidIntervalForm,
    LegacyFromToValue,
    LegacyMixedIntervalUnits,
    LegacyFromToParse,
    LegacyExpectedSomething,
    InvalidIntervalFormatArithmeticException,
    InvalidIntervalFormatUnrecognizedNumber,
    InvalidIntervalFormatInvalidPrecision,
    InvalidIntervalFormatInvalidValue,
    InvalidIntervalFormatInvalidFraction,
    InvalidIntervalFormatInvalidUnit,
    InvalidIntervalFormatUnmatchedFormatString,
    InvalidIntervalFormatUnmatchedFormatStringWithNotice,
    InvalidIntervalFormatIntervalParsing,
    InvalidIntervalFormatDayTimeParsing,
    IntervalArithmeticOverflowWithoutSuggestion,
    UnsupportedTypedLiteral,
    InvalidNumericLiteralRange,
    InvalidEsc,
    SyntaxDiscontinuedBangEqualsNot,
    InvalidParameterValueDatetimeUnit,
    FailedToParseTooComplex,
    NamedParameterSupportDisabled,
    UnsupportedFeatureTrimCollation,
    IncompleteTypeDefinitionArray,
    IncompleteTypeDefinitionMap,
    IncompleteTypeDefinitionStruct,
    DecimalPrecisionExceedsMaxPrecision,
    LegacyErrorTemp1228,
    InvalidIntervalFormatUnsupportedFromToExpression,
    UnsupportedTimePrecision,
    CollationInvalidName,
    StInvalidSridValue,
    InvalidSchemaParseError,
    ExceedLimitLength,
    WrongNumArgsWithoutSuggestion,
    WrongNumArgsWithSuggestion,
    NamedParametersNotSupported,
    DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference,
    DuplicateRoutineParameterAssignmentBothPositionalAndNamed,
    UnrecognizedParameterName,
    UnexpectedPositionalArgument,
    RequiredParameterNotFound,
    DatatypeMismatchDataDiffTypes,
    DatatypeMismatchInvalidOrderingType,
    DatatypeMismatchNullType,
    DatatypeMismatchArrayFunctionDiffTypes,
    DatatypeMismatchBinaryOpWrongType,
    DatatypeMismatchNonFoldableInput,
    NonFoldableArgument,
    LegacyErrorTemp1210,
    ReparkTypeIntegerOutOfRange,
    ReparkTypeNestingTooDeep,
    ReparkScalarOutOfRange,
    ReparkScalarTypeMismatch,
    ReparkCollationEqualityUndecided,
    ReparkFunctionArgumentsTooMany,
    ReparkFunctionInvalid,
}

struct Entry {
    name: &'static str,
    sql_state: Option<&'static str>,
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
    sql_state: Some("42703"),
    message: UNRESOLVED_COLUMN,
    sub_message: Some(&["Did you mean one of the following? [<proposal>]."]),
    unprinted: &[],
    family: Family::Analysis,
};

const UNRESOLVED_COLUMN_WITHOUT_SUGGESTION: Entry = Entry {
    name: "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
    sql_state: Some("42703"),
    message: UNRESOLVED_COLUMN,
    sub_message: Some(&[""]),
    unprinted: &[],
    family: Family::Analysis,
};

const AMBIGUOUS_REFERENCE: Entry = Entry {
    name: "AMBIGUOUS_REFERENCE",
    sql_state: Some("42704"),
    message: &["Reference <name> is ambiguous, could be: <referenceNames>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const FIELD_NOT_FOUND: Entry = Entry {
    name: "FIELD_NOT_FOUND",
    sql_state: Some("42704"),
    message: &["No such struct field <fieldName> in <fields>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const TABLE_OR_VIEW_NOT_FOUND: Entry = Entry {
    name: "TABLE_OR_VIEW_NOT_FOUND",
    sql_state: Some("42P01"),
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
    sql_state: Some("42883"),
    message: &["Cannot resolve routine <routineName> on search path <searchPath>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const SCHEMA_NOT_FOUND: Entry = Entry {
    name: "SCHEMA_NOT_FOUND",
    sql_state: Some("42704"),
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
    sql_state: Some("42601"),
    message: &["Syntax error at or near <error><hint>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const PARSE_EMPTY_STATEMENT: Entry = Entry {
    name: "PARSE_EMPTY_STATEMENT",
    sql_state: Some("42617"),
    message: &["Syntax error, unexpected empty statement."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const UNCLOSED_BRACKETED_COMMENT: Entry = Entry {
    name: "UNCLOSED_BRACKETED_COMMENT",
    sql_state: Some("42601"),
    message: &["Found an unclosed bracketed comment. Please, append */ at the end of the comment."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const UNSUPPORTED_DATATYPE: Entry = Entry {
    name: "UNSUPPORTED_DATATYPE",
    sql_state: Some("0A000"),
    message: &["Unsupported data type <typeName>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const DATATYPE_MISSING_SIZE: Entry = Entry {
    name: "DATATYPE_MISSING_SIZE",
    sql_state: Some("42K01"),
    message: &[
        "DataType <type> requires a length parameter, for example <type>(10). Please specify the length.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_TYPED_LITERAL: Entry = Entry {
    name: "INVALID_TYPED_LITERAL",
    sql_state: Some("42604"),
    message: &["The value of the typed literal <valueType> is invalid: <value>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_IDENTIFIER: Entry = Entry {
    name: "INVALID_IDENTIFIER",
    sql_state: Some("42602"),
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
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "the left and right operands of the binary operator have incompatible types (<left> and <right>).",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

const DATATYPE_MISMATCH_UNEXPECTED_INPUT_TYPE: Entry = Entry {
    name: "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&[
        "The <paramIndex> parameter requires the <requiredType> type, however <inputSql> has the type <inputType>.",
    ]),
    unprinted: &[],
    family: Family::Analysis,
};

const DATATYPE_MISMATCH_CAST_WITHOUT_SUGGESTION: Entry = Entry {
    name: "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
    sql_state: Some("42K09"),
    message: DATATYPE_MISMATCH,
    sub_message: Some(&["cannot cast <srcType> to <targetType>."]),
    unprinted: &[],
    family: Family::Analysis,
};

const DIVIDE_BY_ZERO: Entry = Entry {
    name: "DIVIDE_BY_ZERO",
    sql_state: Some("22012"),
    message: &[
        "Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead. If necessary set <config> to \"false\" to bypass this error.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Arithmetic,
};

const CAST_INVALID_INPUT: Entry = Entry {
    name: "CAST_INVALID_INPUT",
    sql_state: Some("22018"),
    message: &[
        "The value <expression> of the type <sourceType> cannot be cast to <targetType> because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead.",
    ],
    sub_message: None,
    unprinted: &["ansiConfig"],
    family: Family::NumberFormat,
};

const ARITHMETIC_OVERFLOW: Entry = Entry {
    name: "ARITHMETIC_OVERFLOW",
    sql_state: Some("22003"),
    message: &[
        "<message>.<alternative> If necessary set <config> to \"false\" to bypass this error.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Arithmetic,
};

const NUMERIC_VALUE_OUT_OF_RANGE_WITH_SUGGESTION: Entry = Entry {
    name: "NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION",
    sql_state: Some("22003"),
    message: &[""],
    sub_message: Some(&[
        "<value> cannot be represented as Decimal(<precision>, <scale>). If necessary set <config> to \"false\" to bypass this error, and return NULL instead.",
    ]),
    unprinted: &[],
    family: Family::Arithmetic,
};

const INVALID_ARRAY_INDEX: Entry = Entry {
    name: "INVALID_ARRAY_INDEX",
    sql_state: Some("22003"),
    message: &[
        "The index <indexValue> is out of bounds. The array has <arraySize> elements. Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::ArrayIndexOutOfBounds,
};

const USER_RAISED_EXCEPTION: Entry = Entry {
    name: "USER_RAISED_EXCEPTION",
    sql_state: Some("P0001"),
    message: &["<errorMessage>"],
    sub_message: None,
    unprinted: &[],
    family: Family::Runtime,
};

const INTERNAL_ERROR: Entry = Entry {
    name: "INTERNAL_ERROR",
    sql_state: Some("XX000"),
    message: &["<message>"],
    sub_message: None,
    unprinted: &[],
    family: Family::Internal,
};

const INSERT_COLUMN_ARITY_MISMATCH_NOT_ENOUGH_DATA_COLUMNS: Entry = Entry {
    name: "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
    sql_state: Some("21S01"),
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
    sql_state: Some("42K0I"),
    message: &["The SQL config <sqlConf> cannot be found. Please verify that the config exists."],
    sub_message: None,
    unprinted: &[],
    family: Family::NoSuchElement,
};

const INVALID_CONF_VALUE_TYPE_MISMATCH: Entry = Entry {
    name: "INVALID_CONF_VALUE.TYPE_MISMATCH",
    sql_state: Some("22022"),
    message: INVALID_CONF_VALUE,
    sub_message: Some(&["It should be a/an '<confType>' value."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_CONF_VALUE_REQUIREMENT: Entry = Entry {
    name: "INVALID_CONF_VALUE.REQUIREMENT",
    sql_state: Some("22022"),
    message: INVALID_CONF_VALUE,
    sub_message: Some(&["<confRequirement>"]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_CONF_VALUE_OUT_OF_RANGE_OF_OPTIONS: Entry = Entry {
    name: "INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS",
    sql_state: Some("22022"),
    message: INVALID_CONF_VALUE,
    sub_message: Some(&["It should be one of '<confOptions>'."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_CONF_VALUE_TIME_ZONE: Entry = Entry {
    name: "INVALID_CONF_VALUE.TIME_ZONE",
    sql_state: Some("22022"),
    message: INVALID_CONF_VALUE,
    sub_message: Some(&["Cannot resolve the given timezone."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const CANNOT_MODIFY_STATIC_CONFIG: Entry = Entry {
    name: "CANNOT_MODIFY_STATIC_CONFIG",
    sql_state: Some("46110"),
    message: &["Cannot modify the value of the static Spark config: <key>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const INCOMPLETE_TYPE_DEFINITION: &[&str] = &["Incomplete complex type:"];

const INCOMPLETE_TYPE_DEFINITION_ARRAY: Entry = Entry {
    name: "INCOMPLETE_TYPE_DEFINITION.ARRAY",
    sql_state: Some("42K01"),
    message: INCOMPLETE_TYPE_DEFINITION,
    sub_message: Some(&[
        "The definition of \"ARRAY\" type is incomplete. You must provide an element type. For example: \"ARRAY<elementType>\".",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

const INCOMPLETE_TYPE_DEFINITION_MAP: Entry = Entry {
    name: "INCOMPLETE_TYPE_DEFINITION.MAP",
    sql_state: Some("42K01"),
    message: INCOMPLETE_TYPE_DEFINITION,
    sub_message: Some(&[
        "The definition of \"MAP\" type is incomplete. You must provide a key type and a value type. For example: \"MAP<TIMESTAMP, INT>\".",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

const INCOMPLETE_TYPE_DEFINITION_STRUCT: Entry = Entry {
    name: "INCOMPLETE_TYPE_DEFINITION.STRUCT",
    sql_state: Some("42K01"),
    message: INCOMPLETE_TYPE_DEFINITION,
    sub_message: Some(&[
        "The definition of \"STRUCT\" type is incomplete. You must provide at least one field type. For example: \"STRUCT<name STRING, phone DECIMAL(10, 0)>\".",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

const DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION: Entry = Entry {
    name: "DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION",
    sql_state: Some("22003"),
    message: &["Decimal precision <precision> exceeds max precision <maxPrecision>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Arithmetic,
};

const LEGACY_ERROR_TEMP_1228: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_1228",
    sql_state: None,
    message: &["Decimal scale (<scale>) cannot be greater than precision (<precision>)."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_INTERVAL_FORMAT_UNSUPPORTED_FROM_TO_EXPRESSION: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Cannot support (interval '<input>' <from> to <to>) expression."]),
    unprinted: &[],
    family: Family::Parse,
};

const UNSUPPORTED_TIME_PRECISION: Entry = Entry {
    name: "UNSUPPORTED_TIME_PRECISION",
    sql_state: Some("0A001"),
    message: &[
        "The seconds precision <precision> of the TIME data type is out of the supported range [0, 6].",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Spark,
};

const COLLATION_INVALID_NAME: Entry = Entry {
    name: "COLLATION_INVALID_NAME",
    sql_state: Some("42704"),
    message: &[
        "The value <collationName> does not represent a correct collation name. Suggested valid collation names: [<proposals>].",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Spark,
};

const ST_INVALID_SRID_VALUE: Entry = Entry {
    name: "ST_INVALID_SRID_VALUE",
    sql_state: Some("22023"),
    message: &["Invalid or unsupported SRID (spatial reference identifier) value: <srid>."],
    sub_message: None,
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_SCHEMA_PARSE_ERROR: Entry = Entry {
    name: "INVALID_SCHEMA.PARSE_ERROR",
    sql_state: Some("42K07"),
    message: &["The input schema <inputSchema> is not a valid schema string."],
    sub_message: Some(&["Cannot parse the schema:", "<reason>"]),
    unprinted: &[],
    family: Family::Analysis,
};

const EXCEED_LIMIT_LENGTH: Entry = Entry {
    name: "EXCEED_LIMIT_LENGTH",
    sql_state: Some("54006"),
    message: &["Exceeds char/varchar type length limitation: <limit>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Runtime,
};

const REPARK_TYPE_INTEGER_OUT_OF_RANGE: Entry = Entry {
    name: "REPARK_TYPE_INTEGER_OUT_OF_RANGE",
    sql_state: Some("22003"),
    message: &["The number <value> in a type is out of range."],
    sub_message: None,
    unprinted: &[],
    family: Family::NumberFormat,
};

const REPARK_TYPE_NESTING_TOO_DEEP: Entry = Entry {
    name: "REPARK_TYPE_NESTING_TOO_DEEP",
    sql_state: Some("54001"),
    message: &["The type is nested more than <limit> levels deep."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const REPARK_SCALAR_OUT_OF_RANGE: Entry = Entry {
    name: "REPARK_SCALAR_OUT_OF_RANGE",
    sql_state: Some("22023"),
    message: &["The value <value> is not a value of the type <type>."],
    sub_message: None,
    unprinted: &[],
    family: Family::IllegalArgument,
};

const REPARK_SCALAR_TYPE_MISMATCH: Entry = Entry {
    name: "REPARK_SCALAR_TYPE_MISMATCH",
    sql_state: Some("42K09"),
    message: &["A value of the type <found> is given where the type <expected> is declared."],
    sub_message: None,
    unprinted: &[],
    family: Family::IllegalArgument,
};

const REPARK_COLLATION_EQUALITY_UNDECIDED: Entry = Entry {
    name: "REPARK_COLLATION_EQUALITY_UNDECIDED",
    sql_state: Some("0A000"),
    message: &[
        "RePark cannot yet decide whether two strings are equal under the collation <collationName>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::IllegalArgument,
};

impl Condition {
    pub const ALL: [Condition; 91] = [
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
        Condition::IdentifierTooManyNameParts,
        Condition::LegacyMoreThanOneFromTo,
        Condition::LegacyInvalidIntervalForm,
        Condition::LegacyFromToValue,
        Condition::LegacyMixedIntervalUnits,
        Condition::LegacyFromToParse,
        Condition::LegacyExpectedSomething,
        Condition::InvalidIntervalFormatArithmeticException,
        Condition::InvalidIntervalFormatUnrecognizedNumber,
        Condition::InvalidIntervalFormatInvalidPrecision,
        Condition::InvalidIntervalFormatInvalidValue,
        Condition::InvalidIntervalFormatInvalidFraction,
        Condition::InvalidIntervalFormatInvalidUnit,
        Condition::InvalidIntervalFormatUnmatchedFormatString,
        Condition::InvalidIntervalFormatUnmatchedFormatStringWithNotice,
        Condition::InvalidIntervalFormatIntervalParsing,
        Condition::InvalidIntervalFormatDayTimeParsing,
        Condition::IntervalArithmeticOverflowWithoutSuggestion,
        Condition::UnsupportedTypedLiteral,
        Condition::InvalidNumericLiteralRange,
        Condition::InvalidEsc,
        Condition::SyntaxDiscontinuedBangEqualsNot,
        Condition::InvalidParameterValueDatetimeUnit,
        Condition::FailedToParseTooComplex,
        Condition::NamedParameterSupportDisabled,
        Condition::UnsupportedFeatureTrimCollation,
        Condition::IncompleteTypeDefinitionArray,
        Condition::IncompleteTypeDefinitionMap,
        Condition::IncompleteTypeDefinitionStruct,
        Condition::DecimalPrecisionExceedsMaxPrecision,
        Condition::LegacyErrorTemp1228,
        Condition::InvalidIntervalFormatUnsupportedFromToExpression,
        Condition::UnsupportedTimePrecision,
        Condition::CollationInvalidName,
        Condition::StInvalidSridValue,
        Condition::InvalidSchemaParseError,
        Condition::ExceedLimitLength,
        Condition::WrongNumArgsWithoutSuggestion,
        Condition::WrongNumArgsWithSuggestion,
        Condition::NamedParametersNotSupported,
        Condition::DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference,
        Condition::DuplicateRoutineParameterAssignmentBothPositionalAndNamed,
        Condition::UnrecognizedParameterName,
        Condition::UnexpectedPositionalArgument,
        Condition::RequiredParameterNotFound,
        Condition::DatatypeMismatchDataDiffTypes,
        Condition::DatatypeMismatchInvalidOrderingType,
        Condition::DatatypeMismatchNullType,
        Condition::DatatypeMismatchArrayFunctionDiffTypes,
        Condition::DatatypeMismatchBinaryOpWrongType,
        Condition::DatatypeMismatchNonFoldableInput,
        Condition::NonFoldableArgument,
        Condition::LegacyErrorTemp1210,
        Condition::ReparkTypeIntegerOutOfRange,
        Condition::ReparkTypeNestingTooDeep,
        Condition::ReparkScalarOutOfRange,
        Condition::ReparkScalarTypeMismatch,
        Condition::ReparkCollationEqualityUndecided,
        Condition::ReparkFunctionArgumentsTooMany,
        Condition::ReparkFunctionInvalid,
    ];

    #[must_use]
    pub fn name(self) -> &'static str {
        self.entry().name
    }

    #[must_use]
    pub fn sql_state(self) -> Option<&'static str> {
        self.entry().sql_state
    }

    #[must_use]
    pub fn is_repark(self) -> bool {
        self.name().starts_with("REPARK_")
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

    #[expect(clippy::too_many_lines, reason = "one arm per condition")]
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
            Condition::IdentifierTooManyNameParts
            | Condition::LegacyMoreThanOneFromTo
            | Condition::LegacyInvalidIntervalForm
            | Condition::LegacyFromToValue
            | Condition::LegacyMixedIntervalUnits
            | Condition::LegacyFromToParse
            | Condition::LegacyExpectedSomething
            | Condition::InvalidIntervalFormatArithmeticException
            | Condition::InvalidIntervalFormatUnrecognizedNumber
            | Condition::InvalidIntervalFormatInvalidPrecision
            | Condition::InvalidIntervalFormatInvalidValue
            | Condition::InvalidIntervalFormatInvalidFraction
            | Condition::InvalidIntervalFormatInvalidUnit
            | Condition::InvalidIntervalFormatUnmatchedFormatString
            | Condition::InvalidIntervalFormatUnmatchedFormatStringWithNotice
            | Condition::InvalidIntervalFormatIntervalParsing
            | Condition::InvalidIntervalFormatDayTimeParsing
            | Condition::IntervalArithmeticOverflowWithoutSuggestion
            | Condition::UnsupportedTypedLiteral
            | Condition::InvalidNumericLiteralRange
            | Condition::InvalidEsc
            | Condition::SyntaxDiscontinuedBangEqualsNot
            | Condition::InvalidParameterValueDatetimeUnit
            | Condition::FailedToParseTooComplex
            | Condition::NamedParameterSupportDisabled
            | Condition::UnsupportedFeatureTrimCollation => PARSING
                .iter()
                .find(|(condition, _)| *condition == self)
                .map_or(&INTERNAL_ERROR, |(_, entry)| *entry),
            Condition::IncompleteTypeDefinitionArray => &INCOMPLETE_TYPE_DEFINITION_ARRAY,
            Condition::IncompleteTypeDefinitionMap => &INCOMPLETE_TYPE_DEFINITION_MAP,
            Condition::IncompleteTypeDefinitionStruct => &INCOMPLETE_TYPE_DEFINITION_STRUCT,
            Condition::DecimalPrecisionExceedsMaxPrecision => {
                &DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION
            }
            Condition::LegacyErrorTemp1228 => &LEGACY_ERROR_TEMP_1228,
            Condition::InvalidIntervalFormatUnsupportedFromToExpression => {
                &INVALID_INTERVAL_FORMAT_UNSUPPORTED_FROM_TO_EXPRESSION
            }
            Condition::UnsupportedTimePrecision => &UNSUPPORTED_TIME_PRECISION,
            Condition::CollationInvalidName => &COLLATION_INVALID_NAME,
            Condition::StInvalidSridValue => &ST_INVALID_SRID_VALUE,
            Condition::InvalidSchemaParseError => &INVALID_SCHEMA_PARSE_ERROR,
            Condition::ExceedLimitLength => &EXCEED_LIMIT_LENGTH,
            Condition::WrongNumArgsWithoutSuggestion => &WRONG_NUM_ARGS_WITHOUT_SUGGESTION,
            Condition::WrongNumArgsWithSuggestion => &WRONG_NUM_ARGS_WITH_SUGGESTION,
            Condition::NamedParametersNotSupported => &NAMED_PARAMETERS_NOT_SUPPORTED,
            Condition::DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference => {
                &DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT_DOUBLE_NAMED_ARGUMENT_REFERENCE
            }
            Condition::DuplicateRoutineParameterAssignmentBothPositionalAndNamed => {
                &DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT_BOTH_POSITIONAL_AND_NAMED
            }
            Condition::UnrecognizedParameterName => &UNRECOGNIZED_PARAMETER_NAME,
            Condition::UnexpectedPositionalArgument => &UNEXPECTED_POSITIONAL_ARGUMENT,
            Condition::RequiredParameterNotFound => &REQUIRED_PARAMETER_NOT_FOUND,
            Condition::DatatypeMismatchDataDiffTypes => &DATATYPE_MISMATCH_DATA_DIFF_TYPES,
            Condition::DatatypeMismatchInvalidOrderingType => {
                &DATATYPE_MISMATCH_INVALID_ORDERING_TYPE
            }
            Condition::DatatypeMismatchNullType => &DATATYPE_MISMATCH_NULL_TYPE,
            Condition::DatatypeMismatchArrayFunctionDiffTypes => {
                &DATATYPE_MISMATCH_ARRAY_FUNCTION_DIFF_TYPES
            }
            Condition::DatatypeMismatchBinaryOpWrongType => &DATATYPE_MISMATCH_BINARY_OP_WRONG_TYPE,
            Condition::DatatypeMismatchNonFoldableInput => &DATATYPE_MISMATCH_NON_FOLDABLE_INPUT,
            Condition::NonFoldableArgument => &NON_FOLDABLE_ARGUMENT,
            Condition::LegacyErrorTemp1210 => &LEGACY_ERROR_TEMP_1210,
            Condition::ReparkTypeIntegerOutOfRange => &REPARK_TYPE_INTEGER_OUT_OF_RANGE,
            Condition::ReparkTypeNestingTooDeep => &REPARK_TYPE_NESTING_TOO_DEEP,
            Condition::ReparkScalarOutOfRange => &REPARK_SCALAR_OUT_OF_RANGE,
            Condition::ReparkScalarTypeMismatch => &REPARK_SCALAR_TYPE_MISMATCH,
            Condition::ReparkCollationEqualityUndecided => &REPARK_COLLATION_EQUALITY_UNDECIDED,
            Condition::ReparkFunctionArgumentsTooMany => &REPARK_FUNCTION_ARGUMENTS_TOO_MANY,
            Condition::ReparkFunctionInvalid => &REPARK_FUNCTION_INVALID,
        }
    }
}

#[cfg(test)]
mod tests;
