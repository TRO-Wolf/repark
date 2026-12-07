use super::{Condition, Entry, Family};

const INVALID_INTERVAL_FORMAT_ARITHMETIC_EXCEPTION: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.ARITHMETIC_EXCEPTION",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Uncaught arithmetic exception while parsing '<input>'."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_INTERVAL_FORMAT_UNRECOGNIZED_NUMBER: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.UNRECOGNIZED_NUMBER",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Unrecognized number <number>."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_INTERVAL_FORMAT_INVALID_PRECISION: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.INVALID_PRECISION",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&[
        "Interval can only support nanosecond precision, <value> is out of range.",
    ]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_INTERVAL_FORMAT_INVALID_FRACTION: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.INVALID_FRACTION",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["<unit> cannot have fractional part."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_INTERVAL_FORMAT_UNMATCHED_FORMAT_STRING: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&[
        "Interval string does not match <intervalStr> format of <supportedFormat> when cast to <typeName>: <input>.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_INTERVAL_FORMAT_UNMATCHED_FORMAT_STRING_WITH_NOTICE: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING_WITH_NOTICE",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&[
        "Interval string does not match <intervalStr> format of <supportedFormat> when cast to <typeName>: <input>. Set \"spark.sql.legacy.fromDayTimeString.enabled\" to \"true\" to restore the behavior before Spark 3.0.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_INTERVAL_FORMAT_INTERVAL_PARSING: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.INTERVAL_PARSING",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Error parsing interval <interval> string."]),
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_INTERVAL_FORMAT_DAY_TIME_PARSING: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.DAY_TIME_PARSING",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Error parsing interval day-time string: <msg>."]),
    unprinted: &[],
    family: Family::Parse,
};

const INTERVAL_ARITHMETIC_OVERFLOW_WITHOUT_SUGGESTION: Entry = Entry {
    name: "INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION",
    sql_state: Some("22015"),
    message: &["Integer overflow while operating with intervals."],
    sub_message: Some(&["Try devising appropriate values for the interval parameters."]),
    unprinted: &[],
    family: Family::Arithmetic,
};

const IDENTIFIER_TOO_MANY_NAME_PARTS: Entry = Entry {
    name: "IDENTIFIER_TOO_MANY_NAME_PARTS",
    sql_state: Some("42601"),
    message: &["<identifier> is not a valid identifier as it has more than <limit> name parts."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const LEGACY_0024: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0024",
    sql_state: None,
    message: &["Can only have a single from-to unit in the interval literal syntax."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const LEGACY_0026: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0026",
    sql_state: None,
    message: &[
        "Can only use numbers in the interval value part for multiple unit value pairs interval form, but got invalid value: <value>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const LEGACY_0027: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0027",
    sql_state: None,
    message: &["The value of from-to unit must be a string."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const LEGACY_0029: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0029",
    sql_state: None,
    message: &["Cannot mix year-month and day-time fields: <literal>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const LEGACY_0063: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0063",
    sql_state: None,
    message: &["<msg>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const LEGACY_0064: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0064",
    sql_state: None,
    message: &["<msg>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_INTERVAL_FORMAT_INVALID_VALUE: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.INVALID_VALUE",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Invalid value <value>."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const INVALID_INTERVAL_FORMAT_INVALID_UNIT: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.INVALID_UNIT",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Invalid unit <unit>."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

const UNSUPPORTED_TYPED_LITERAL: Entry = Entry {
    name: "UNSUPPORTED_TYPED_LITERAL",
    sql_state: Some("0A000"),
    message: &[
        "Literals of the type <unsupportedType> are not supported. Supported types are <supportedTypes>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_NUMERIC_LITERAL_RANGE: Entry = Entry {
    name: "INVALID_NUMERIC_LITERAL_RANGE",
    sql_state: Some("22003"),
    message: &[
        "Numeric literal <rawStrippedQualifier> is outside the valid range for <typeName> with minimum value of <minValue> and maximum value of <maxValue>. Please adjust the value accordingly.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_ESC: Entry = Entry {
    name: "INVALID_ESC",
    sql_state: Some("42604"),
    message: &[
        "Found an invalid escape string: <invalidEscape>. The escape string must contain only one character.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const SYNTAX_DISCONTINUED_BANG_EQUALS_NOT: Entry = Entry {
    name: "SYNTAX_DISCONTINUED.BANG_EQUALS_NOT",
    sql_state: Some("42601"),
    message: &["Support of the clause or keyword: <clause> has been discontinued in this context."],
    sub_message: Some(&[
        "The '!' keyword is only supported as an alias for the prefix operator 'NOT'.",
        "Use the 'NOT' keyword instead for infix clauses such as `NOT LIKE`, `NOT IN`, `NOT BETWEEN`, etc.",
        "To re-enable the '!' keyword, set \"spark.sql.legacy.bangEqualsNot\" to \"true\".",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

const INVALID_PARAMETER_VALUE_DATETIME_UNIT: Entry = Entry {
    name: "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
    sql_state: Some("22023"),
    message: &["The value of parameter(s) <parameter> in <functionName> is invalid:"],
    sub_message: Some(&[
        "expects one of the units without quotes YEAR, QUARTER, MONTH, WEEK, DAY, DAYOFYEAR, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, but got the string literal <invalidValue>.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

const FAILED_TO_PARSE_TOO_COMPLEX: Entry = Entry {
    name: "FAILED_TO_PARSE_TOO_COMPLEX",
    sql_state: Some("54001"),
    message: &[
        "The statement, including potential SQL functions and referenced views, was too complex to parse.",
        "To mitigate this error divide the statement into multiple, less complex chunks.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const NAMED_PARAMETER_SUPPORT_DISABLED: Entry = Entry {
    name: "NAMED_PARAMETER_SUPPORT_DISABLED",
    sql_state: Some("0A000"),
    message: &[
        "Cannot call function <functionName> because named argument references are not enabled here.",
        "In this case, the named argument reference was <argument>.",
        "Set \"spark.sql.allowNamedFunctionArguments\" to \"true\" to turn on feature.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

const UNSUPPORTED_FEATURE_TRIM_COLLATION: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.TRIM_COLLATION",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["TRIM specifier in the collation."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const PARSING: [(Condition, &Entry); 26] = [
    (
        Condition::InvalidIntervalFormatArithmeticException,
        &INVALID_INTERVAL_FORMAT_ARITHMETIC_EXCEPTION,
    ),
    (
        Condition::InvalidIntervalFormatUnrecognizedNumber,
        &INVALID_INTERVAL_FORMAT_UNRECOGNIZED_NUMBER,
    ),
    (
        Condition::InvalidIntervalFormatInvalidPrecision,
        &INVALID_INTERVAL_FORMAT_INVALID_PRECISION,
    ),
    (
        Condition::InvalidIntervalFormatInvalidFraction,
        &INVALID_INTERVAL_FORMAT_INVALID_FRACTION,
    ),
    (
        Condition::InvalidIntervalFormatUnmatchedFormatString,
        &INVALID_INTERVAL_FORMAT_UNMATCHED_FORMAT_STRING,
    ),
    (
        Condition::InvalidIntervalFormatUnmatchedFormatStringWithNotice,
        &INVALID_INTERVAL_FORMAT_UNMATCHED_FORMAT_STRING_WITH_NOTICE,
    ),
    (
        Condition::InvalidIntervalFormatIntervalParsing,
        &INVALID_INTERVAL_FORMAT_INTERVAL_PARSING,
    ),
    (
        Condition::InvalidIntervalFormatDayTimeParsing,
        &INVALID_INTERVAL_FORMAT_DAY_TIME_PARSING,
    ),
    (
        Condition::IntervalArithmeticOverflowWithoutSuggestion,
        &INTERVAL_ARITHMETIC_OVERFLOW_WITHOUT_SUGGESTION,
    ),
    (
        Condition::IdentifierTooManyNameParts,
        &IDENTIFIER_TOO_MANY_NAME_PARTS,
    ),
    (Condition::LegacyMoreThanOneFromTo, &LEGACY_0024),
    (Condition::LegacyInvalidIntervalForm, &LEGACY_0026),
    (Condition::LegacyFromToValue, &LEGACY_0027),
    (Condition::LegacyMixedIntervalUnits, &LEGACY_0029),
    (Condition::LegacyFromToParse, &LEGACY_0063),
    (Condition::LegacyExpectedSomething, &LEGACY_0064),
    (
        Condition::InvalidIntervalFormatInvalidValue,
        &INVALID_INTERVAL_FORMAT_INVALID_VALUE,
    ),
    (
        Condition::InvalidIntervalFormatInvalidUnit,
        &INVALID_INTERVAL_FORMAT_INVALID_UNIT,
    ),
    (
        Condition::UnsupportedTypedLiteral,
        &UNSUPPORTED_TYPED_LITERAL,
    ),
    (
        Condition::InvalidNumericLiteralRange,
        &INVALID_NUMERIC_LITERAL_RANGE,
    ),
    (Condition::InvalidEsc, &INVALID_ESC),
    (
        Condition::SyntaxDiscontinuedBangEqualsNot,
        &SYNTAX_DISCONTINUED_BANG_EQUALS_NOT,
    ),
    (
        Condition::InvalidParameterValueDatetimeUnit,
        &INVALID_PARAMETER_VALUE_DATETIME_UNIT,
    ),
    (
        Condition::FailedToParseTooComplex,
        &FAILED_TO_PARSE_TOO_COMPLEX,
    ),
    (
        Condition::NamedParameterSupportDisabled,
        &NAMED_PARAMETER_SUPPORT_DISABLED,
    ),
    (
        Condition::UnsupportedFeatureTrimCollation,
        &UNSUPPORTED_FEATURE_TRIM_COLLATION,
    ),
];
