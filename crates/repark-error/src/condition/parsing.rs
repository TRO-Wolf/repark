use super::{Entry, Family};

pub(super) const INVALID_INTERVAL_FORMAT_ARITHMETIC_EXCEPTION: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.ARITHMETIC_EXCEPTION",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Uncaught arithmetic exception while parsing '<input>'."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

pub(super) const INVALID_INTERVAL_FORMAT_UNRECOGNIZED_NUMBER: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.UNRECOGNIZED_NUMBER",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Unrecognized number <number>."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

pub(super) const INVALID_INTERVAL_FORMAT_INVALID_PRECISION: Entry = Entry {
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

pub(super) const INVALID_INTERVAL_FORMAT_INVALID_FRACTION: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.INVALID_FRACTION",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["<unit> cannot have fractional part."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

pub(super) const INVALID_INTERVAL_FORMAT_UNMATCHED_FORMAT_STRING: Entry = Entry {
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

pub(super) const INVALID_INTERVAL_FORMAT_UNMATCHED_FORMAT_STRING_WITH_NOTICE: Entry = Entry {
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

pub(super) const INVALID_INTERVAL_FORMAT_INTERVAL_PARSING: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.INTERVAL_PARSING",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Error parsing interval <interval> string."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_INTERVAL_FORMAT_DAY_TIME_PARSING: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.DAY_TIME_PARSING",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Error parsing interval day-time string: <msg>."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INTERVAL_ARITHMETIC_OVERFLOW_WITHOUT_SUGGESTION: Entry = Entry {
    name: "INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION",
    sql_state: Some("22015"),
    message: &["Integer overflow while operating with intervals."],
    sub_message: Some(&["Try devising appropriate values for the interval parameters."]),
    unprinted: &[],
    family: Family::Arithmetic,
};

pub(super) const IDENTIFIER_TOO_MANY_NAME_PARTS: Entry = Entry {
    name: "IDENTIFIER_TOO_MANY_NAME_PARTS",
    sql_state: Some("42601"),
    message: &["<identifier> is not a valid identifier as it has more than <limit> name parts."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0024: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0024",
    sql_state: None,
    message: &["Can only have a single from-to unit in the interval literal syntax."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0026: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0026",
    sql_state: None,
    message: &[
        "Can only use numbers in the interval value part for multiple unit value pairs interval form, but got invalid value: <value>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0027: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0027",
    sql_state: None,
    message: &["The value of from-to unit must be a string."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0029: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0029",
    sql_state: None,
    message: &["Cannot mix year-month and day-time fields: <literal>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0063: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0063",
    sql_state: None,
    message: &["<msg>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0064: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0064",
    sql_state: None,
    message: &["<msg>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_INTERVAL_FORMAT_INVALID_VALUE: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.INVALID_VALUE",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Invalid value <value>."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

pub(super) const INVALID_INTERVAL_FORMAT_INVALID_UNIT: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.INVALID_UNIT",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&["Invalid unit <unit>."]),
    unprinted: &[],
    family: Family::IllegalArgument,
};

pub(super) const UNSUPPORTED_TYPED_LITERAL: Entry = Entry {
    name: "UNSUPPORTED_TYPED_LITERAL",
    sql_state: Some("0A000"),
    message: &[
        "Literals of the type <unsupportedType> are not supported. Supported types are <supportedTypes>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_NUMERIC_LITERAL_RANGE: Entry = Entry {
    name: "INVALID_NUMERIC_LITERAL_RANGE",
    sql_state: Some("22003"),
    message: &[
        "Numeric literal <rawStrippedQualifier> is outside the valid range for <typeName> with minimum value of <minValue> and maximum value of <maxValue>. Please adjust the value accordingly.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_ESC: Entry = Entry {
    name: "INVALID_ESC",
    sql_state: Some("42604"),
    message: &[
        "Found an invalid escape string: <invalidEscape>. The escape string must contain only one character.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const SYNTAX_DISCONTINUED_BANG_EQUALS_NOT: Entry = Entry {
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

pub(super) const INVALID_PARAMETER_VALUE_DATETIME_UNIT: Entry = Entry {
    name: "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
    sql_state: Some("22023"),
    message: &["The value of parameter(s) <parameter> in <functionName> is invalid:"],
    sub_message: Some(&[
        "expects one of the units without quotes YEAR, QUARTER, MONTH, WEEK, DAY, DAYOFYEAR, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, but got the string literal <invalidValue>.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const FAILED_TO_PARSE_TOO_COMPLEX: Entry = Entry {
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

pub(super) const NAMED_PARAMETER_SUPPORT_DISABLED: Entry = Entry {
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

pub(super) const UNSUPPORTED_FEATURE_TRIM_COLLATION: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.TRIM_COLLATION",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["TRIM specifier in the collation."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_COMBINATION_QUERY_RESULT_CLAUSES: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.COMBINATION_QUERY_RESULT_CLAUSES",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["Combination of ORDER BY/SORT BY/DISTRIBUTE BY/CLUSTER BY."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_LATERAL_JOIN_USING: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.LATERAL_JOIN_USING",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["JOIN USING with LATERAL correlation."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_LATERAL_WITHOUT_SUBQUERY_OR_TABLE_VALUED_FUNC: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.LATERAL_WITHOUT_SUBQUERY_OR_TABLE_VALUED_FUNC",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["LATERAL can only be used with subquery and table-valued functions."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_REPETITIVE_WINDOW_DEFINITION: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.REPETITIVE_WINDOW_DEFINITION",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["The definition of window <windowName> is repetitive."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_INVALID_WINDOW_REFERENCE: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.INVALID_WINDOW_REFERENCE",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["Window reference <windowName> is not a window specification."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_UNRESOLVED_WINDOW_REFERENCE: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.UNRESOLVED_WINDOW_REFERENCE",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["Cannot resolve window reference <windowName>."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_INVALID_TABLE_VALUED_FUNC_NAME: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.INVALID_TABLE_VALUED_FUNC_NAME",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["Table valued function cannot specify database name: <funcName>."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const NOT_ALLOWED_IN_FROM_UNPIVOT_WITH_PIVOT: Entry = Entry {
    name: "NOT_ALLOWED_IN_FROM.UNPIVOT_WITH_PIVOT",
    sql_state: Some("42601"),
    message: &["Not allowed in the FROM clause:"],
    sub_message: Some(&["UNPIVOT together with PIVOT."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const NOT_ALLOWED_IN_FROM_LATERAL_WITH_PIVOT: Entry = Entry {
    name: "NOT_ALLOWED_IN_FROM.LATERAL_WITH_PIVOT",
    sql_state: Some("42601"),
    message: &["Not allowed in the FROM clause:"],
    sub_message: Some(&["LATERAL together with PIVOT."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const NOT_ALLOWED_IN_FROM_LATERAL_WITH_UNPIVOT: Entry = Entry {
    name: "NOT_ALLOWED_IN_FROM.LATERAL_WITH_UNPIVOT",
    sql_state: Some("42601"),
    message: &["Not allowed in the FROM clause:"],
    sub_message: Some(&["LATERAL together with UNPIVOT."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INCOMPATIBLE_JOIN_TYPES: Entry = Entry {
    name: "INCOMPATIBLE_JOIN_TYPES",
    sql_state: Some("42613"),
    message: &["The join types <joinType1> and <joinType2> are incompatible."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_LATERAL_JOIN_TYPE: Entry = Entry {
    name: "INVALID_LATERAL_JOIN_TYPE",
    sql_state: Some("42613"),
    message: &[
        "The <joinType> JOIN with LATERAL correlation is not allowed because an OUTER subquery cannot correlate to its join partner. Remove the LATERAL correlation or use an INNER JOIN, or LEFT OUTER JOIN instead.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const DUPLICATED_CTE_NAMES: Entry = Entry {
    name: "DUPLICATED_CTE_NAMES",
    sql_state: Some("42602"),
    message: &["CTE definition can't have duplicate names: <duplicateNames>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0014: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0014",
    sql_state: None,
    message: &["TABLESAMPLE does not accept empty inputs."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0015: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0015",
    sql_state: None,
    message: &["TABLESAMPLE(<msg>) is not supported."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0016: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0016",
    sql_state: None,
    message: &[
        "<bytesStr> is not a valid byte length literal, expected syntax: DIGIT+ ('B' | 'K' | 'M' | 'G').",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0035: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0035",
    sql_state: None,
    message: &["Operation not allowed: <message>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0051: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0051",
    sql_state: None,
    message: &["Empty set in <element> grouping sets is not supported."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_0056: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0056",
    sql_state: None,
    message: &["Invalid time travel spec: <reason>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const NOT_ALLOWED_IN_PIPE_OPERATOR_WHERE_WINDOW_CLAUSE: Entry = Entry {
    name: "NOT_ALLOWED_IN_PIPE_OPERATOR_WHERE.WINDOW_CLAUSE",
    sql_state: Some("42601"),
    message: &["Not allowed in the pipe WHERE clause:"],
    sub_message: Some(&["WINDOW clause."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const MULTIPLE_QUERY_RESULT_CLAUSES_WITH_PIPE_OPERATORS: Entry = Entry {
    name: "MULTIPLE_QUERY_RESULT_CLAUSES_WITH_PIPE_OPERATORS",
    sql_state: Some("42000"),
    message: &[
        "<clause1> and <clause2> cannot coexist in the same SQL pipe operator using '|>'. Please separate the multiple result clauses into separate pipe operators and then retry the query again.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_CLAUSE_WITH_PIPE_OPERATORS: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.CLAUSE_WITH_PIPE_OPERATORS",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["The SQL pipe operator syntax using |> does not support <clauses>."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_PIPE_OPERATOR_AGGREGATE_UNSUPPORTED_CASE: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.PIPE_OPERATOR_AGGREGATE_UNSUPPORTED_CASE",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&[
        "The SQL pipe operator syntax with aggregation (using |> AGGREGATE) does not support <case>.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_INVALID_TABLE_FUNCTION_IDENTIFIER_ARGUMENT_MISSING_PARENTHESES: Entry =
    Entry {
        name: "INVALID_SQL_SYNTAX.INVALID_TABLE_FUNCTION_IDENTIFIER_ARGUMENT_MISSING_PARENTHESES",
        sql_state: Some("42000"),
        message: &["Invalid SQL syntax:"],
        sub_message: Some(&[
            "Syntax error: call to table-valued function is invalid because parentheses are missing around the provided TABLE argument <argumentName>; please surround this with parentheses and try again.",
        ]),
        unprinted: &[],
        family: Family::Parse,
    };

pub(super) const INVALID_STATEMENT_OR_CLAUSE: Entry = Entry {
    name: "INVALID_STATEMENT_OR_CLAUSE",
    sql_state: Some("42601"),
    message: &["The statement or clause: <operation> is not valid."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const COLUMN_ALIASES_NOT_ALLOWED: Entry = Entry {
    name: "COLUMN_ALIASES_NOT_ALLOWED",
    sql_state: Some("42601"),
    message: &["Column aliases are not allowed in <op>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const MERGE_WITHOUT_WHEN: Entry = Entry {
    name: "MERGE_WITHOUT_WHEN",
    sql_state: Some("42601"),
    message: &["There must be at least one WHEN clause in a MERGE statement."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION: Entry = Entry {
    name: "NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION",
    sql_state: Some("42613"),
    message: &[
        "When there are more than one MATCHED clauses in a MERGE statement, only the last MATCHED clause can omit the condition.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION: Entry = Entry {
    name: "NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION",
    sql_state: Some("42613"),
    message: &[
        "When there are more than one NOT MATCHED [BY TARGET] clauses in a MERGE statement, only the last NOT MATCHED [BY TARGET] clause can omit the condition.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION: Entry = Entry {
    name: "NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION",
    sql_state: Some("42613"),
    message: &[
        "When there are more than one NOT MATCHED BY SOURCE clauses in a MERGE statement, only the last NOT MATCHED BY SOURCE clause can omit the condition.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_ERROR_TEMP_0006: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0006",
    sql_state: None,
    message: &["The number of inserted values cannot match the fields."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const DUPLICATE_KEY: Entry = Entry {
    name: "DUPLICATE_KEY",
    sql_state: Some("23505"),
    message: &["Found duplicate keys <keyColumn>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const REF_DEFAULT_VALUE_IS_NOT_ALLOWED_IN_PARTITION: Entry = Entry {
    name: "REF_DEFAULT_VALUE_IS_NOT_ALLOWED_IN_PARTITION",
    sql_state: Some("42601"),
    message: &["References to DEFAULT column values are not allowed within the PARTITION clause."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_ERROR_TEMP_3222: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_3222",
    sql_state: None,
    message: &["Only literals are allowed in the partition spec, but got <expr>"],
    sub_message: None,
    unprinted: &[],
    family: Family::IllegalArgument,
};

pub(super) const LEGACY_ERROR_TEMP_0049: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0049",
    sql_state: None,
    message: &["Directory path and 'path' in OPTIONS should be specified one, but not both."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LOCAL_MUST_WITH_SCHEMA_FILE: Entry = Entry {
    name: "LOCAL_MUST_WITH_SCHEMA_FILE",
    sql_state: Some("42601"),
    message: &["LOCAL must be used together with the schema of `file`, but got: `<actualSchema>`."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_TIMEZONE: Entry = Entry {
    name: "INVALID_TIMEZONE",
    sql_state: Some("22009"),
    message: &[
        "The timezone: <timeZone> is invalid. The timezone must be either a region-based zone ID or a zone offset. Region IDs must have the form 'area/city', such as 'America/Los_Angeles'. Zone offsets must be in the format '(+|-)HH', '(+|-)HH:mm’ or '(+|-)HH:mm:ss', e.g '-08' , '+01:00' or '-13:33:33', and must be in the range from -18:00 to +18:00. 'Z' and 'UTC' are accepted as synonyms for '+00:00'.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::DateTime,
};

pub(super) const REPARK_DATETIME_ZONE_UNKNOWN: Entry = Entry {
    name: "REPARK_DATETIME_ZONE_UNKNOWN",
    sql_state: Some("0A000"),
    message: &[
        "The literal <literal> is read in the session zone <zone>, which the zone rules the session supplied do not know.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const REPARK_DATETIME_INPUT_MISSING: Entry = Entry {
    name: "REPARK_DATETIME_INPUT_MISSING",
    sql_state: Some("0A000"),
    message: &[
        "The literal <literal> needs <input>, which the session did not supply to the parser.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};
