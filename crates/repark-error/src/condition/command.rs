use super::{Entry, Family};

pub(super) const DUPLICATE_CLAUSES: Entry = Entry {
    name: "DUPLICATE_CLAUSES",
    sql_state: Some("42614"),
    message: &["Found duplicate clauses: <clauseName>. Please, remove one of them."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_MULTI_PART_NAME: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.MULTI_PART_NAME",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["<statement> with multiple part name(<name>) is not allowed."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_ANALYZE_TABLE_UNEXPECTED_NOSCAN: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.ANALYZE_TABLE_UNEXPECTED_NOSCAN",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&[
        "ANALYZE TABLE(S) ... COMPUTE STATISTICS ... <ctx> must be either NOSCAN or empty.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_PROPERTY_VALUE: Entry = Entry {
    name: "INVALID_PROPERTY_VALUE",
    sql_state: Some("42602"),
    message: &["<value> is an invalid property value, please use quotes, e.g. SET <key>=<value>"],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_PROPERTY_KEY: Entry = Entry {
    name: "INVALID_PROPERTY_KEY",
    sql_state: Some("42602"),
    message: &["<key> is an invalid property key, please use quotes, e.g. SET <key>=<value>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SET_SYNTAX: Entry = Entry {
    name: "INVALID_SET_SYNTAX",
    sql_state: Some("42000"),
    message: &[
        "Expected format is 'SET', 'SET key', or 'SET key=value'. If you want to include special characters in key, or include semicolon in value, please use backquotes, e.g., SET `key`=`value`.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_RESET_COMMAND_FORMAT: Entry = Entry {
    name: "INVALID_RESET_COMMAND_FORMAT",
    sql_state: Some("42000"),
    message: &[
        "Expected format is 'RESET' or 'RESET key'. If you want to include special characters in key, please use quotes, e.g., RESET `key`.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_INTERVAL_FORMAT_TIMEZONE_INTERVAL_OUT_OF_RANGE: Entry = Entry {
    name: "INVALID_INTERVAL_FORMAT.TIMEZONE_INTERVAL_OUT_OF_RANGE",
    sql_state: Some("22006"),
    message: &[
        "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format.",
    ],
    sub_message: Some(&[
        "The interval value must be in the range of [-18, +18] hours with second precision.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_CREATE_ROUTINE_WITH_IF_NOT_EXISTS_AND_REPLACE: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.CREATE_ROUTINE_WITH_IF_NOT_EXISTS_AND_REPLACE",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["Cannot create a routine with both IF NOT EXISTS and REPLACE specified."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&[
        "Temporary views cannot be created with the WITH SCHEMA clause. Recreate the temporary view when the underlying schema changes, or use a persisted view.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS: Entry = Entry {
    name: "TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS",
    sql_state: Some("428EK"),
    message: &[
        "CREATE TEMPORARY VIEW or the corresponding Dataset APIs only accept single-part view names, but got: <actualName>.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["CREATE TEMPORARY FUNCTION with IF NOT EXISTS is not allowed."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_CREATE_TEMP_FUNC_WITH_DATABASE: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&[
        "CREATE TEMPORARY FUNCTION with specifying a database(<database>) is not allowed.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_CREATE_FUNC_WITH_GENERATED_COLUMNS_AS_PARAMETERS: Entry =
    Entry {
        name: "INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_GENERATED_COLUMNS_AS_PARAMETERS",
        sql_state: Some("42000"),
        message: &["Invalid SQL syntax:"],
        sub_message: Some(&[
            "CREATE FUNCTION with generated columns as parameters is not allowed.",
        ]),
        unprinted: &[],
        family: Family::Parse,
    };

pub(super) const INVALID_SQL_SYNTAX_CREATE_FUNC_WITH_COLUMN_CONSTRAINTS: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_COLUMN_CONSTRAINTS",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["CREATE FUNCTION with constraints on parameters is not allowed."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_VARIABLE_TYPE_OR_DEFAULT_REQUIRED: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.VARIABLE_TYPE_OR_DEFAULT_REQUIRED",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&[
        "The definition of a SQL variable requires either a datatype or a DEFAULT clause.",
        "For example, use `DECLARE name STRING` or `DECLARE name = 'SQL'` instead of `DECLARE name`.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const EXEC_IMMEDIATE_DUPLICATE_ARGUMENT_ALIASES: Entry = Entry {
    name: "EXEC_IMMEDIATE_DUPLICATE_ARGUMENT_ALIASES",
    sql_state: Some("42701"),
    message: &[
        "The USING clause of this EXECUTE IMMEDIATE command contained multiple arguments with same alias (<aliases>), which is invalid; please update the command to specify unique aliases and then try it again.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_SHOW_FUNCTIONS_INVALID_SCOPE: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.SHOW_FUNCTIONS_INVALID_SCOPE",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["SHOW <scope> FUNCTIONS not supported."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_SHOW_FUNCTIONS_INVALID_PATTERN: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.SHOW_FUNCTIONS_INVALID_PATTERN",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&[
        "Invalid pattern in SHOW FUNCTIONS: <pattern>. It must be a \"STRING\" literal.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const DESCRIBE_JSON_NOT_EXTENDED: Entry = Entry {
    name: "DESCRIBE_JSON_NOT_EXTENDED",
    sql_state: Some("0A000"),
    message: &[
        "DESCRIBE TABLE ... AS JSON only supported when [EXTENDED|FORMATTED] is specified.",
        "For example: DESCRIBE EXTENDED <tableName> AS JSON is supported but DESCRIBE <tableName> AS JSON is not.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_DESC_TABLE_COLUMN_PARTITION: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.DESC_TABLE_COLUMN_PARTITION",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["DESC TABLE COLUMN for a specific partition."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_DESC_TABLE_COLUMN_JSON: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.DESC_TABLE_COLUMN_JSON",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["DESC TABLE COLUMN AS JSON not supported for individual columns."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_EMPTY_PARTITION_VALUE: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["Partition key <partKey> must set value."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_SET_PROPERTIES_AND_DBPROPERTIES: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.SET_PROPERTIES_AND_DBPROPERTIES",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["set PROPERTIES and DBPROPERTIES at the same time."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_SCHEMA_LEVEL_COLLATIONS: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.SCHEMA_LEVEL_COLLATIONS",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["Default collation for the specified schema."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_SET_NAMESPACE_PROPERTY: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.SET_NAMESPACE_PROPERTY",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["<property> is a reserved namespace property, <msg>."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_SET_TABLE_PROPERTY: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["<property> is a reserved table property, <msg>."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_ERROR_TEMP_0034: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0034",
    sql_state: None,
    message: &["<operation> is not supported in Hive-style <command><msg>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_INVALID_COLUMN_REFERENCE: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.INVALID_COLUMN_REFERENCE",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&["Expected a column reference for transform <transform>: <expr>."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_ERROR_TEMP_0031: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0031",
    sql_state: None,
    message: &["Invalid number of buckets: <describe>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_ERROR_TEMP_0045: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0045",
    sql_state: None,
    message: &["Invalid time zone displacement value."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_ERROR_TEMP_0053: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0053",
    sql_state: None,
    message: &["It is not allowed to define a TEMPORARY view with IF NOT EXISTS."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_ERROR_TEMP_0046: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0046",
    sql_state: None,
    message: &["CREATE TEMPORARY TABLE without a provider is not allowed."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_ERROR_TEMP_0052: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0052",
    sql_state: None,
    message: &["CREATE VIEW with both IF NOT EXISTS and REPLACE is not allowed."],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const LEGACY_ERROR_TEMP_0037: Entry = Entry {
    name: "_LEGACY_ERROR_TEMP_0037",
    sql_state: None,
    message: &[
        "It is not allowed to add catalog/namespace prefix <quoted> to the table name in CACHE TABLE AS SELECT.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const CREATE_TABLE_COLUMN_DESCRIPTOR_DUPLICATE: Entry = Entry {
    name: "CREATE_TABLE_COLUMN_DESCRIPTOR_DUPLICATE",
    sql_state: Some("42710"),
    message: &[
        "CREATE TABLE column <columnName> specifies descriptor \"<optionName>\" more than once, which is invalid.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_DEFAULT_VALUE_WITH_SUGGESTION: Entry = Entry {
    name: "UNSUPPORTED_DEFAULT_VALUE.WITH_SUGGESTION",
    sql_state: Some("0A000"),
    message: &["DEFAULT column values is not supported."],
    sub_message: Some(&["Enable it by setting \"spark.sql.defaultColumn.enabled\" to \"true\"."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const UNSUPPORTED_FEATURE_OBJECT_LEVEL_COLLATIONS: Entry = Entry {
    name: "UNSUPPORTED_FEATURE.OBJECT_LEVEL_COLLATIONS",
    sql_state: Some("0A000"),
    message: &["The feature is not supported:"],
    sub_message: Some(&["Default collation for the specified object."]),
    unprinted: &[],
    family: Family::Parse,
};

pub(super) const INVALID_SQL_SYNTAX_CREATE_TEMP_TABLE_USING_PROVIDER: Entry = Entry {
    name: "INVALID_SQL_SYNTAX.CREATE_TEMP_TABLE_USING_PROVIDER",
    sql_state: Some("42000"),
    message: &["Invalid SQL syntax:"],
    sub_message: Some(&[
        "CREATE TEMPORARY TABLE ... USING ... is a deprecated syntax. To overcome the issue, please use CREATE TEMPORARY VIEW instead.",
    ]),
    unprinted: &[],
    family: Family::Parse,
};
