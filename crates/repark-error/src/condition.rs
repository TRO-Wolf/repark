use crate::template;

mod analysis;
mod catalog;
mod command;
mod function;
mod grouping;
mod join;
mod parsing;
mod relation;
mod subquery;
mod typing;
mod window;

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
    DateTime,
    Spark,
    Internal,
}

macro_rules! conditions {
    ($($variant:ident => $entry:path,)+) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub enum Condition {
            $($variant,)+
        }

        impl Condition {
            pub const ALL: [Condition; conditions!(@count $($variant)+)] =
                [$(Condition::$variant,)+];

            fn entry(self) -> &'static Entry {
                match self {
                    $(Condition::$variant => &$entry,)+
                }
            }
        }
    };
    (@count $($variant:ident)+) => {
        <[()]>::len(&[$(conditions!(@unit $variant)),+])
    };
    (@unit $variant:ident) => {
        ()
    };
}

conditions! {
    UnresolvedColumnWithSuggestion => UNRESOLVED_COLUMN_WITH_SUGGESTION,
    UnresolvedColumnWithoutSuggestion => UNRESOLVED_COLUMN_WITHOUT_SUGGESTION,
    AmbiguousReference => AMBIGUOUS_REFERENCE,
    FieldNotFound => FIELD_NOT_FOUND,
    TableOrViewNotFound => TABLE_OR_VIEW_NOT_FOUND,
    UnresolvedRoutine => UNRESOLVED_ROUTINE,
    SchemaNotFound => SCHEMA_NOT_FOUND,
    ParseSyntaxError => PARSE_SYNTAX_ERROR,
    ParseEmptyStatement => PARSE_EMPTY_STATEMENT,
    UnclosedBracketedComment => UNCLOSED_BRACKETED_COMMENT,
    UnsupportedDatatype => UNSUPPORTED_DATATYPE,
    DatatypeMissingSize => DATATYPE_MISSING_SIZE,
    InvalidTypedLiteral => INVALID_TYPED_LITERAL,
    InvalidIdentifier => INVALID_IDENTIFIER,
    DatatypeMismatchBinaryOpDiffTypes => DATATYPE_MISMATCH_BINARY_OP_DIFF_TYPES,
    DatatypeMismatchUnexpectedInputType => DATATYPE_MISMATCH_UNEXPECTED_INPUT_TYPE,
    DatatypeMismatchCastWithoutSuggestion => DATATYPE_MISMATCH_CAST_WITHOUT_SUGGESTION,
    DivideByZero => DIVIDE_BY_ZERO,
    CastInvalidInput => CAST_INVALID_INPUT,
    CastOverflow => CAST_OVERFLOW,
    ArithmeticOverflow => ARITHMETIC_OVERFLOW,
    NumericValueOutOfRangeWithSuggestion => NUMERIC_VALUE_OUT_OF_RANGE_WITH_SUGGESTION,
    InvalidArrayIndex => INVALID_ARRAY_INDEX,
    UserRaisedException => USER_RAISED_EXCEPTION,
    InternalError => INTERNAL_ERROR,
    InsertColumnArityMismatchNotEnoughDataColumns => INSERT_COLUMN_ARITY_MISMATCH_NOT_ENOUGH_DATA_COLUMNS,
    SqlConfNotFound => SQL_CONF_NOT_FOUND,
    InvalidConfValueTypeMismatch => INVALID_CONF_VALUE_TYPE_MISMATCH,
    InvalidConfValueRequirement => INVALID_CONF_VALUE_REQUIREMENT,
    InvalidConfValueOutOfRangeOfOptions => INVALID_CONF_VALUE_OUT_OF_RANGE_OF_OPTIONS,
    InvalidConfValueTimeZone => INVALID_CONF_VALUE_TIME_ZONE,
    CannotModifyStaticConfig => CANNOT_MODIFY_STATIC_CONFIG,
    IdentifierTooManyNameParts => parsing::IDENTIFIER_TOO_MANY_NAME_PARTS,
    LegacyMoreThanOneFromTo => parsing::LEGACY_0024,
    LegacyInvalidIntervalForm => parsing::LEGACY_0026,
    LegacyFromToValue => parsing::LEGACY_0027,
    LegacyMixedIntervalUnits => parsing::LEGACY_0029,
    LegacyFromToParse => parsing::LEGACY_0063,
    LegacyExpectedSomething => parsing::LEGACY_0064,
    InvalidIntervalFormatArithmeticException => parsing::INVALID_INTERVAL_FORMAT_ARITHMETIC_EXCEPTION,
    InvalidIntervalFormatUnrecognizedNumber => parsing::INVALID_INTERVAL_FORMAT_UNRECOGNIZED_NUMBER,
    InvalidIntervalFormatInvalidPrecision => parsing::INVALID_INTERVAL_FORMAT_INVALID_PRECISION,
    InvalidIntervalFormatInvalidValue => parsing::INVALID_INTERVAL_FORMAT_INVALID_VALUE,
    InvalidIntervalFormatInvalidFraction => parsing::INVALID_INTERVAL_FORMAT_INVALID_FRACTION,
    InvalidIntervalFormatInvalidUnit => parsing::INVALID_INTERVAL_FORMAT_INVALID_UNIT,
    InvalidIntervalFormatUnmatchedFormatString => parsing::INVALID_INTERVAL_FORMAT_UNMATCHED_FORMAT_STRING,
    InvalidIntervalFormatUnmatchedFormatStringWithNotice => parsing::INVALID_INTERVAL_FORMAT_UNMATCHED_FORMAT_STRING_WITH_NOTICE,
    InvalidIntervalFormatIntervalParsing => parsing::INVALID_INTERVAL_FORMAT_INTERVAL_PARSING,
    InvalidIntervalFormatDayTimeParsing => parsing::INVALID_INTERVAL_FORMAT_DAY_TIME_PARSING,
    IntervalArithmeticOverflowWithoutSuggestion => parsing::INTERVAL_ARITHMETIC_OVERFLOW_WITHOUT_SUGGESTION,
    UnsupportedTypedLiteral => parsing::UNSUPPORTED_TYPED_LITERAL,
    InvalidNumericLiteralRange => parsing::INVALID_NUMERIC_LITERAL_RANGE,
    InvalidEsc => parsing::INVALID_ESC,
    SyntaxDiscontinuedBangEqualsNot => parsing::SYNTAX_DISCONTINUED_BANG_EQUALS_NOT,
    InvalidParameterValueDatetimeUnit => parsing::INVALID_PARAMETER_VALUE_DATETIME_UNIT,
    InvalidParameterValueBoolean => function::INVALID_PARAMETER_VALUE_BOOLEAN,
    FailedToParseTooComplex => parsing::FAILED_TO_PARSE_TOO_COMPLEX,
    NamedParameterSupportDisabled => parsing::NAMED_PARAMETER_SUPPORT_DISABLED,
    UnsupportedFeatureTrimCollation => parsing::UNSUPPORTED_FEATURE_TRIM_COLLATION,
    IncompleteTypeDefinitionArray => INCOMPLETE_TYPE_DEFINITION_ARRAY,
    IncompleteTypeDefinitionMap => INCOMPLETE_TYPE_DEFINITION_MAP,
    IncompleteTypeDefinitionStruct => INCOMPLETE_TYPE_DEFINITION_STRUCT,
    DecimalPrecisionExceedsMaxPrecision => DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION,
    LegacyErrorTemp1228 => LEGACY_ERROR_TEMP_1228,
    InvalidIntervalFormatUnsupportedFromToExpression => INVALID_INTERVAL_FORMAT_UNSUPPORTED_FROM_TO_EXPRESSION,
    UnsupportedTimePrecision => UNSUPPORTED_TIME_PRECISION,
    CollationInvalidName => COLLATION_INVALID_NAME,
    StInvalidSridValue => ST_INVALID_SRID_VALUE,
    InvalidSchemaParseError => INVALID_SCHEMA_PARSE_ERROR,
    ExceedLimitLength => EXCEED_LIMIT_LENGTH,
    DuplicatedMapKey => DUPLICATED_MAP_KEY,
    NullMapKey => NULL_MAP_KEY,
    GroupExpressionTypeIsNotOrderable => GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE,
    DatatypeCannotOrder => DATATYPE_CANNOT_ORDER,
    WrongNumArgsWithoutSuggestion => function::WRONG_NUM_ARGS_WITHOUT_SUGGESTION,
    WrongNumArgsWithSuggestion => function::WRONG_NUM_ARGS_WITH_SUGGESTION,
    NamedParametersNotSupported => function::NAMED_PARAMETERS_NOT_SUPPORTED,
    DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference => function::DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT_DOUBLE_NAMED_ARGUMENT_REFERENCE,
    DuplicateRoutineParameterAssignmentBothPositionalAndNamed => function::DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT_BOTH_POSITIONAL_AND_NAMED,
    UnrecognizedParameterName => function::UNRECOGNIZED_PARAMETER_NAME,
    UnexpectedPositionalArgument => function::UNEXPECTED_POSITIONAL_ARGUMENT,
    RequiredParameterNotFound => function::REQUIRED_PARAMETER_NOT_FOUND,
    DatatypeMismatchDataDiffTypes => function::DATATYPE_MISMATCH_DATA_DIFF_TYPES,
    DatatypeMismatchInvalidOrderingType => function::DATATYPE_MISMATCH_INVALID_ORDERING_TYPE,
    DatatypeMismatchInvalidMapKeyType => function::DATATYPE_MISMATCH_INVALID_MAP_KEY_TYPE,
    DatatypeMismatchNullType => function::DATATYPE_MISMATCH_NULL_TYPE,
    DatatypeMismatchArrayFunctionDiffTypes => function::DATATYPE_MISMATCH_ARRAY_FUNCTION_DIFF_TYPES,
    DatatypeMismatchBinaryOpWrongType => function::DATATYPE_MISMATCH_BINARY_OP_WRONG_TYPE,
    DatatypeMismatchNonFoldableInput => function::DATATYPE_MISMATCH_NON_FOLDABLE_INPUT,
    DatatypeMismatchUnsupportedInputType => function::DATATYPE_MISMATCH_UNSUPPORTED_INPUT_TYPE,
    NonFoldableArgument => function::NON_FOLDABLE_ARGUMENT,
    LegacyErrorTemp1210 => function::LEGACY_ERROR_TEMP_1210,
    LegacyErrorTemp1035 => function::LEGACY_ERROR_TEMP_1035,
    LegacyErrorTemp1104 => function::LEGACY_ERROR_TEMP_1104,
    FailedFunctionCall => function::FAILED_FUNCTION_CALL,
    InvalidSqlSyntaxFunctionWithUnsupportedSyntax => function::INVALID_SQL_SYNTAX_FUNCTION_WITH_UNSUPPORTED_SYNTAX,
    DatatypeMismatchValueOutOfRange => function::DATATYPE_MISMATCH_VALUE_OUT_OF_RANGE,
    DatatypeMismatchUnexpectedNull => function::DATATYPE_MISMATCH_UNEXPECTED_NULL,
    ReparkTypeIntegerOutOfRange => REPARK_TYPE_INTEGER_OUT_OF_RANGE,
    ReparkTypeNestingTooDeep => REPARK_TYPE_NESTING_TOO_DEEP,
    ReparkScalarOutOfRange => REPARK_SCALAR_OUT_OF_RANGE,
    ReparkScalarTypeMismatch => REPARK_SCALAR_TYPE_MISMATCH,
    ReparkCollationEqualityUndecided => REPARK_COLLATION_EQUALITY_UNDECIDED,
    ReparkScalarTextTooLong => REPARK_SCALAR_TEXT_TOO_LONG,
    ReparkFunctionArgumentsTooMany => function::REPARK_FUNCTION_ARGUMENTS_TOO_MANY,
    ReparkFunctionInvalid => function::REPARK_FUNCTION_INVALID,
    UnsupportedFeatureCombinationQueryResultClauses => parsing::UNSUPPORTED_FEATURE_COMBINATION_QUERY_RESULT_CLAUSES,
    UnsupportedFeatureLateralJoinUsing => parsing::UNSUPPORTED_FEATURE_LATERAL_JOIN_USING,
    InvalidSqlSyntaxLateralWithoutSubqueryOrTableValuedFunc => parsing::INVALID_SQL_SYNTAX_LATERAL_WITHOUT_SUBQUERY_OR_TABLE_VALUED_FUNC,
    InvalidSqlSyntaxRepetitiveWindowDefinition => parsing::INVALID_SQL_SYNTAX_REPETITIVE_WINDOW_DEFINITION,
    InvalidSqlSyntaxInvalidWindowReference => parsing::INVALID_SQL_SYNTAX_INVALID_WINDOW_REFERENCE,
    InvalidSqlSyntaxUnresolvedWindowReference => parsing::INVALID_SQL_SYNTAX_UNRESOLVED_WINDOW_REFERENCE,
    InvalidSqlSyntaxInvalidTableValuedFuncName => parsing::INVALID_SQL_SYNTAX_INVALID_TABLE_VALUED_FUNC_NAME,
    InvalidSqlSyntaxTableArgumentMissingParentheses => parsing::INVALID_SQL_SYNTAX_INVALID_TABLE_FUNCTION_IDENTIFIER_ARGUMENT_MISSING_PARENTHESES,
    NotAllowedInFromUnpivotWithPivot => parsing::NOT_ALLOWED_IN_FROM_UNPIVOT_WITH_PIVOT,
    NotAllowedInFromLateralWithPivot => parsing::NOT_ALLOWED_IN_FROM_LATERAL_WITH_PIVOT,
    NotAllowedInFromLateralWithUnpivot => parsing::NOT_ALLOWED_IN_FROM_LATERAL_WITH_UNPIVOT,
    IncompatibleJoinTypes => parsing::INCOMPATIBLE_JOIN_TYPES,
    InvalidLateralJoinType => parsing::INVALID_LATERAL_JOIN_TYPE,
    DuplicatedCteNames => parsing::DUPLICATED_CTE_NAMES,
    LegacySampleEmpty => parsing::LEGACY_0014,
    LegacySampleUnsupported => parsing::LEGACY_0015,
    LegacySampleByteLength => parsing::LEGACY_0016,
    LegacyOperationNotAllowed => parsing::LEGACY_0035,
    LegacyEmptyGroupingSet => parsing::LEGACY_0051,
    LegacyTimeTravelSpec => parsing::LEGACY_0056,
    NotAllowedInPipeOperatorWhereWindowClause => parsing::NOT_ALLOWED_IN_PIPE_OPERATOR_WHERE_WINDOW_CLAUSE,
    MultipleQueryResultClausesWithPipeOperators => parsing::MULTIPLE_QUERY_RESULT_CLAUSES_WITH_PIPE_OPERATORS,
    UnsupportedFeatureClauseWithPipeOperators => parsing::UNSUPPORTED_FEATURE_CLAUSE_WITH_PIPE_OPERATORS,
    UnsupportedFeaturePipeOperatorAggregateUnsupportedCase => parsing::UNSUPPORTED_FEATURE_PIPE_OPERATOR_AGGREGATE_UNSUPPORTED_CASE,
    ReparkPlanInvalid => REPARK_PLAN_INVALID,
    RequiresSinglePartNamespace => catalog::REQUIRES_SINGLE_PART_NAMESPACE,
    UnsupportedFeatureTimeTravel => catalog::UNSUPPORTED_FEATURE_TIME_TRAVEL,
    InvalidTimeTravelTimestampExprInput => catalog::INVALID_TIME_TRAVEL_TIMESTAMP_EXPR_INPUT,
    ReparkTableVersionNotFound => catalog::REPARK_TABLE_VERSION_NOT_FOUND,
    InvalidStatementOrClause => parsing::INVALID_STATEMENT_OR_CLAUSE,
    ColumnAliasesNotAllowed => parsing::COLUMN_ALIASES_NOT_ALLOWED,
    MergeWithoutWhen => parsing::MERGE_WITHOUT_WHEN,
    NonLastMatchedClauseOmitCondition => parsing::NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION,
    NonLastNotMatchedByTargetClauseOmitCondition => parsing::NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION,
    NonLastNotMatchedBySourceClauseOmitCondition => parsing::NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION,
    LegacyInsertedValueNumber => parsing::LEGACY_ERROR_TEMP_0006,
    DuplicateKey => parsing::DUPLICATE_KEY,
    RefDefaultValueIsNotAllowedInPartition => parsing::REF_DEFAULT_VALUE_IS_NOT_ALLOWED_IN_PARTITION,
    LegacyPartitionNotLiteral => parsing::LEGACY_ERROR_TEMP_3222,
    LegacyDirectoryPathTwice => parsing::LEGACY_ERROR_TEMP_0049,
    LocalMustWithSchemaFile => parsing::LOCAL_MUST_WITH_SCHEMA_FILE,
    InvalidExtractBaseFieldType => analysis::INVALID_EXTRACT_BASE_FIELD_TYPE,
    CannotResolveStarExpand => analysis::CANNOT_RESOLVE_STAR_EXPAND,
    LegacyErrorTemp1050 => analysis::LEGACY_ERROR_TEMP_1050,
    ReparkNotSupportedYet => analysis::REPARK_NOT_SUPPORTED_YET,
    InvalidTimezone => parsing::INVALID_TIMEZONE,
    ReparkDatetimeInputMissing => parsing::REPARK_DATETIME_INPUT_MISSING,
    ReparkDatetimeZoneUnknown => parsing::REPARK_DATETIME_ZONE_UNKNOWN,
    DatatypeMismatchCastWithConfSuggestion => typing::DATATYPE_MISMATCH_CAST_WITH_CONF_SUGGESTION,
    DatatypeMismatchCastWithFuncSuggestion => typing::DATATYPE_MISMATCH_CAST_WITH_FUNC_SUGGESTION,
    IndeterminateCollationInExpression => typing::INDETERMINATE_COLLATION_IN_EXPRESSION,
    CollationMismatchExplicit => typing::COLLATION_MISMATCH_EXPLICIT,
    UnsupportedTimeType => typing::UNSUPPORTED_TIME_TYPE,
    UnsupportedFeatureGeospatialDisabled => typing::UNSUPPORTED_FEATURE_GEOSPATIAL_DISABLED,
    DatatypeMismatchCreateMapValueDiffTypes => typing::DATATYPE_MISMATCH_CREATE_MAP_VALUE_DIFF_TYPES,
    DuplicateClauses => command::DUPLICATE_CLAUSES,
    InvalidSqlSyntaxMultiPartName => command::INVALID_SQL_SYNTAX_MULTI_PART_NAME,
    InvalidSqlSyntaxAnalyzeTableUnexpectedNoscan => command::INVALID_SQL_SYNTAX_ANALYZE_TABLE_UNEXPECTED_NOSCAN,
    InvalidPropertyValue => command::INVALID_PROPERTY_VALUE,
    InvalidPropertyKey => command::INVALID_PROPERTY_KEY,
    InvalidSetSyntax => command::INVALID_SET_SYNTAX,
    InvalidResetCommandFormat => command::INVALID_RESET_COMMAND_FORMAT,
    InvalidIntervalFormatTimezoneIntervalOutOfRange => command::INVALID_INTERVAL_FORMAT_TIMEZONE_INTERVAL_OUT_OF_RANGE,
    InvalidSqlSyntaxCreateRoutineWithIfNotExistsAndReplace => command::INVALID_SQL_SYNTAX_CREATE_ROUTINE_WITH_IF_NOT_EXISTS_AND_REPLACE,
    UnsupportedFeatureTemporaryViewWithSchemaBindingMode => command::UNSUPPORTED_FEATURE_TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE,
    TempViewNameTooManyNameParts => command::TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS,
    InvalidSqlSyntaxCreateTempFuncWithIfNotExists => command::INVALID_SQL_SYNTAX_CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS,
    InvalidSqlSyntaxCreateTempFuncWithDatabase => command::INVALID_SQL_SYNTAX_CREATE_TEMP_FUNC_WITH_DATABASE,
    InvalidSqlSyntaxCreateFuncWithGeneratedColumnsAsParameters => command::INVALID_SQL_SYNTAX_CREATE_FUNC_WITH_GENERATED_COLUMNS_AS_PARAMETERS,
    InvalidSqlSyntaxCreateFuncWithColumnConstraints => command::INVALID_SQL_SYNTAX_CREATE_FUNC_WITH_COLUMN_CONSTRAINTS,
    InvalidSqlSyntaxVariableTypeOrDefaultRequired => command::INVALID_SQL_SYNTAX_VARIABLE_TYPE_OR_DEFAULT_REQUIRED,
    ExecImmediateDuplicateArgumentAliases => command::EXEC_IMMEDIATE_DUPLICATE_ARGUMENT_ALIASES,
    InvalidSqlSyntaxShowFunctionsInvalidScope => command::INVALID_SQL_SYNTAX_SHOW_FUNCTIONS_INVALID_SCOPE,
    InvalidSqlSyntaxShowFunctionsInvalidPattern => command::INVALID_SQL_SYNTAX_SHOW_FUNCTIONS_INVALID_PATTERN,
    DescribeJsonNotExtended => command::DESCRIBE_JSON_NOT_EXTENDED,
    UnsupportedFeatureDescTableColumnPartition => command::UNSUPPORTED_FEATURE_DESC_TABLE_COLUMN_PARTITION,
    UnsupportedFeatureDescTableColumnJson => command::UNSUPPORTED_FEATURE_DESC_TABLE_COLUMN_JSON,
    InvalidSqlSyntaxEmptyPartitionValue => command::INVALID_SQL_SYNTAX_EMPTY_PARTITION_VALUE,
    UnsupportedFeatureSetPropertiesAndDbproperties => command::UNSUPPORTED_FEATURE_SET_PROPERTIES_AND_DBPROPERTIES,
    UnsupportedFeatureSchemaLevelCollations => command::UNSUPPORTED_FEATURE_SCHEMA_LEVEL_COLLATIONS,
    UnsupportedFeatureSetNamespaceProperty => command::UNSUPPORTED_FEATURE_SET_NAMESPACE_PROPERTY,
    UnsupportedFeatureSetTableProperty => command::UNSUPPORTED_FEATURE_SET_TABLE_PROPERTY,
    LegacyErrorTemp0034 => command::LEGACY_ERROR_TEMP_0034,
    InvalidSqlSyntaxInvalidColumnReference => command::INVALID_SQL_SYNTAX_INVALID_COLUMN_REFERENCE,
    LegacyErrorTemp0031 => command::LEGACY_ERROR_TEMP_0031,
    LegacyErrorTemp0045 => command::LEGACY_ERROR_TEMP_0045,
    LegacyErrorTemp0053 => command::LEGACY_ERROR_TEMP_0053,
    LegacyErrorTemp0046 => command::LEGACY_ERROR_TEMP_0046,
    LegacyErrorTemp0052 => command::LEGACY_ERROR_TEMP_0052,
    LegacyErrorTemp0037 => command::LEGACY_ERROR_TEMP_0037,
    CreateTableColumnDescriptorDuplicate => command::CREATE_TABLE_COLUMN_DESCRIPTOR_DUPLICATE,
    UnsupportedDefaultValueWithSuggestion => command::UNSUPPORTED_DEFAULT_VALUE_WITH_SUGGESTION,
    UnsupportedFeatureObjectLevelCollations => command::UNSUPPORTED_FEATURE_OBJECT_LEVEL_COLLATIONS,
    InvalidSqlSyntaxCreateTempTableUsingProvider => command::INVALID_SQL_SYNTAX_CREATE_TEMP_TABLE_USING_PROVIDER,
    AssignmentArityMismatch => relation::ASSIGNMENT_ARITY_MISMATCH,
    InvalidInlineTableNumColumnsMismatch => relation::INVALID_INLINE_TABLE_NUM_COLUMNS_MISMATCH,
    InvalidInlineTableCannotEvaluateExpressionInInlineTable => relation::INVALID_INLINE_TABLE_CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE,
    InvalidInlineTableIncompatibleTypesInInlineTable => relation::INVALID_INLINE_TABLE_INCOMPATIBLE_TYPES_IN_INLINE_TABLE,
    InvalidLimitLikeExpressionIsUnfoldable => relation::INVALID_LIMIT_LIKE_EXPRESSION_IS_UNFOLDABLE,
    InvalidLimitLikeExpressionDataType => relation::INVALID_LIMIT_LIKE_EXPRESSION_DATA_TYPE,
    InvalidLimitLikeExpressionIsNull => relation::INVALID_LIMIT_LIKE_EXPRESSION_IS_NULL,
    InvalidLimitLikeExpressionIsNegative => relation::INVALID_LIMIT_LIKE_EXPRESSION_IS_NEGATIVE,
    SumOfLimitAndOffsetExceedsMaxInt => relation::SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT,
    NumColumnsMismatch => relation::NUM_COLUMNS_MISMATCH,
    IncompatibleColumnType => relation::INCOMPATIBLE_COLUMN_TYPE,
    UnsupportedFeatureSetOperationOnMapType => relation::UNSUPPORTED_FEATURE_SET_OPERATION_ON_MAP_TYPE,
    UnsupportedFeatureSetOperationOnVariantType => relation::UNSUPPORTED_FEATURE_SET_OPERATION_ON_VARIANT_TYPE,
    DatatypeMismatchInputSizeNotOne => function::DATATYPE_MISMATCH_INPUT_SIZE_NOT_ONE,
    MissingAggregation => grouping::MISSING_AGGREGATION,
    MissingGroupBy => grouping::MISSING_GROUP_BY,
    GroupByPosAggregate => grouping::GROUP_BY_POS_AGGREGATE,
    StarGroupByPos => grouping::STAR_GROUP_BY_POS,
    NestedAggregateFunction => grouping::NESTED_AGGREGATE_FUNCTION,
    GroupByPosOutOfRange => grouping::GROUP_BY_POS_OUT_OF_RANGE,
    GroupByAggregate => grouping::GROUP_BY_AGGREGATE,
    InvalidWhereCondition => grouping::INVALID_WHERE_CONDITION,
    UnsupportedExprForOperator => grouping::UNSUPPORTED_EXPR_FOR_OPERATOR,
    AggregateFunctionWithNondeterministicExpression => grouping::AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION,
    OrderByPosOutOfRange => grouping::ORDER_BY_POS_OUT_OF_RANGE,
    GroupingColumnMismatch => grouping::GROUPING_COLUMN_MISMATCH,
    GroupingIdColumnMismatch => grouping::GROUPING_ID_COLUMN_MISMATCH,
    UnsupportedGroupingExpression => grouping::UNSUPPORTED_GROUPING_EXPRESSION,
    JoinConditionIsNotBooleanType => join::JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE,
    UnresolvedUsingColumnForJoin => join::UNRESOLVED_USING_COLUMN_FOR_JOIN,
    InvalidNonDeterministicExpressions => join::INVALID_NON_DETERMINISTIC_EXPRESSIONS,
    DatatypeMismatchSpecifiedWindowFrameInvalidBound => window::SPECIFIED_WINDOW_FRAME_INVALID_BOUND,
    DatatypeMismatchSpecifiedWindowFrameUnacceptedType => window::SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE,
    DatatypeMismatchSpecifiedWindowFrameWrongComparison => window::SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON,
    DatatypeMismatchSpecifiedWindowFrameDiffTypes => window::SPECIFIED_WINDOW_FRAME_DIFF_TYPES,
    DatatypeMismatchRangeFrameWithoutOrder => window::RANGE_FRAME_WITHOUT_ORDER,
    DatatypeMismatchRangeFrameInvalidType => window::RANGE_FRAME_INVALID_TYPE,
    DatatypeMismatchRangeFrameMultiOrder => window::RANGE_FRAME_MULTI_ORDER,
    MissingWindowSpecification => window::MISSING_WINDOW_SPECIFICATION,
    UnsupportedExprForWindow => window::UNSUPPORTED_EXPR_FOR_WINDOW,
    UnsupportedFeatureLateralColumnAliasInWindow => window::UNSUPPORTED_FEATURE_LATERAL_COLUMN_ALIAS_IN_WINDOW,
    ExpressionTypeIsNotOrderable => window::EXPRESSION_TYPE_IS_NOT_ORDERABLE,
    DistinctWindowFunctionUnsupported => window::DISTINCT_WINDOW_FUNCTION_UNSUPPORTED,
    LegacyWindowAggregateWithFilter => window::LEGACY_1030,
    LegacyWindowInsideAggregate => window::LEGACY_1031,
    LegacyWindowInsideClause => window::LEGACY_1034,
    LegacyWindowFrameMustMatch => window::LEGACY_1036,
    LegacyWindowMustBeOrdered => window::LEGACY_1037,
    DatatypeMismatchInSubqueryDataTypeMismatch => subquery::IN_SUBQUERY_DATA_TYPE_MISMATCH,
    DatatypeMismatchInSubqueryLengthMismatch => subquery::IN_SUBQUERY_LENGTH_MISMATCH,
    InvalidSubqueryExpressionScalarSubqueryReturnMoreThanOneOutputColumn => subquery::SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN,
    UnsupportedSubqueryExpressionCategoryUnsupportedInExistsSubquery => subquery::UNSUPPORTED_IN_EXISTS_SUBQUERY,
    UnsupportedSubqueryExpressionCategoryScalarSubqueryInValues => subquery::SCALAR_SUBQUERY_IN_VALUES,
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

const CAST_OVERFLOW: Entry = Entry {
    name: "CAST_OVERFLOW",
    sql_state: Some("22003"),
    message: &[
        "The value <value> of the type <sourceType> cannot be cast to <targetType> due to an overflow. Use `try_cast` to tolerate overflow and return NULL instead.",
    ],
    sub_message: None,
    unprinted: &["ansiConfig"],
    family: Family::Arithmetic,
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

const DUPLICATED_MAP_KEY: Entry = Entry {
    name: "DUPLICATED_MAP_KEY",
    sql_state: Some("23505"),
    message: &[
        "Duplicate map key <key> was found, please check the input data.",
        "If you want to remove the duplicated keys, you can set <mapKeyDedupPolicy> to \"LAST_WIN\" so that the key inserted at last takes precedence.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Runtime,
};

const NULL_MAP_KEY: Entry = Entry {
    name: "NULL_MAP_KEY",
    sql_state: Some("2200E"),
    message: &["Cannot use null as map key."],
    sub_message: None,
    unprinted: &[],
    family: Family::Runtime,
};

const GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE: Entry = Entry {
    name: "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE",
    sql_state: Some("42822"),
    message: &[
        "The expression <sqlExpr> cannot be used as a grouping expression because its data type <dataType> is not an orderable data type.",
    ],
    sub_message: None,
    unprinted: &[],
    family: Family::Analysis,
};

const DATATYPE_CANNOT_ORDER: Entry = Entry {
    name: "DATATYPE_CANNOT_ORDER",
    sql_state: Some("0A000"),
    message: &["Type <dataType> does not support ordered operations."],
    sub_message: None,
    unprinted: &[],
    family: Family::IllegalArgument,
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

const REPARK_SCALAR_TEXT_TOO_LONG: Entry = Entry {
    name: "REPARK_SCALAR_TEXT_TOO_LONG",
    sql_state: Some("54006"),
    message: &[
        "The text of a <type> value would be <bytes> bytes, longer than the limit of <limit> bytes.",
    ],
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

const REPARK_PLAN_INVALID: Entry = Entry {
    name: "REPARK_PLAN_INVALID",
    sql_state: Some("XX000"),
    message: &["The bound plan breaks its invariant <invariant> at <operator>: <detail>."],
    sub_message: None,
    unprinted: &[],
    family: Family::Internal,
};

impl Condition {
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
}

#[cfg(test)]
mod tests;
