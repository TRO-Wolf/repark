use super::{Condition, Family};

#[test]
fn every_name_is_unique_and_finds_its_condition() {
    for condition in Condition::ALL {
        assert_eq!(Condition::from_name(condition.name()), Some(condition));
        let same = Condition::ALL
            .iter()
            .filter(|other| other.name() == condition.name())
            .count();
        assert_eq!(same, 1, "{}", condition.name());
    }
    assert_eq!(Condition::from_name("UNRESOLVED_COLUMN"), None);
    assert_eq!(
        Condition::from_name("unresolved_column.with_suggestion"),
        None
    );
}

#[test]
fn a_sub_condition_joins_its_parent_with_one_space() {
    assert_eq!(
        Condition::UnresolvedColumnWithoutSuggestion.template(),
        "A column, variable, or function parameter with name <objectName> cannot be resolved. "
    );
    assert!(
        Condition::NumericValueOutOfRangeWithSuggestion
            .template()
            .starts_with(" <value> ")
    );
    assert_eq!(
        Condition::InsertColumnArityMismatchNotEnoughDataColumns.template(),
        "Cannot write to <tableName>, the reason is not enough data columns:\n\
         Table columns: <tableColumns>.\nData columns: <dataColumns>."
    );
}

#[test]
fn a_parent_joins_its_lines_with_a_newline() {
    let template = Condition::TableOrViewNotFound.template();
    assert_eq!(template.lines().count(), 3);
    assert!(template.starts_with("The table or view <relationName> cannot be found."));
}

#[test]
fn parameters_are_distinct_and_in_order_of_first_use() {
    assert_eq!(Condition::InvalidIdentifier.parameters(), vec!["ident"]);
    assert_eq!(Condition::DatatypeMissingSize.parameters(), vec!["type"]);
    assert_eq!(
        Condition::DatatypeMismatchUnexpectedInputType.parameters(),
        vec![
            "sqlExpr",
            "paramIndex",
            "requiredType",
            "inputSql",
            "inputType"
        ]
    );
    assert_eq!(
        Condition::ParseSyntaxError.parameters(),
        vec!["error", "hint"]
    );
    assert!(Condition::ParseEmptyStatement.parameters().is_empty());
}

#[test]
fn the_sql_state_of_a_sub_condition_is_its_parents() {
    for (condition, state) in [
        (Condition::DatatypeMismatchBinaryOpDiffTypes, "42K09"),
        (Condition::InvalidConfValueTimeZone, "22022"),
        (Condition::UnresolvedColumnWithSuggestion, "42703"),
        (Condition::InternalError, "XX000"),
    ] {
        assert_eq!(condition.sql_state(), Some(state));
    }
}

#[test]
fn internal_errors_are_their_own_family() {
    let internal: Vec<Condition> = Condition::ALL
        .into_iter()
        .filter(|c| c.family() == Family::Internal)
        .collect();
    assert_eq!(
        internal,
        vec![Condition::InternalError, Condition::ReparkPlanInvalid]
    );
    assert_eq!(Condition::InternalError.parameters(), vec!["message"]);
}

#[test]
fn a_parameter_spark_holds_but_does_not_print_is_named_by_its_entry() {
    assert_eq!(
        Condition::CastInvalidInput.parameters(),
        vec!["expression", "sourceType", "targetType", "ansiConfig"]
    );
    assert!(
        !Condition::CastInvalidInput
            .template()
            .contains("ansiConfig")
    );
}

#[test]
fn a_legacy_condition_has_no_sql_state() {
    assert_eq!(Condition::LegacyErrorTemp1228.sql_state(), None);
    assert_eq!(
        Condition::LegacyErrorTemp1228.name(),
        "_LEGACY_ERROR_TEMP_1228"
    );
}

#[test]
fn repark_conditions_are_named_as_repark_own() {
    let own: Vec<&str> = Condition::ALL
        .into_iter()
        .filter(|condition| condition.is_repark())
        .map(Condition::name)
        .collect();
    assert_eq!(
        own,
        vec![
            "REPARK_TYPE_INTEGER_OUT_OF_RANGE",
            "REPARK_TYPE_NESTING_TOO_DEEP",
            "REPARK_SCALAR_OUT_OF_RANGE",
            "REPARK_SCALAR_TYPE_MISMATCH",
            "REPARK_COLLATION_EQUALITY_UNDECIDED",
            "REPARK_SCALAR_TEXT_TOO_LONG",
            "REPARK_FUNCTION_ARGUMENTS_TOO_MANY",
            "REPARK_FUNCTION_INVALID",
            "REPARK_PLAN_INVALID",
            "REPARK_TABLE_VERSION_NOT_FOUND",
            "REPARK_NOT_SUPPORTED_YET",
            "REPARK_DATETIME_INPUT_MISSING",
            "REPARK_DATETIME_ZONE_UNKNOWN"
        ]
    );
    assert_eq!(
        Condition::ReparkTypeNestingTooDeep.parameters(),
        vec!["limit"]
    );
}

#[test]
fn the_conditions_of_relations_and_mask_name_sparks_parameters() {
    for (condition, state, parameters) in [
        (
            Condition::AssignmentArityMismatch,
            "42802",
            vec!["numTarget", "numExpr"],
        ),
        (
            Condition::InvalidInlineTableNumColumnsMismatch,
            "42000",
            vec!["expectedNumCols", "actualNumCols", "rowIndex"],
        ),
        (
            Condition::InvalidInlineTableCannotEvaluateExpressionInInlineTable,
            "42000",
            vec!["expr"],
        ),
        (
            Condition::InvalidInlineTableIncompatibleTypesInInlineTable,
            "42000",
            vec!["colName"],
        ),
        (
            Condition::InvalidLimitLikeExpressionIsUnfoldable,
            "42K0E",
            vec!["expr", "name"],
        ),
        (
            Condition::InvalidLimitLikeExpressionDataType,
            "42K0E",
            vec!["expr", "name", "dataType"],
        ),
        (
            Condition::InvalidLimitLikeExpressionIsNull,
            "42K0E",
            vec!["expr", "name"],
        ),
        (
            Condition::InvalidLimitLikeExpressionIsNegative,
            "42K0E",
            vec!["expr", "name", "v"],
        ),
        (
            Condition::SumOfLimitAndOffsetExceedsMaxInt,
            "22003",
            vec!["limit", "offset"],
        ),
        (
            Condition::NumColumnsMismatch,
            "42826",
            vec![
                "operator",
                "firstNumColumns",
                "invalidOrdinalNum",
                "invalidNumColumns",
            ],
        ),
        (
            Condition::IncompatibleColumnType,
            "42825",
            vec![
                "operator",
                "columnOrdinalNumber",
                "tableOrdinalNumber",
                "dataType1",
                "dataType2",
                "hint",
            ],
        ),
        (
            Condition::UnsupportedFeatureSetOperationOnMapType,
            "0A000",
            vec!["colName", "dataType"],
        ),
        (
            Condition::UnsupportedFeatureSetOperationOnVariantType,
            "0A000",
            vec!["colName", "dataType"],
        ),
        (
            Condition::DatatypeMismatchInputSizeNotOne,
            "42K09",
            vec!["sqlExpr", "exprName"],
        ),
    ] {
        assert_eq!(condition.parameters(), parameters, "{}", condition.name());
        assert_eq!(condition.sql_state(), Some(state), "{}", condition.name());
        assert_eq!(condition.family(), Family::Analysis, "{}", condition.name());
    }
}

#[test]
fn the_conditions_of_grouping_and_sorting_name_sparks_parameters() {
    for (condition, state, parameters) in [
        (
            Condition::MissingAggregation,
            "42803",
            vec!["expression", "expressionAnyValue"],
        ),
        (Condition::MissingGroupBy, "42803", vec![]),
        (
            Condition::GroupingColumnMismatch,
            "42803",
            vec!["grouping", "groupingColumns"],
        ),
        (
            Condition::GroupingIdColumnMismatch,
            "42803",
            vec!["groupingIdColumn", "groupByColumns"],
        ),
        (Condition::UnsupportedGroupingExpression, "42K0E", vec![]),
        (
            Condition::GroupByPosAggregate,
            "42903",
            vec!["index", "aggExpr"],
        ),
        (Condition::StarGroupByPos, "0A000", vec![]),
        (Condition::NestedAggregateFunction, "42607", vec![]),
        (
            Condition::GroupByPosOutOfRange,
            "42805",
            vec!["index", "size"],
        ),
        (Condition::GroupByAggregate, "42903", vec!["sqlExpr"]),
        (
            Condition::InvalidWhereCondition,
            "42903",
            vec!["condition", "expressionList"],
        ),
        (
            Condition::UnsupportedExprForOperator,
            "42K0E",
            vec!["invalidExprSqls"],
        ),
        (
            Condition::AggregateFunctionWithNondeterministicExpression,
            "42845",
            vec!["sqlExpr"],
        ),
        (
            Condition::OrderByPosOutOfRange,
            "42805",
            vec!["index", "size"],
        ),
    ] {
        assert_eq!(condition.parameters(), parameters, "{}", condition.name());
        assert_eq!(condition.sql_state(), Some(state), "{}", condition.name());
        assert_eq!(condition.family(), Family::Analysis, "{}", condition.name());
    }
}

#[test]
fn the_conditions_of_joins_and_windows_name_sparks_parameters() {
    for (condition, state, parameters) in [
        (
            Condition::JoinConditionIsNotBooleanType,
            Some("42K0E"),
            vec!["joinCondition", "conditionType"],
        ),
        (
            Condition::UnresolvedUsingColumnForJoin,
            Some("42703"),
            vec!["colName", "side", "suggestion"],
        ),
        (
            Condition::InvalidNonDeterministicExpressions,
            Some("42K0E"),
            vec!["sqlExprs"],
        ),
        (
            Condition::DatatypeMismatchSpecifiedWindowFrameInvalidBound,
            Some("42K09"),
            vec!["sqlExpr", "upper", "lower"],
        ),
        (
            Condition::DatatypeMismatchSpecifiedWindowFrameUnacceptedType,
            Some("42K09"),
            vec!["sqlExpr", "location", "exprType", "expectedType"],
        ),
        (
            Condition::DatatypeMismatchSpecifiedWindowFrameWrongComparison,
            Some("42K09"),
            vec!["sqlExpr", "comparison"],
        ),
        (
            Condition::DatatypeMismatchSpecifiedWindowFrameDiffTypes,
            Some("42K09"),
            vec!["sqlExpr", "lower", "upper", "lowerType", "upperType"],
        ),
        (
            Condition::DatatypeMismatchRangeFrameWithoutOrder,
            Some("42K09"),
            vec!["sqlExpr"],
        ),
        (
            Condition::DatatypeMismatchRangeFrameInvalidType,
            Some("42K09"),
            vec!["sqlExpr", "orderSpecType", "valueBoundaryType"],
        ),
        (
            Condition::DatatypeMismatchRangeFrameMultiOrder,
            Some("42K09"),
            vec!["sqlExpr", "orderSpec"],
        ),
        (
            Condition::MissingWindowSpecification,
            Some("42P20"),
            vec!["windowName", "docroot"],
        ),
        (
            Condition::UnsupportedExprForWindow,
            Some("42P20"),
            vec!["sqlExpr"],
        ),
        (
            Condition::UnsupportedFeatureLateralColumnAliasInWindow,
            Some("0A000"),
            vec!["lca", "windowExpr"],
        ),
        (
            Condition::ExpressionTypeIsNotOrderable,
            Some("42822"),
            vec!["expr", "exprType"],
        ),
        (
            Condition::DistinctWindowFunctionUnsupported,
            Some("0A000"),
            vec!["windowExpr"],
        ),
        (Condition::LegacyWindowAggregateWithFilter, None, vec![]),
        (Condition::LegacyWindowInsideAggregate, None, vec![]),
        (
            Condition::LegacyWindowInsideClause,
            None,
            vec!["clauseName"],
        ),
        (
            Condition::LegacyWindowFrameMustMatch,
            None,
            vec!["wf", "required"],
        ),
        (Condition::LegacyWindowMustBeOrdered, None, vec!["wf"]),
        (
            Condition::InvalidSqlSyntaxFunctionWithUnsupportedSyntax,
            Some("42000"),
            vec!["prettyName", "syntax"],
        ),
    ] {
        assert_eq!(condition.parameters(), parameters, "{}", condition.name());
        assert_eq!(condition.sql_state(), state, "{}", condition.name());
        assert_eq!(condition.family(), Family::Analysis, "{}", condition.name());
    }
}

#[test]
fn the_conditions_of_subqueries_name_sparks_parameters() {
    for (condition, state, parameters) in [
        (
            Condition::DatatypeMismatchInSubqueryDataTypeMismatch,
            "42K09",
            vec!["sqlExpr", "mismatchedColumns", "leftType", "rightType"],
        ),
        (
            Condition::DatatypeMismatchInSubqueryLengthMismatch,
            "42K09",
            vec![
                "sqlExpr",
                "leftLength",
                "leftColumns",
                "rightLength",
                "rightColumns",
            ],
        ),
        (
            Condition::InvalidSubqueryExpressionScalarSubqueryReturnMoreThanOneOutputColumn,
            "42823",
            vec!["number"],
        ),
        (
            Condition::UnsupportedSubqueryExpressionCategoryUnsupportedInExistsSubquery,
            "0A000",
            vec!["treeNode"],
        ),
        (
            Condition::UnsupportedSubqueryExpressionCategoryScalarSubqueryInValues,
            "0A000",
            vec![],
        ),
    ] {
        assert_eq!(condition.parameters(), parameters, "{}", condition.name());
        assert_eq!(condition.sql_state(), Some(state), "{}", condition.name());
        assert_eq!(condition.family(), Family::Analysis, "{}", condition.name());
    }
}
