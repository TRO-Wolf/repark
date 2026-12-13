# map — repark-error/src/condition

The condition table's notes. The crate's contract is in [../../CONTRACT.md](../../CONTRACT.md) and the rest of its notes are in [../../map.md](../../map.md).

| File | Holds |
|---|---|
| `../condition.rs` | The `conditions!` list (one line per condition), `Family`, `Entry`, and the entries of units F1, P1 and the types fix round. |
| `parsing.rs` | The 65 entries only the Spark SQL parser raises (units P2, P3 and P4). |
| `function.rs` | The 18 function entries of unit F5a, `DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE` of unit F2's fix round 3, and the 6 of the FN1 fix round (UNSUPPORTED_INPUT_TYPE, VALUE_OUT_OF_RANGE, _LEGACY_ERROR_TEMP_1035, _LEGACY_ERROR_TEMP_1104, FAILED_FUNCTION_CALL, INVALID_PARAMETER_VALUE.BOOLEAN) and `DATATYPE_MISMATCH.INPUT_SIZE_NOT_ONE` of unit ERR1, `DATATYPE_MISMATCH.UNEXPECTED_NULL` of unit FN2 and `INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX` of unit WIN2. |
| `catalog.rs` | The 4 catalog entries: 3 of unit F5b and `INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT` of unit TT1. |
| `command.rs` | The 39 entries of unit P5's command grammar. |
| `analysis.rs` | The 4 entries of unit A1. |
| `typing.rs` | The 7 entries of unit A2. |
| `relation.rs` | The 13 relation entries of unit ERR1 (alias arity, inline tables, `LIMIT`/`OFFSET`, set operations); its `UNSUPPORTED_FEATURE` message is `pub(super)`, shared with `window.rs`. |
| `grouping.rs` | The 14 grouping and sorting entries: the 11 of unit ERR2 and, unit GRP1, `GROUPING_COLUMN_MISMATCH`, `GROUPING_ID_COLUMN_MISMATCH` (42803) and `UNSUPPORTED_GROUPING_EXPRESSION` (42K0E), Spark 4.1.2's text. |
| `join.rs` | The 3 join entries of unit ERR3. |
| `window.rs` | The 17 window entries of unit ERR3 (detailed below); `mismatch` and `plain`, two `const fn` builders, fill the shared fields. |
| `subquery.rs` | The 5 subquery entries of unit ERR4; `mismatch` and `category`, two `const fn` builders, fill the shared fields of `DATATYPE_MISMATCH` and `UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY`. |
| `tests.rs` | The table's unit tests; `the_conditions_of_joins_and_windows_name_sparks_parameters` pins the 21 parameter lists and states of units ERR3 and WIN2, and `the_conditions_of_subqueries_name_sparks_parameters` pins the 5 parameter lists and states of unit ERR4. |

## Which unit added which condition

**Added by the types fix round (2026-12-07).** Spark's: `INCOMPLETE_TYPE_DEFINITION.ARRAY`, `.MAP`, `.STRUCT`,
`DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION`, `_LEGACY_ERROR_TEMP_1228`,
`INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION`, `UNSUPPORTED_TIME_PRECISION`, `COLLATION_INVALID_NAME`,
`ST_INVALID_SRID_VALUE`, `INVALID_SCHEMA.PARSE_ERROR`, `EXCEED_LIMIT_LENGTH`, each with its cell. RePark's own,
named `REPARK_*` (`Condition::is_repark`), with RePark's text and no Spark cell: `REPARK_TYPE_INTEGER_OUT_OF_RANGE`,
`REPARK_TYPE_NESTING_TOO_DEEP`, `REPARK_SCALAR_OUT_OF_RANGE`, `REPARK_SCALAR_TYPE_MISMATCH`,
`REPARK_COLLATION_EQUALITY_UNDECIDED`; `repark-types`' map says what Spark does in each place.
- The types fix round 2 (2026-12-07) added `DUPLICATED_MAP_KEY`, `NULL_MAP_KEY`, `GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE` and `DATATYPE_CANNOT_ORDER`, one recorded cell each (`duplicated_map_key`, `null_map_key`, `group_expression_variant`, `datatype_cannot_order_group`).

- Unit P2 added the conditions the Spark SQL parser raises, one measured cell each: 26 sit in
  `condition/parsing.rs`; nine it shares with the types fix round have one entry in `condition.rs` and a cell
  from each unit (the parser's is named `*_parser` where the two names met). The family is the class Spark
  raised: an interval string error raised in the parser is `IllegalArgument`, the same condition raised by a
  `FROM ... TO` literal is a `ParseException`; `COLLATION_INVALID_NAME` and `UNSUPPORTED_TIME_PRECISION` reach
  Python unconverted and are `Family::Spark`.

**Added by unit F5a (2026-12-07), each with its cell.** Spark's: `WRONG_NUM_ARGS.WITHOUT_SUGGESTION`,
`.WITH_SUGGESTION`, `NAMED_PARAMETERS_NOT_SUPPORTED`, `DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE`,
`.BOTH_POSITIONAL_AND_NAMED`, `UNRECOGNIZED_PARAMETER_NAME`, `UNEXPECTED_POSITIONAL_ARGUMENT`,
`REQUIRED_PARAMETER_NOT_FOUND`, `DATATYPE_MISMATCH.DATA_DIFF_TYPES`, `.INVALID_ORDERING_TYPE`, `.NULL_TYPE`,
`.ARRAY_FUNCTION_DIFF_TYPES`, `.BINARY_OP_WRONG_TYPE`, `.NON_FOLDABLE_INPUT`, `NON_FOLDABLE_ARGUMENT`,
`_LEGACY_ERROR_TEMP_1210`. RePark's own: `REPARK_FUNCTION_ARGUMENTS_TOO_MANY` (Spark has no bound),
`REPARK_FUNCTION_INVALID` (a declaration or signature that breaks the function crate's invariants).

- Unit P3 added the 24 conditions the query grammar raises, all `Family::Parse` and in `parsing.rs`, one cell
  each (cells named after the construct, from `combined_clauses` to `pipe_aggregate_case`): the result-clause,
  lateral, window-reference, table-function, sampling, CTE, grouping-set, time-travel and pipe-operator
  refusals of Spark's `AstBuilder` (`UNSUPPORTED_FEATURE.*`, `INVALID_SQL_SYNTAX.*`, `NOT_ALLOWED_IN_FROM.*`,
  `INCOMPATIBLE_JOIN_TYPES`, `INVALID_LATERAL_JOIN_TYPE`, `DUPLICATED_CTE_NAMES`,
  `MULTIPLE_QUERY_RESULT_CLAUSES_WITH_PIPE_OPERATORS`, `NOT_ALLOWED_IN_PIPE_OPERATOR_WHERE.WINDOW_CLAUSE`,
  `_LEGACY_ERROR_TEMP_0014`, `_0015`, `_0016`, `_0035`, `_0051`, `_0056`).
- Unit P4 added the 12 conditions the row-change grammar raises, in `parsing.rs`, one cell each (`insert_into_if_not_exists`
  to `local_directory_scheme`): `INVALID_STATEMENT_OR_CLAUSE`, `COLUMN_ALIASES_NOT_ALLOWED`, `MERGE_WITHOUT_WHEN`,
  the three `NON_LAST_*_CLAUSE_OMIT_CONDITION`, `DUPLICATE_KEY`, `REF_DEFAULT_VALUE_IS_NOT_ALLOWED_IN_PARTITION`,
  `LOCAL_MUST_WITH_SCHEMA_FILE`, `_LEGACY_ERROR_TEMP_0006`, `_0049` (`Family::Parse`) and `_3222`, which Spark raises
  as an `IllegalArgumentException` with no position (`Family::IllegalArgument`).
**Added by unit F4 (2026-12-07).** RePark's own: `REPARK_PLAN_INVALID` (`XX000`, family `Internal`), raised by
`repark-plan-logical`'s validator with the invariant, the operator and the detail; a plan that fails it is a
defect of the engine. It joins `INTERNAL_ERROR` in `internal_errors_are_their_own_family`.

**Added by unit F5b (2026-12-07).** Spark's, one cell each: `REQUIRES_SINGLE_PART_NAMESPACE` (cell
`requires_single_part_namespace`: a name whose first part is not a catalog falls to the session catalog) and
`UNSUPPORTED_FEATURE.TIME_TRAVEL` (cell `time_travel_on_temporary_view`). RePark's own:
`REPARK_TABLE_VERSION_NOT_FOUND` (family `IllegalArgument`, no SQLSTATE), for a snapshot, branch, tag or
timestamp a table does not have, where Spark with Iceberg raises an unconverted `IllegalArgumentException` or
`ValidationException`.

**Added by unit TT1 (2026-12-10).** Spark's, one cell: `INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT` (cell `time_travel_timestamp_null`), in `catalog.rs`.

**Added by unit A1 (2026-12-07).** Spark's, one cell each, measured through the recorder's `binding` kind:
`INVALID_EXTRACT_BASE_FIELD_TYPE` (`invalid_extract_base_field_type`), `CANNOT_RESOLVE_STAR_EXPAND`
(`cannot_resolve_star_expand`), `_LEGACY_ERROR_TEMP_1050` (`legacy_star_expand_of_an_array`, no SQLSTATE).
RePark's own: `REPARK_NOT_SUPPORTED_YET` (`0A000`, `Analysis`), the analyzer's one fallback report, with the
construct and the engine unit that adds it.
**Added by unit P2b (2026-12-07).** Spark's: `INVALID_TIMEZONE` (`parsing.rs`, family `DateTime`, a new family:
Spark's `SparkDateTimeException`, which PySpark raises as `pyspark.errors.exceptions.captured.DateTimeException`;
cell `invalid_timezone`, a `TIMESTAMP` literal with an unreadable zone under `timestampType=TIMESTAMP_NTZ`). RePark's
own: `REPARK_DATETIME_INPUT_MISSING` (`literal`, `input`; family `Parse`, SQLSTATE `0A000`), for a datetime literal the
parser cannot fold because the session did not hand it the statement's start instant or the zone rules it needs.

**Added by unit A2 (2026-12-07).** Spark's, one cell each, recorded through the Spark wrapper with the
statement in the cell: `DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION` (`cast_with_conf_suggestion`),
`.CAST_WITH_FUNC_SUGGESTION` (`cast_with_func_suggestion`), `INDETERMINATE_COLLATION_IN_EXPRESSION`,
`COLLATION_MISMATCH.EXPLICIT`, `UNSUPPORTED_TIME_TYPE`, `UNSUPPORTED_FEATURE.GEOSPATIAL_DISABLED`
(`geospatial_disabled`), `DATATYPE_MISMATCH.CREATE_MAP_VALUE_DIFF_TYPES` (`create_map_value_diff_types`).

**Added by the F2 fix round 3.** Spark's: `DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE` (cell `invalid_map_key_type_map`). RePark's own: `REPARK_SCALAR_TEXT_TOO_LONG` and `REPARK_DATETIME_ZONE_UNKNOWN`.

**Added by unit ERR1 (2026-12-08), one cell each, recorded live through the Spark wrapper with the statement in the cell:** `ASSIGNMENT_ARITY_MISMATCH` (`assignment_arity_mismatch_derived`), `INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH` (`inline_table_num_columns_mismatch`), `.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE` (`inline_table_cannot_evaluate`), `.INCOMPATIBLE_TYPES_IN_INLINE_TABLE` (`inline_table_incompatible_types`), `INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE`, `.DATA_TYPE`, `.IS_NULL`, `.IS_NEGATIVE` (`limit_like_*`), `SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT` (`sum_of_limit_and_offset`), `NUM_COLUMNS_MISMATCH` (`set_num_columns_mismatch`), `INCOMPATIBLE_COLUMN_TYPE` (`set_incompatible_column_type`), `UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE`, `.SET_OPERATION_ON_VARIANT_TYPE` (`set_operation_on_*`), all in `relation.rs`; `DATATYPE_MISMATCH.INPUT_SIZE_NOT_ONE` (`input_size_not_one_mask`) in `function.rs`. All are `Family::Analysis`. Spark raises the three `INVALID_INLINE_TABLE` conditions from its parser as a `ParseException` when the parser evaluates the inline table eagerly (every value resolved at parse time: all 26 `NUM_COLUMNS_MISMATCH` cells and 24 of 66 `INCOMPATIBLE_TYPES_IN_INLINE_TABLE` cells of the composed set), and from the analyzer as an `AnalysisException` otherwise; the cells are the analyzer's form (`VALUES (abs(1), 2), (3)`). A door that must raise the parser's class needs a family per raise site; no door is wired to the new analyzer yet.

**Added by unit ERR2 (2026-12-09).** Spark's, all `Family::Analysis`, one cell each: `MISSING_AGGREGATION` (42803: expression, expressionAnyValue), `MISSING_GROUP_BY` (42803), `GROUP_BY_POS_AGGREGATE` (42903: index, aggExpr), `STAR_GROUP_BY_POS` (0A000), `NESTED_AGGREGATE_FUNCTION` (42607), `GROUP_BY_POS_OUT_OF_RANGE` (42805: index, size), `GROUP_BY_AGGREGATE` (42903: sqlExpr), `INVALID_WHERE_CONDITION` (42903: condition, expressionList), `UNSUPPORTED_EXPR_FOR_OPERATOR` (42K0E: invalidExprSqls), `AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION` (42845: sqlExpr), `ORDER_BY_POS_OUT_OF_RANGE` (42805: index, size). The table test is `the_conditions_of_grouping_and_sorting_name_sparks_parameters`.

**Added by unit ERR3 (2026-12-09).** Spark's, one live Spark 4.1.2 cell each (cells.txt 224 to 244). In `join.rs`: `JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE` (42K0E), `UNRESOLVED_USING_COLUMN_FOR_JOIN` (42703) and `INVALID_NON_DETERMINISTIC_EXPRESSIONS` (42K0E). In `window.rs`: the seven `DATATYPE_MISMATCH` frame checks (`SPECIFIED_WINDOW_FRAME_INVALID_BOUND`, `_UNACCEPTED_TYPE`, `_WRONG_COMPARISON`, `_DIFF_TYPES`, `RANGE_FRAME_WITHOUT_ORDER`, `RANGE_FRAME_INVALID_TYPE`, `RANGE_FRAME_MULTI_ORDER`; 42K09), `MISSING_WINDOW_SPECIFICATION` (42P20), `UNSUPPORTED_EXPR_FOR_WINDOW` (42P20), `UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW` (0A000), `EXPRESSION_TYPE_IS_NOT_ORDERABLE` (42822), `DISTINCT_WINDOW_FUNCTION_UNSUPPORTED` (0A000) and Spark's unnamed `_LEGACY_ERROR_TEMP_1030`, `1031`, `1034`, `1036` and `1037` (no SQLSTATE; variants `LegacyWindowAggregateWithFilter`, `LegacyWindowInsideAggregate`, `LegacyWindowInsideClause`, `LegacyWindowFrameMustMatch`, `LegacyWindowMustBeOrdered`). `SPECIFIED_WINDOW_FRAME_DIFF_TYPES` is declared and measured, but no binding rule raises it yet. The table test is `the_conditions_of_joins_and_windows_name_sparks_parameters`.

**Added by unit ERR4 (2026-12-09).** Spark's, one live Spark 4.1.2 cell each (cells.txt 244 to 249). In `subquery.rs`: `DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH` (42K09: `sqlExpr`, `mismatchedColumns`, `leftType`, `rightType`), `DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH` (42K09: `sqlExpr`, `leftLength`, `leftColumns`, `rightLength`, `rightColumns`), `INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN` (42823: `number`), `UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY` (0A000: `treeNode`) and `UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SCALAR_SUBQUERY_IN_VALUES` (0A000: none). The dialect cannot print Spark's `treeNode` (an analyzed plan with expression ids), so `UNSUPPORTED_IN_EXISTS_SUBQUERY` is declared and measured but still refused by name.

## Adding a condition

One line in the `conditions!` list in `../condition.rs` (`Variant => module::ENTRY,`: the macro writes the enum,
`Condition::ALL` and the lookup from it, so the three cannot disagree), the `Entry` constant in the unit's module
here, and the measured cell in `tests/fixtures/cells.txt`. A condition without a cell fails
`every_condition_has_a_measured_cell`, unless it is RePark's own (`REPARK_*`). The variant order is the order of
the list; append, do not sort, so that two units' additions join by adding lines.

**Added by unit P5 (2026-12-07), one cell each** (`duplicate_clauses_comment` to
`temp_table_using_provider_blocked`), all `Family::Parse`: the refusals of Spark's command builders (`DUPLICATE_CLAUSES`,
`INVALID_SQL_SYNTAX.*` of routines, views, partitions and `SHOW FUNCTIONS`, `INVALID_SET_SYNTAX`,
`INVALID_PROPERTY_KEY`/`VALUE`, `INVALID_RESET_COMMAND_FORMAT`, `TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS`,
`UNSUPPORTED_FEATURE.*` of reserved properties, collations and `DESC` columns, `DESCRIBE_JSON_NOT_EXTENDED`,
`CREATE_TABLE_COLUMN_DESCRIPTOR_DUPLICATE`, `UNSUPPORTED_DEFAULT_VALUE.WITH_SUGGESTION`, `_LEGACY_ERROR_TEMP_0031`,
`_0034`, `_0037`, `_0045`, `_0046`, `_0052`, `_0053`). Three were measured under their setting
(`defaultColumn.enabled`, `collation.objectLevel.enabled`, `legacy.blockCreateTempTableUsingProvider`). `DESCRIBE_JSON_NOT_EXTENDED`,
`UNSUPPORTED_FEATURE.DESC_TABLE_COLUMN_JSON` and `.SCHEMA_LEVEL_COLLATIONS` are compilation errors in Spark's source but
reach the caller of `sql()` as a `ParseException` (measured), so their family is `Parse`.
