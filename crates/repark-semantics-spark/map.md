# repark-semantics-spark: Spark's rules, as measured tables in one place

**Ring 3 (analysis) of RePark's own engine.** Status: the measured Spark rule tables, one per file, as the Files table below lists them.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Notes for the next unit

Not contract text. Unit A1, 2026-12-07. The grid and its cells are in [tests/grid/map.md](tests/grid/map.md).

**The rule table** (`names.rs`, each row with the cells that justify it; the tests check every cited cell):

| Row | Spark | Cells |
|---|---|---|
| Order | `Qualified(3)`, `(2)`, `(1)`, `Bare`, then the same four over hidden columns | b.ci.0037, 0007, 0005, 0137; x.ci.0006, 0005 |
| Qualifier match | the written parts are the last parts of the qualifier | b.ci.0007, 0085, 0097; b.cs.0085; g.ci.9291 |
| A failed step | refuses (R4) | x.ci.0004, b.ci.0012 |
| Qualifiers | unaliased table: catalog, namespace, name; temporary view: its name; aliased (also an alias list): the alias only (R6) | b.ci.0037, 0181, 0137, 0797, 0799, 0973; g.ci.9294 |
| Steps | struct by name or text key: field; array of structs by name: every element's field; array: item; map: value (a dotted name is a key); other: `INVALID_EXTRACT_BASE_FIELD_TYPE` | b.ci.0003, 0008, 0009; n.ci.0016, 0014; x.ci.0003 |
| Star | a relation's qualifier first, then a struct column | b.ci.0654, 0126, 0124, 0132 |
| Literal functions | `current_date`, `current_timestamp`, `current_time`, `current_user`, `user`, `session_user`, `grouping__id` when no column binds | x.ci.0002 |
| Lateral aliases | an earlier item's name when no column binds | x.ci.0001 |
| Identifiers | `caseSensitive=false`: Java's `equalsIgnoreCase`, character by character; `true`: exact | every `b.cs` cell |
| Operators | the registry name each operator calls (`+`, `=`, `negative`, `isnotnull`...) | F5a's `registry.tsv` |

**Output names** (`output.rs`, `OUTPUT_CELLS`): an alias; a column as written (`withName`); a path by its last
written part; a star by the declared names; an element as `input[key]` and a field by key as `input.key`, a
path inside them printed in full (`st.y.z` for `st.y['z']`); an integer, decimal, string, null, boolean,
date, binary or interval literal as Spark's pretty form. Unit A2 adds calls and operators (infix, prefix,
postfix, `LIKE`, `IN`, function form, a kernel's spelling), casts (a cast of a named value keeps the name),
`CASE`, `COLLATE`, and float, double (Java's text) and timestamp literals (`name.*`).

| File | Holds |
|---|---|
| `src/class.rs` | `Class`, the 26 type classes a row names; `class_of`; the numeric precedence |
| `src/casts.rs` | `CAST_ROWS` (from, to, when, legacy, ansi, cells), first match wins, nested types recurse with Spark's nullability rule; `NULL_ROWS` (the nullability a cast adds); `up_cast`; `FAIL_ROWS` and `can_fail` |
| `src/settings.rs` | `SETTINGS`; the `Rules` a snapshot gives, or the setting refused by name |
| `src/common.rs` | tightest and wider common types (ANSI and legacy) in one walk that visits each pair of nodes once (linear in the depth; `common/tests.rs` counts the visits), decimal widening and bounding, nested merge |
| `src/coercion.rs` | `SparkCoercion` (function-api's `Coercion`): the implicit conversion to an `Expect` per mode; `EXPECTS`, the site of a function that converts nothing but a NULL |
| `src/collation.rs` | `COLLATING` (where Spark puts arguments on one collation: comparisons, `IN`, `concat`, `CASE`); over the strengths the analyzer derives, explicit wins, then a single implicit one; two explicit is `COLLATION_MISMATCH.EXPLICIT`, two implicit `INDETERMINATE_COLLATION_IN_EXPRESSION`; `COLLATE`'s type |
| `src/types.rs` | `SparkTypes` (the analyzer's `TypeRules`): written type, cast, CASE, element key, chained casts, spelled names, `COLLATE` and the collation of arguments |
| `src/operators.rs`, `src/operators/` | The operator table and its rule files: [src/operators/map.md](src/operators/map.md). |
| `src/output.rs` | names and error text of calls, casts and `CASE`; `SPELLINGS` (a function Spark prints another way: `(IF(a, b, c))`; `from_json`, `from_csv` and `from_xml` with the input only, never the schema or options; `try_make_timestamp` with seven arguments printed as six, never the zone); names `scalarsubquery()`, `exists()` and `(<value> IN (listquery()))`, a row of values as `named_struct(...)`; `CAST_FUNCTIONS` (boolean, tinyint, smallint, int, bigint, float, double, decimal, string, binary, date, timestamp; builtin only): a cast written as a function prints as its argument inside a name, as Spark's `usePrettyExpression` prints a cast with no user-specified tag; a written `CAST(x AS T)` keeps `CAST(x AS T)`; a unit form prints its unit without quotes in an error as in a name (`timestampadd(HOUR, 1, ts)`, Spark's `TimestampAdd.sql`); `Shape::Variable` prints as `namedlambdavariable()` and `Shape::Lambda` as `lambdafunction(<body>, namedlambdavariable() x arity)` (measured T05, T06, F06, E05); `SPELLINGS` also holds `aggregate`/3 and `reduce`/3 (the default finish `lambdafunction(namedlambdavariable(), namedlambdavariable())`, cells lambdas.G05, G06, G40, G41) and `array_sort`/1 (Spark's default comparator, cell lambdas.S09). An outer column prints `outer(<qualifier>.<name>)` and names its item by its column name (`repark-analyzer` CONTRACT.md, cards LAT3). |
| `src/relations.rs` | the relation rule table (unit A3a): `RelationTable`, `SPARK_RELATIONS`, `spark_error`, `LimitCheck`, `SetBan`, `SetMerge` and `merged` (Spark's set output type), `SetMatch` and `matched` (`SetMatch::Position` for `UNION`, `SetMatch::Names` for `INTERSECT` and `EXCEPT`), `operator_name`, `holds`; `travel_time`: Spark's TimeTravelSpec for literals (seconds for integers and decimals, session-zone local time for DATE and TIMESTAMP_NTZ under a fixed offset, INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT for NULL and booleans; cells tt1.*). A DATE whose midnight is past the 64-bit microsecond range falls back as `time travel to a timestamp out of range` (Spark: ArithmeticException long overflow; cells travelled.edges D01-D08); the zone-offset and TIMESTAMP_NTZ steps were already checked. |
| `src/sorts.rs` | `SPARK_SORTS`: where a sort key is looked up, that a failed or ambiguous lookup falls through, the default direction and null order, the ordinal setting and its condition, `ORDER BY ALL`, the types that cannot be sorted and the types `DISTINCT` refuses; each rule cites cells of the sorted set |
| `src/aggregates.rs` | `SPARK_AGGREGATES` (unit A3c): the aggregate table with its cited cells, and the flags `GROUP_BY_ORDINAL` and `GROUP_BY_ALIASES`. `misplaced` raises each condition with Spark's parameters, `AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION` among them; `Misplaced::Where` stays refused by name as "the output name of an expression in an error", since Spark's `condition` parameter prints the whole WHERE condition, which the analyzer cannot print before the condition binds. `quoted_if_needed` is Spark's `QuotingUtils.quoteIfNeeded` for the alias in `aggExpr`. `approx_count_distinct` shows its first argument only. |
| `src/joins.rs` | the join rule table (unit A3d): `JoinTable`, `SPARK_JOINS`, each row citing cells of the joined set; `not_boolean` raises `JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE` with `joinCondition` and `conditionType`; `SPARK_JOINS.not_deterministic` raises `INVALID_NON_DETERMINISTIC_EXPRESSIONS` with `sqlExprs` (cells `c.s9.more2` to `more5`) |
| `src/windows.rs` | `SPARK_WINDOWS` (unit A3e): the window table, each rule citing cells of the windowed set: default and fixed frames, placement conditions, frame checks, the RANGE cast and pair rules, the output-name template; `takes_order` (`rank`, `dense_rank`, `percent_rank`); `refuse` raises every window condition with Spark's parameters (unit ERR3): `range_types` (the expected type text of a RANGE bound) and `negated_offset` (`lag`'s offset, printed negated in `_LEGACY_ERROR_TEMP_1037`) are new rules; `frame_fault` prints the frame and, for the RANGE checks, the window specification, each as Spark's `sqlExpr`; `frame_tree` and `required_tree` print Spark's `specifiedwindowframe(RowFrame, ...)` form for `_LEGACY_ERROR_TEMP_1036`; `name` now goes through `spec_text`; `null_flag` and `flag_suffix` cite clause cells; `refuse` raises `INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX` for `DISTINCT`, `FILTER CLAUSE` and `IGNORE NULLS`; the `_LEGACY_ERROR_TEMP_1037` argument text prints a boolean |
| `src/generators.rs` | `SPARK_GENERATORS`: where a generator may stand and the condition of each place, the alias-count, not-a-generator, unregistered-table-function, table-alias and range-arity conditions, Spark's table function names, and range's column `id`; each row cites `gn.*` cells |
| `src/subqueries.rs` | Spark's subquery rows: for each kind and each place, allowed or the condition Spark reports; the conditions of a scalar subquery of two columns, an `IN` of another length and an `IN` whose pairs fail the `IN` list rule (`InTypes`: `INDETERMINATE_COLLATION_IN_EXPRESSION` when a pair's collations conflict, `DATATYPE_MISMATCH.INVALID_ORDERING_TYPE` with function `` `insubquery` `` when the one pair has a common type with no order, else `IN_SUBQUERY_DATA_TYPE_MISMATCH`, whose `mismatchedColumns` lists each pair of unequal types as `(<qualified sql>:<catalog type>, ...)`). All are raised with Spark's parameters (unit ERR4); `UNSUPPORTED_IN_EXISTS_SUBQUERY` stays refused by name, as its `treeNode` is Spark's analyzed plan with expression ids. An ordering failure of an `IN` of more than one column is refused by name (Spark prints the struct of the coerced values). `correlated`: where a subquery that reads an outer column may stand; a scalar one in a join's `ON` is refused with `UNSUPPORTED_CORRELATED_SCALAR_SUBQUERY`, which `repark-error` does not hold, so it is refused by name with that condition. |
| `tests/grid/`, `tests/fixtures/` | The grids, their harnesses and fixtures: [tests/grid/map.md](tests/grid/map.md); the stored sets' fixtures: [tests/fixtures/map.md](tests/fixtures/map.md). |

**Relation conditions, unit ERR1.** The relation rules' `limit` refusals carry Spark's `dataType` (for `DATA_TYPE`) and `v` (for `IS_NEGATIVE`). `operator_name` prints `EXCEPT ALL` and `INTERSECT ALL` for the ALL forms (Spark's `Except.nodeName` and `Intersect.nodeName` add " All"); `UNION ALL` stays `UNION`. `INCOMPATIBLE_COLUMN_TYPE`'s `hint` is `relations::ANSI_OFF_HINT` when ANSI is on and the column's two types have a common type with ANSI off (Spark's `TypeCoercionValidation.getHintForOperatorCoercion`). Spark asks this of every column of the operation; `TypeRules::set_column` sees one column, so a statement whose later column also has no common type with ANSI off gets the hint where Spark gives none (no stored cell has that shape).

Example rows and their cells. Cast: `both(STRINGS, NUMERIC)` — `cast.int:15` (`CAST(c15 AS INT)`, typed in both
modes). Nullability: `forced(FLOATING, INTEGRAL, Yes)` — `cast.int:7` (nullable over a non-null double).
Operator: `arith("+", .., Accepts::NumericOrInterval, Failure::WITH_ANSI)` — `op.add:4,5`, `edge.020.ansi`.

**Generating rules, proved by the grid cell by cell** (the harness is in [tests/grid/map.md](tests/grid/map.md)): a cast exists when the first row holding (from class, to class) says so for the mode
(`TRY_CAST`: ANSI's flat rows, legacy's nested rule); a pair no row holds is refused with Spark's condition and
suggestion. An operator applies Spark's coercion steps in order until nothing changes; a step that would cast a
value twice is reported to the analyzer as a chain (`TypeRules::chained`), so `c2 = c9` stores both casts.
Datetime arithmetic picks Spark's kernel from the operand classes; RePark keeps the operator and the kernel is
the executor's choice by argument types; the name and error text are the kernel's (`TypeRules::spelled`).

`BETWEEN` is Spark's `With`: the value is compared with each bound by the comparison's own coercion and, being a
shared reference, has default collation strength, so a bound's implicit collation wins.

**Measured but not used yet:** `contains` and `concat_ws` (`coll.*`, not in the lookup); store assignment (A6).
Not measured: the strength of a cast to a collated string and of a call over strings of two strengths (the
table says default and strongest).

**Fix round of A2, 2026-12-08.** Spark's rules also turn on things a column's type does not show; each is a table here.
- *Literals.* An integral literal beside a decimal is cast to `DECIMAL(digits, 0)` (`Side::minimum_decimal`;
  a `TINYINT` literal keeps its type's width, as `DataTypeUtils.fromLiteral`). An integral value compared by
  `<`, `<=`, `>`, `>=` with a decimal literal meets a `BIGINT` literal, floored or ceiled, or the call is
  `TRUE` or `FALSE` past the `BIGINT` range (`LITERAL_REWRITES`). Legacy `bool = 1` is `bool`, `= 0` is
  `NOT bool`, `<=>` adds `IS NOT NULL` (`BOOLEAN_EQUALITY`). The analyzer applies these (`Operators::replaced`).
- *Settings* (`SETTINGS`, `settings.rs`). Modelled under both values: `spark.sql.ansi.enabled`,
  `spark.sql.caseSensitive` (struct field names in common types; comparisons and `IN` ignore names, as
  `equalsStructurally`), `spark.sql.timeType.enabled` (off: a written `TIME` is `UNSUPPORTED_TIME_TYPE`; a
  `TIME` literal and `current_time` still type). Every other setting that changes a type, a cast, a refusal or
  a nullability at analysis is refused by name at its other value, each row citing a cell where Spark answers
  differently. The refused list also gains `spark.sql.collation.trim.enabled=false` (cell `va.set.trimoff2:0`) and
  `spark.sql.stableDerivedColumnAlias.enabled=true` (cell `vg.add:0`). Refused, not modelled: the parser's
  `trim_collations` option is not fed from settings anywhere today, so modelling it would mean new wiring.
- *`CASE`.* A condition must be `BOOLEAN` (`UNEXPECTED_INPUT_TYPE`, after `DATA_DIFF_TYPES`); nullability
  stops at the first literal `TRUE` (`CaseWhen.nullable`); the collation step is skipped when a value holds no
  string, as `findLeastCommonStringType` folds over every value; values that become one indeterminate type
  report a non-boolean condition first (`case.u.shape`).
- *Collation by shape.* Inputs' collations merge by shape (`mergeStructurally`): a string meets an array's
  strings, structs merge by position, other pairs must be equal; where that fails no collation step runs and
  the type error stands (`coll.shape.*`); a `CASE` whose values merge but stay unlike lists them with Spark's
  `STRING COLLATE NULL` (`indeterminate_sql`).
- *Can fail* (`FAIL_ROWS` for casts, `FAILING` for operators, each row citing executed `fail.*` edges in both
  modes): interval arithmetic and interval casts fail in both modes, a cast between an interval and a number
  when the ranges allow it (`Fails::Range`); a `VARIANT` source in both; `LIKE`, `ILIKE`, `RLIKE` in both
  (pattern errors); floating arithmetic and casts to floating types never; `/`, `%`, `div` under ANSI; a cast from `DATE` to `TIMESTAMP` or `TIMESTAMP_NTZ`, and between `TIMESTAMP` and `TIMESTAMP_NTZ`, fails in both modes (long overflow; the second only in a session zone other than UTC: `fail.165`); a cast from a timestamp to `DATE` never; `DATE - DATE` and timestamp minus timestamp fail in both modes; `TIME` plus or minus a day-time interval fails in both modes (`DATETIME_OVERFLOW`); negation of a decimal of 35 or more digits fails in both modes (`FailingRow::digits`), of a narrower exact type under ANSI.
- *Depth.* Every recursive walk over a type or a printed shape takes `stack::Depth` and `descend`, or is a loop.
- *Not yet, by name:* `CHAR`/`VARCHAR` columns (the analyzer's `CharColumn`), a `CASE` whose literal `TRUE`
  makes it not nullable (the plan validator's rule), refusal text the dialect cannot print.
