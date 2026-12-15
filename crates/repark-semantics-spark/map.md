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
| Long qualifiers | `long_qualifiers`: `EveryLength { beyond: 3 }`; a scope holding a longer qualifier looks up every written length (`matchWithFourOrMoreQualifierParts`) | qual1.N036, N037, N041, N060, N125, N126, N140, N156 |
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
| `src/class.rs` | `Class` (28 classes a row names), `class_of`; numeric precedence; NS1 classes `TimestampNs`/`TimestampTzNs` |
| `src/nanos.rs` | RePark's nanos rules (not Spark's; Spark 4.1.2 refuses both): cast table (target-then-input nullability), NULL coercion, floor cast to `TIMESTAMP`, proven `coalesce` only, `CASE`, `unnamed` output names; tests in `nanos/tests.rs`. |
| `src/casts.rs` | `CAST_ROWS` (from, to, when, legacy, ansi, cells), first match, nested recursion with Spark's nullability; `NULL_ROWS` (added nullability); `up_cast`; `FAIL_ROWS`, `can_fail` |
| `src/settings.rs` | `SETTINGS`; the `Rules` a snapshot gives, or the setting refused by name |
| `src/common.rs` | tightest and wider common types (ANSI, legacy) in one walk visiting each node pair once (`common/tests.rs` counts visits), decimal widening/bounding, nested merge |
| `src/coercion.rs` | `SparkCoercion` (function-api's `Coercion`): the implicit conversion to an `Expect` per mode; `EXPECTS`, the site of a function that converts nothing but a NULL; unit NAMES2: arrays coerce by Spark's element-nullability rule |
| `src/collation.rs` | `COLLATING` (comparisons, `IN`, `concat`, `CASE`); explicit wins, then one implicit; two explicit is `COLLATION_MISMATCH.EXPLICIT`, two implicit `INDETERMINATE_COLLATION_IN_EXPRESSION`; `COLLATE`'s type; unit FWG1: `collated_with_origins` merges `CollationOrigin` left to right (`Conflict` -> `COLLATION_MISMATCH.EXPLICIT`, `Indeterminate` fall-back) |
| `src/types.rs` | `SparkTypes` (the analyzer's `TypeRules`): written type, cast, CASE, element key, chained casts, spelled names, `COLLATE`, collation; NAMES2 TIME gate (`implicit_cast`/`check_call`, backstop `allow_cast`/`allow_call`); FWG1 `collated_origins`; DTX1/DTA1/DTT1: `Locale.ROOT` extract gate, `try_add`/`try_subtract` as `+`/`-`, TIME promotion, `make_timestamp*` NULL-Time fallback; NS1: `cast` asks `nanos` first for a cast holding a nanosecond type |
| `src/operators.rs`, `src/operators/` | The operator table and its rule files; DTA1: `try_temporal` routes temporal `try_add`/`try_subtract`/`try_multiply`/`try_divide` through `+`/`-`/`*`/`/`, always nullable; `chained` delegates likewise: [src/operators/map.md](src/operators/map.md). |
| `src/output.rs` | names/error text of calls, casts, `CASE`; `SPELLINGS`/`CAST_FUNCTIONS`; NAMES2 literals/`extract` FROM; FWG1 `FILTER (WHERE ...)`/`WITHIN GROUP`, `current_time`/`try_to_time` spellings, `spelled_only`; DTT1: 2/3-argument `make_timestamp_ltz` spellings as `make_timestamp(...)`, `try_make_timestamp_ntz`/2 wrapped Rules: [CONTRACT.md](CONTRACT.md#per-file-rules). |
| `src/fields.rs` | the field name Spark gives a `struct` or `arrays_zip` argument Rules: [CONTRACT.md](CONTRACT.md#per-file-rules). |
| `src/relations.rs` | relation table (A3a): `RelationTable`, `SPARK_RELATIONS`, `spark_error`, `LimitCheck`, `SetBan`, `SetMerge`/`merged`, `SetMatch`/`matched` (`::Position` UNION, `::Names` INTERSECT/EXCEPT), `operator_name`, `holds`; `travel_time` (tt1.*); out-of-range DATE falls back by name (travelled.edges D01-D08). |
| `src/sorts.rs` | `SPARK_SORTS`: where a sort key is looked up, that a failed or ambiguous lookup falls through, the default direction and null order, the ordinal setting and its condition, `ORDER BY ALL`, the types that cannot be sorted and the types `DISTINCT` refuses; each rule cites cells of the sorted set |
| `src/aggregates.rs` | `SPARK_AGGREGATES` (A3c), flags `GROUP_BY_ORDINAL`/`GROUP_BY_ALIASES`; `misplaced` conditions with Spark's parameters, `Misplaced::Where` refused by name; FWG1: `ordered` (`percentile_cont`, `percentile_disc`, `mode`, `listagg`), `syntax_aliases` (`fwg1.*`), `within_group_role`/`syntax_name`/`within_group_name`/`filter_refusal`/`within_group_refusal`. |
| `src/joins.rs` | the join rule table (unit A3d): `JoinTable`, `SPARK_JOINS`, each row citing cells of the joined set; `not_boolean` raises `JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE` with `joinCondition` and `conditionType`; `SPARK_JOINS.not_deterministic` raises `INVALID_NON_DETERMINISTIC_EXPRESSIONS` with `sqlExprs` (cells `c.s9.more2` to `more5`) |
| `src/windows.rs` | `SPARK_WINDOWS` (A3e): frames/placement/checks; `takes_order` (`rank`, `dense_rank`, `percent_rank`); `refuse` (ERR3): `range_types`, `negated_offset` (`_LEGACY_ERROR_TEMP_1037`); `frame_tree`/`required_tree` (`specifiedwindowframe(...)`, `_LEGACY_ERROR_TEMP_1036`), `null_flag`/`flag_suffix`; clause refusals `INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX`. |
| `src/generators.rs` | `SPARK_GENERATORS`: where a generator may stand and the condition of each place, the alias-count, not-a-generator, unregistered-table-function, table-alias and range-arity conditions, Spark's table function names, and range's column `id`; each row cites `gn.*` cells |
| `src/subqueries.rs` | Spark's subquery rows per kind/place (ERR4): scalar/`IN` arity and `InTypes` failures (`INDETERMINATE_COLLATION_IN_EXPRESSION`, `DATATYPE_MISMATCH.INVALID_ORDERING_TYPE`, `IN_SUBQUERY_DATA_TYPE_MISMATCH`/`mismatchedColumns`); `UNSUPPORTED_IN_EXISTS_SUBQUERY` refused by name (`treeNode`); `correlated` outer-reading subqueries (`UNSUPPORTED_CORRELATED_SCALAR_SUBQUERY`). |
| `src/changes.rs` | `SparkChanges` (`SPARK_CHANGES`, unit A6): Spark's store rule (`Cast.canANSIStoreAssign` through `store_assignable`, an ANSI cast in both ANSI modes) and Spark's row-change refusals with every parameter: `refusal_parameters` builds a refusal's condition and parameters, `SparkChanges::refuse` hands them to `spark_error`; an unresolved MERGE proposal prints through `precedence::by_name` Rules: [CONTRACT.md](CONTRACT.md#per-file-rules). |
| `src/precedence.rs`, `src/precedence/` | `SparkPrecedence`: error order (`similar`, `by_name`), `registered` (533 names), `yields`; NAMES2: `UNSUPPORTED_TIME_TYPE` rank (`direct_time_call`); QUAL1: `star_columns` UTF-16 star-expand order (qual1.N082, N118, N185); DT round: `early_check`/`order_list_checked` (tests in `precedence/tests.rs`) Rules: [CONTRACT.md](CONTRACT.md#per-file-rules). |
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

**Measured but not used yet:** `contains` and `concat_ws` (`coll.*`, not in the lookup).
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
