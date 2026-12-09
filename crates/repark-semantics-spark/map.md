# repark-semantics-spark: Spark's rules, as measured tables in one place

**Ring 3 (analysis) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit A1.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Notes for the next unit

Not contract text. Unit A1, 2026-12-07. The grid is `tests/fixtures/binding.requests.txt` and
`binding.answers.txt`: 3,140 cells of Spark 4.1.2 with Iceberg 1.11.0, recorded by the recorder's `binding`
kind (analysis alone: each projected item and filter with every column as its ordinal in the one relation
read, and each extraction as a step). `b.*` (2,890): a table `ice.ns.t` with columns named like the table,
an alias, the namespace and the catalog, read ten ways (no alias; aliased `q`, `a`, `k`, `st`, `t`; a
temporary view `t` with and without an alias; an alias list; `USE ice.ns` then `t`), 132 spellings in the
`SELECT` list and 25 in `WHERE`, under both `spark.sql.caseSensitive` settings. `n.*` (210): output names of
105 written items. `g.*` (16): the SELECT forms of the 337-cell grid's eight top-level cells. `x.*` (24):
lateral aliases, literal functions, metadata columns, extraction refusals, filters, a duplicate alias name.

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

**Measured results.** Grid (`b`, `x`): 2,914 cells, 855 bound equal, 2,051 refused with Spark's condition, 8
reported not supported yet (a lateral alias, a literal function, a metadata column, a non-boolean filter, each
under both settings), 0 off. Output names (`n`): 79 equal (73 named, 6 refused with Spark's condition), 131
reported for a later unit. The 337 cells: 8 bound in full, 329 with the outer statement bound and the
subquery reported for A4, none bound differently.

**The corpus** (`tests/grid/corpus.rs`, ignored; `REPARK_ANALYZER_CORPUS` names a file of the P0 corpus's
70,201 accepted query texts, one per line, escaped): counted by what stops each, and its single-relation
projection items by output-name class. `REPARK_ANALYZER_CORPUS_STOP` (the stop to keep) and `REPARK_ANALYZER_CORPUS_PLANS` (a file for the plan of each statement bound in full) are read by the same test. The corpus records no catalog, so a statement that reads a table stops
at the table's description; its count is the in-reach upper bound, not a bound count. It binds against `every_function` (the dialect's declarations and the seven `repark-fn-*` crates), not the test kit's suite.

**Unit A2, 2026-12-07: types.** Measured by the recorder's `typing` kind (analysis alone, both ANSI settings
per tuple, one stored answer when they agree): `tests/fixtures/typing.{ops1,ops2,more,extra}`. A citation is
`cell:tuple` (`op.add:4,5` is `c4 + c5` over the 47-column population `p`; `edge.020.ansi` a `rows` cell).
The population and the reason for each instance, the grids and their counts: the PR body and step 0's
design. A tuple whose Spark type RePark cannot hold (`IndeterminateStringType`) is stored `unheld`.

| File | Holds |
|---|---|
| `src/class.rs` | `Class`, the 26 type classes a row names; `class_of`; the numeric precedence |
| `src/casts.rs` | `CAST_ROWS` (from, to, when, legacy, ansi, cells), first match wins, nested types recurse with Spark's nullability rule; `NULL_ROWS` (the nullability a cast adds); `up_cast`; `FAIL_ROWS` and `can_fail` |
| `src/settings.rs` | `SETTINGS`; the `Rules` a snapshot gives, or the setting refused by name |
| `src/common.rs` | tightest and wider common types (ANSI and legacy) in one walk that visits each pair of nodes once (linear in the depth; `common/tests.rs` counts the visits), decimal widening and bounding, nested merge |
| `src/coercion.rs` | `SparkCoercion` (function-api's `Coercion`): the implicit conversion to an `Expect` per mode; `EXPECTS`, the site of a function that converts nothing but a NULL |
| `src/collation.rs` | `COLLATING` (where Spark puts arguments on one collation: comparisons, `IN`, `concat`, `CASE`); over the strengths the analyzer derives, explicit wins, then a single implicit one; two explicit is `COLLATION_MISMATCH.EXPLICIT`, two implicit `INDETERMINATE_COLLATION_IN_EXPRESSION`; `COLLATE`'s type |
| `src/types.rs` | `SparkTypes` (the analyzer's `TypeRules`): written type, cast, CASE, element key, chained casts, spelled names, `COLLATE` and the collation of arguments |
| `src/operators.rs`, `src/operators/` | `OPERATORS` (one row per binary operator: family, accepted types, result, ordering, null safety, can fail per mode, cells); `declarations()`; `rules.rs` (Spark's steps in order: strings, decimal precision, boolean equality, division, implicit casts, ExpectsInputTypes' NULL); `datetime.rs` (date, timestamp, TIME and interval arithmetic: which kernel, which casts, its spelling); `lists.rs` (`IN`, `LIKE`, `concat`); `literals.rs` (`LITERAL_REWRITES`, `BOOLEAN_EQUALITY`); `failing.rs` (`FAILING`; `DATE` plus a day-time interval or an integral can fail in both modes: constant folding at the maximum date raises, `fail.118max`, `fail.119max`); `table.rs`, `steps.rs`; `LITERAL_FUNCTIONS` (`current_date` and kin, cited by `name.*`); `between()` |
| `src/output.rs` | names and error text of calls, casts and `CASE`; `SPELLINGS` (a function Spark prints another way: `(IF(a, b, c))`) |
| `src/relations.rs` | the relation rule table (unit A3a): `RelationTable`, `SPARK_RELATIONS`, `spark_error`, `LimitCheck`, `SetBan`, `SetMerge` and `merged` (Spark's set output type), `operator_name`, `holds` |
| `src/sorts.rs` | `SPARK_SORTS`: where a sort key is looked up, that a failed or ambiguous lookup falls through, the default direction and null order, the ordinal setting and its condition, `ORDER BY ALL`, the types that cannot be sorted and the types `DISTINCT` refuses; each rule cites cells of the sorted set |
| `tests/grid/composed.rs`, `tests/fixtures/composed.*` | the composed set: 4,189 cells (unit A3a), binding against `every_function`; `REPARK_REWRITE_DIFFERENCES=1` rewrites `composed.differences.tsv`, `REPARK_COMPOSED_FRESH=<prefix>` compares a set recorded outside. ERR1's thirteen relation conditions compare parameters (`differing_parameters`, field `parameters`), others by name. Tests: `the_statement_lookup_holds_a_function_of_every_placed_family` (the kit's `placement.tsv`); `a_function_of_no_scalar_kind_is_refused_by_its_name`. the typing and composed harnesses tolerate no `TRY` message of the validator (no `TRY_LOWER_BOUND`); every bound plan of the typing, composed and sorted grids passes the validator. |
| `tests/grid/sorted.rs`, `tests/fixtures/sorted.*` | the sorted set beside the composed set, on the same lookup; `REPARK_SORTED_FRESH` names a fresh set |

**Relation conditions, unit ERR1.** The relation rules' `limit` refusals carry Spark's `dataType` (for `DATA_TYPE`) and `v` (for `IS_NEGATIVE`). `operator_name` prints `EXCEPT ALL` and `INTERSECT ALL` for the ALL forms (Spark's `Except.nodeName` and `Intersect.nodeName` add " All"); `UNION ALL` stays `UNION`. `INCOMPATIBLE_COLUMN_TYPE`'s `hint` is `relations::ANSI_OFF_HINT` when ANSI is on and the column's two types have a common type with ANSI off (Spark's `TypeCoercionValidation.getHintForOperatorCoercion`). Spark asks this of every column of the operation; `TypeRules::set_column` sees one column, so a statement whose later column also has no common type with ANSI off gets the hint where Spark gives none (no stored cell has that shape).

Example rows and their cells. Cast: `both(STRINGS, NUMERIC)` — `cast.int:15` (`CAST(c15 AS INT)`, typed in both
modes). Nullability: `forced(FLOATING, INTEGRAL, Yes)` — `cast.int:7` (nullable over a non-null double).
Operator: `arith("+", .., Accepts::NumericOrInterval, Failure::WITH_ANSI)` — `op.add:4,5`, `edge.020.ansi`.

**Generating rules, proved by the grid cell by cell** (`tests/grid/typing.rs` walks every tuple of every cell
through the analyzer in both modes and fails on an answer that differs; `REPARK_NOT_SUPPORTED_YET` is counted
apart and never as equal): a cast exists when the first row holding (from class, to class) says so for the mode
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

**Fix round of A2, 2026-12-08** (`typing.fix`: `lit`, `set`, `tdef`, `case`, `names`, `char`, `mapkey`,
`fail` cells). All grids: 216,186 cell-modes, 66,617 equal, 109,904 refused equal, 39,637 not yet, 28 known,
0 off (these counts do not cover `typing.fix2`; see Fix 2 of A2 at the end); every not-yet and known class has its exact count in `tests/grid/typing/excuses.rs`, and a function the
test declares (`coalesce`, `array`, `map`, `greatest`, `IF`) is counted not yet, never equal. Spark's rules
also turn on things a column's type does not show; each is a table here.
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
  `STRING COLLATE NULL` (`indeterminate_sql`). The harness's `COLLATE NULL` excuse now excuses only the `dataType` parameter (every other parameter is compared, and Spark's text must hold `COLLATE NULL` and the engine's must not).
- *Can fail* (`FAIL_ROWS` for casts, `FAILING` for operators, each row citing executed `fail.*` edges in both
  modes): interval arithmetic and interval casts fail in both modes, a cast between an interval and a number
  when the ranges allow it (`Fails::Range`); a `VARIANT` source in both; `LIKE`, `ILIKE`, `RLIKE` in both
  (pattern errors); floating arithmetic and casts to floating types never; `/`, `%`, `div` under ANSI; a cast from `DATE` to `TIMESTAMP` or `TIMESTAMP_NTZ`, and between `TIMESTAMP` and `TIMESTAMP_NTZ`, fails in both modes (long overflow; the second only in a session zone other than UTC: `fail.165`); a cast from a timestamp to `DATE` never; `DATE - DATE` and timestamp minus timestamp fail in both modes; `TIME` plus or minus a day-time interval fails in both modes (`DATETIME_OVERFLOW`); negation of a decimal of 35 or more digits fails in both modes (`FailingRow::digits`), of a narrower exact type under ANSI.
- *Depth.* Every recursive walk over a type or a printed shape takes `stack::Depth` and `descend`, or is a loop.
- *Not yet, by name:* `CHAR`/`VARCHAR` columns (the analyzer's `CharColumn`), a `CASE` whose literal `TRUE`
  makes it not nullable (the plan validator's rule), refusal text the dialect cannot print.

**Fix 2 of A2.** `typing.fix2` holds 18 executed edges, `fail.163`-`fail.165` and `fail.167`-`fail.181` (both modes), the max-date edges `fail.118max` and `fail.119max` (both modes), 8 `over.*` edges (ANSI), 28 typing cells of the second review (`va.*`, `vd.*`, `vf.*`, `vg.*`, `vh.*`, `vk.*`, `vl.*`) and 3 `vw.` cells (a nested `CASE`; a string reference only in `ELSE`). The known differences live in `tests/grid/typing/differences.rs` (each with its reason, kind, the one field it excuses and its cells) and are counted in `tests/grid/typing/excuses.rs`; the over-declared failures of S3-3 are `OVER_DECLARED` in `tests/grid/typing/differences.rs`.
