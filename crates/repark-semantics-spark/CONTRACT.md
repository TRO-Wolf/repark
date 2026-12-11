# Contract: repark-semantics-spark

The navigation map of this crate is [map.md](map.md).

## The one job

Everything that makes the analyzer answer as Spark 4.1.2 answers, written as tables: where a name is looked up
first, which type an operator gives for each pair of types, which casts exist and what each may do, what may be
stored into what, what a result column is called, and which error is reported when two apply. When someone asks
"what does Spark do here", the answer is a row in this crate.

## What it owns

- **The name lookup order** for each clause, the seven binding rules measured on 2026-12-06 among them.
- **The coercion table:** for an operator or a function parameter and the types offered, the conversion Spark
  applies or the error it raises, with ANSI on and with ANSI off.
- **The cast table:** for each pair of types, whether a cast exists, whether Spark applies it implicitly, and
  what it does on a value that does not fit, in each mode.
- **Store assignment:** what may be written into a column of each type, and how.
- **Output column names:** the name Spark gives a result column for each shape of expression.
- **Error precedence:** which condition Spark reports when a statement is wrong in more than one way, and the
  suggestion list of a "column not found" error.
- **The implementation of the analyzer's rule interfaces** over these tables.

## What must always hold

1. **Every row is measured.** A row states what Spark 4.1.2 does, was measured on Spark (by analysis alone, with
   no query run, wherever that is enough), and the measurement can be repeated with the test kit's recorder. A
   row nobody measured does not merge. Reading Spark's source says where to look; it does not replace measuring.
2. **Both modes.** Where ANSI on and off differ, both are rows.
3. **Tables are total.** For every pair of types there is an answer: a conversion, or the error condition. No
   pair falls through to a default.
4. **Rules, not machinery.** There is no scope handling, no tree walking and no id here. The analyzer owns
   those; this crate answers its questions.
5. **Spark is the only authority.** DataFusion's coercion, another engine's rule, or what seems reasonable is
   not a source for a row. Where RePark deliberately differs from Spark, the row says so and points at the
   recorded divergence.
6. **A table is data a reviewer can read.** A rule is a row, not a branch buried in a function, wherever the
   rule is regular enough to be one.

## What it may depend on

`repark-analyzer` (a declared same-ring edge: this crate implements the rule interfaces the analyzer defines),
`repark-plan-spec` (a result column's name is derived from the expression as written), `repark-function-api`,
`repark-types`, `repark-conf` and `repark-error`. The test kit as a `dev` dependency. No outside crate today.

## What it must not contain

- A rule for a dialect other than Spark's. That is another `repark-semantics-*` crate.
- Function implementations or kernels. This crate says which conversion applies; it does not perform it.
- A DataFusion type (rule 6).

## Exit tests

- **A1:** the name lookup rows that the single-table cells of the binding grid need; output names equal Spark's
  on a measured grid.
- **A2 (merge class: verifier):** the result type of every operator and cast for every pair of types, with ANSI
  on and off, and how function arguments are converted: a grid of several thousand cells measured on Spark by
  analysis alone, with 0 cells off.
- **A5:** the precedence rows, measured on a grid of statements that are wrong in two ways.
- **A6 (merge class: verifier):** the store assignment rows the row-change cells need.

Each stage's first step measures on Spark and reads the same piece in Spark's source and in Sail, as the
owner's rule of 2026-12-05 requires. Reading is all it does; nothing is ported.

## Ideas this follows

Spark 4.1.2 as measured; PostgreSQL's cast table, where 249 rows with a context each define every conversion.

## Open cards

Rated by the rule in [the build plan](../../docs/engine/build-plan.md#two-gates-for-the-rule-tables). Each
recorded difference is a named row in `tests/grid/typing/differences.rs` with its cells and both answers pinned.

| Card | Kind | What |
|---|---|---|
| A2-S1-4 | refuses where Spark answers | `BETWEEN` over structs whose strings have different collations. |
| A2-S2-1 | error text | Collations inside structs and arrays of structs: both refuse, with different conditions. |
| A2-S2-2 | error text | Two failures in one `BETWEEN` or comparison: the other condition is reported. Belongs to unit A5. |
| A2-S3-1 to S3-3 | tree shape, parameters, over-declared failure | As recorded in `differences.rs`. |
| A2-C1 | accepts where Spark refuses | A string column inside an explicit `CAST` keeps default collation strength; Spark gives it implicit strength. Not in the corpus. |
| A2-C2 | both directions | A string reference under a call that returns a non-string counts as implicit. Not in the corpus. |
| A2-C5 | test gap | The excuse for S3-2 does not compare `dataType`. |
| A2-C6 | test gap | The grid reports do not assert output names; a name change is caught only through refusal texts. |
| A2-C7 | test gap | The trim setting compared with the wrong case sensitivity is caught by no test. |
| A2-C8 | refuses by name | A qualified collation name is not yet supported. |
| A2-C9 | cost | A long `||` chain costs quadratic time, bounded by the parser's limits. |
| A3a-S2 | error text | Spark raises `INTERNAL_ERROR` for `INTERSECT` and `EXCEPT` of a collated string and an interval; the engine raises `INCOMPATIBLE_COLUMN_TYPE`. Nine cells. |
| A3a-S4 | test gap | The refusal of a value in an inline table that cannot be evaluated is reached by no function the declarations hold (`rand`, `uuid`). |
| A3a-S5 | refuses where Spark answers | The statement tests look functions up in the seven function crates (unit LK1). About 350 cells of the composed set still call a function no crate declares, or at an argument count none declares; about 190 call an aggregate or a generator, which the analyzer refuses by name until its unit. |
| ERR1-C1 | error text | The hint of `INCOMPATIBLE_COLUMN_TYPE` is decided for one column; Spark decides it for the whole operation. A set operation in which a later column also has no common type with ANSI off gets the hint where Spark gives none. No stored cell has that shape. |
| ERR1-C2 | error class | Spark raises the three `INVALID_INLINE_TABLE` conditions from its parser, as a parse error, when every value is resolved at parse time, and from its analyzer otherwise. The engine declares one family, analysis. A door that must raise the parser's class needs a family for each place the condition is raised. |
| A3b-S2 | setting not modelled | `spark.sql.prioritizeOrdinalResolutionInSort.enabled` (internal, default true). With it off Spark resolves an ordinal after carrying keys. The default agrees. |
| A3b-S3 | test gap | The sorted harness compares a sort key by its column references and field steps; a call or a literal inside a key is not compared. Spark records no keys under a top-level `WITH`, so those cells compare columns only. An outer select that drops a column of a sorted derived table is read as dropping a carried key, which gives a false row; no stored cell has that shape. |
| A3b-S4 | stale stored answers | The composed answers were recorded before the recorder's walk passed sorts, distincts, limits and aggregates. Asking Spark again adds lines to about one cell in ten and changes no column; the composed harness reads columns only. |
| LK1-C2 | refuses where Spark answers | A cast of a literal where a function reads a literal's value (`round(x, CAST(0 AS INT))`) is refused; Spark folds it. Three corpus statements. |
| LK1-C3 | differs on stored cells | With the full lookup, three cells of the composed set differ in type and two cells of the two sets in output name; each is a stored row. |
| VAL1-S1 | error text | A set operation over a map or variant column whose alias holds a backtick: Spark reports `INVALID_ATTRIBUTE_NAME_SYNTAX`, the engine the set-operation refusal. Not in the corpus. |
| A3c-S1 | error text | Six cells of the aggregated set. In three, Spark's `INVALID_WHERE_CONDITION` prints the whole `WHERE` condition, which the analyzer cannot print before the condition binds; the engine refuses by name. In three, `MISSING_AGGREGATION` prints a column as the table declares it (`a`) where Spark prints it as the statement wrote it (`A`). |
| A3c-S2 | wrong type, on forms the corpus never uses | `min`, `max` and `collect_set` over a struct whose field carries a comment drop the comment; Spark keeps it. A function's output type carries no field metadata. Five stored cells, two of them inside a subquery. |
| A3c-S3 | not modelled | The `sqlExpr` parameter of Spark's refusal for a grouping key of a type that cannot be grouped is left empty, and the parameters of that condition are not compared. |
| A3c-S4 | test gap | The aggregated harness compares `HAVING` filters in a form that drops literals and function names; keys and aggregate calls are compared in full. In 36 cells the harness reads a filter inside a derived table that Spark's recorded answer does not reach. `BETWEEN` and a non-deterministic sort key are bound in another form than Spark's and give two more rows. |
| A3d-S2 | test gap | The joined harness prints a cast's target type; the aggregated and sorted harnesses do not, because their stored answers were recorded before that form. The recorder stops walking a chain of joins at 64 levels. Where `WHERE`, `ORDER BY` or a later `ON` reads a hidden `USING` key, Spark's plan carries extra items and the cell is a stored row. `BETWEEN` in a join condition is bound in another form than Spark's (12 corpus cells). |
| A3e-S1 | error text | 52 cells of the windowed set. In 29, Spark's message prints a column with its attribute id (`lag(a#12, -1, null)`), which the engine does not print. In 19, `LATERAL_COLUMN_ALIAS_IN_WINDOW` prints Spark's unresolved window, and the engine refuses by name. In 4, Spark lists an aggregate inside the window, or prints the whole window with its frame. `SPECIFIED_WINDOW_FRAME_DIFF_TYPES` is declared in `repark-error` and no rule raises it yet: two value bounds of different types are refused by name. |
| A3e-S2 | wrong binding, on a form the corpus never uses | `lead()` and `lag()` with no argument bind without their input; Spark fills it with `NULL`. Output name, type and nullability are equal. The declarations in the function crate decide it. `nth_value` is declared by no crate (26 corpus statements). |
| A3e-S3 | test gap | The windowed harness does not show the ignore-nulls flag of `first`, `last`, `first_value` and `last_value` in the compared form; only the output name carries it. The recorder prints the seed of `rand` and the engine's call has none. Under a top-level `WITH` Spark's recorded answer holds no window lines. Where a window sits in a derived table, the two walks stop at different places. |
| A4a-S1 | error text | Seven cells of the subquery set. In five, Spark's refusal of a misplaced `IN` or `EXISTS` prints its whole analyzed plan with expression ids, which the engine cannot print; the engine refuses by name. In two, Spark reports an unresolved column before the placement check. An `IN` over a row whose types cannot be ordered is refused by name. |
| A4a-S2 | test gap | The subquery harness does not compare the items of a subquery level topped by an aggregate. Under a `WITH`, Spark's recorded answer holds no items, keys or filters for the level, so 72 cells are stored rows that measure nothing. `BETWEEN` inside a subquery is bound in another form than Spark's (30 corpus rows). 24 binding rows are plan-shape differences with one-line causes in the unit's notes. |
| A4a-S3 | fixture size | The subquery set is 6.3 MiB, the largest. Its 2,209 type-pair cells are one per ordered pair of the 47 typing values, in one ANSI mode, `IN` only. |
| A4b-S1 | wrong accept, on a form the corpus never uses | A comparison of `CAST(<string in one collation> AS STRING)` with a string column in another collation is accepted; Spark reports `INDETERMINATE_COLLATION_IN_EXPRESSION`. It happens with no subquery too: a cast is given default collation strength. One stored cell. |
| A4b-S2 | error text | A correlated scalar subquery in a join's `ON` is refused by name with Spark's `UNSUPPORTED_CORRELATED_SCALAR_SUBQUERY`, which `repark-error` does not hold. Five cells. |
| A4b-S3 | test form | Where a subquery holds `rand()`, a hidden sort item or a `HAVING`, Spark's recorded answer and the engine's print the same binding differently; the outer columns are equal in each. |
| A3f-S1 | error text | Spark's conditions of generators and table functions (`UNSUPPORTED_GENERATOR` and its kinds, the two alias-count mismatches, `UNRESOLVABLE_TABLE_VALUED_FUNCTION`, `NON_STRING_TYPE` for `json_tuple`, and `range`'s refusals of `NULL`, a zero step and an out-of-range bound) are refused by name: `repark-error` does not hold them. About 470 cells of the generated set. |
| A3f-S2 | test form | The generated harness compares items through one projection, and where a derived table, a CTE or a `LIMIT` sits under a generator the two recorded walks stop at different places. About 20 binding rows; the columns are equal in each. A decimal bound of `range` rounded where Spark truncates is caught by two cells only. |
| A3f-S3 | output name | A call's default arguments that Spark prints are not printed: `split(b, sep)` is named without Spark's `-1`. Not in the corpus. Fourteen corpus plans that write a cast as a function differ from Spark's name for another reason than the cast. |
| SET2-S1 | refuses where Spark answers | The output name of `concat_ws` over a collated argument prints the separator without its collation (`concat_ws( , c, c)` where Spark prints `concat_ws(' ' collate UTF8_LCASE, c, c)`), so a statement that reads that column by Spark's name is refused with `UNRESOLVED_COLUMN.WITH_SUGGESTION`. The separator's collation comes from the function's own conversion, not from the step that retypes a literal at the call. One corpus statement. Which functions fold the collation into a literal's name is not measured. |
| GR1-S1 | design | The two unit forms (`timestampadd`, `timestampdiff`) are declared in this crate beside the operators, with their cells in the composed set (`gr1.s1.unitforms0` to `123`), not in `repark-fn-datetime`: Spark's registry does not hold them, only the grammar builds them, and a call by name is refused by Spark. |
| GR1-S2 | refuses where Spark refuses | A `TIME` argument of a unit form is refused as not supported yet; Spark refuses with `DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION` in both modes. The refusal names the output name of an expression in an error, because a `TIME` literal does not print yet. Four stored cells. |
| GR1-S3 | output name | `date_diff(a, b)` is named `datediff(a, b)` where Spark keeps the written alias; `EXTRACT(HOUR FROM a)`, `datepart('DAY', a)` and `make_interval` with defaulted arguments are also named apart from Spark. Older than the unit forms. |
| GR1-S4 | tree shape | In `DATEADD(DAY, n, a + INTERVAL 1 DAY)` Spark keeps a cast to TIMESTAMP around a TIMESTAMP value; the engine binds the same types without it. Names, types and nullability agree. |
| GR1-S5 | for execution | The bound unit is kept as written (`Hour`, `hour`); Spark's evaluator reads it ignoring case. `TIMESTAMPDIFF(DAYOFYEAR, ..)` binds on Spark and fails at run with `INVALID_PARAMETER_VALUE.DATETIME_UNIT`; a quantity past the range fails at run with `DATETIME_OVERFLOW`. |
| FN2-S2 | tree shape | The bound tree prints `try_avg` and `try_sum` under their own names where Spark's tree prints `average` and `sum` in try mode, and lacks `percentile_approx`'s default accuracy. Stored rows. |
| FN2-S3 | refuses where Spark answers | With ANSI off, a percentage array of FLOAT, TINYINT, BIGINT or DECIMAL, or an empty array, is refused with `UNEXPECTED_INPUT_TYPE` where Spark casts it to `ARRAY<DOUBLE>`. No statement reaches it today (FN2-C3 refuses the array first). |
| FN2-S4 | refuses by name | `struct` and `arrays_zip` are not declared: their field names come from the argument expressions, and a function rule sees no argument names. 39 corpus statements stop at `struct`. A bin count, offset or accuracy written as a BIGINT literal past INT, or as a string, is refused as not supported yet where Spark casts or reports `CAST_OVERFLOW`. |
| FL1-C1 | error text | A call of a declared function with an argument count it does not declare stops as `the function <name>, which the function lookup does not hold`, where Spark gives `WRONG_NUM_ARGS.WITHOUT_SUGGESTION` {functionName, expectedNum, actualNum} (fl.N030, N031, N073, N074). The statement falls back, which is safe; among the 1,404 corpus statements stopped at the lookup on 2026-12-11, wrong-arity calls of held names (`abs(1, 2)`, `typeof()`) are counted with the missing functions. |
| FL1-C2 | refuses where Spark answers | An aggregate with `FILTER (WHERE ...)` falls back as `a call with FILTER`; Spark binds `regr_slope(db, i) FILTER (WHERE (g = 1))` (DOUBLE, nullable; fl.N037) and `bitmap_count(bitmap_or_agg(bn) FILTER (WHERE (g = 1)))` (BIGINT; fl.N076). |
| FL1-C3 | error text | A name Spark lacks (`nosuchfn`, `udf`, `make_array`, `negate`, a mixed-case unknown name) stops as `the function <name>, which the function lookup does not hold`; Spark gives `UNRESOLVED_ROUTINE` {routineName as written, searchPath}. fl.N099 to N104 fall back. |
| FL1-C5 | measured fixture | `crates/repark-function-api/tests/fixtures/registry.tsv` says `nanvl` returns a fixed DOUBLE; Spark 4.1.2 gives FLOAT over (FLOAT, FLOAT) and (FLOAT, NULL) (fl.N096, N135, N137). No test compares that row with the declaration; the row stays as recorded. |
| FL1-C6 | refuses where Spark answers | With ANSI off, Spark binds `equal_null` of a BOOLEAN and a number (the testkit's `properties.tsv` legacy rows); the engine falls back as `equal_null over two types the lookup cannot compare`. A number against a TIMESTAMP is not measured and falls back by the same name. |
| FL1-C10 | refuses by name | `nullif` and `nullifzero` are not declared and fall back as before unit FL1. Spark analyzes them through an equality that casts a copy of the first argument but returns it uncast, and one call node cannot hold both. Declaring them needs, through the function api, the comparison's conversion of each argument (one defaulted `Coercion` method, implemented here by the operators' coercion), so that each falls back by its own name where the first argument would be cast. fl.N078 to N089, N124, N125 and N136 then want Spark's outcome again. About 15 corpus statements. |
| FL1-C11 | refuses where Spark answers | `equal_null` over an ARRAY, MAP or STRUCT pair that is not equal apart from nullability falls back. Spark binds some such pairs with casts (`equal_null(array(named_struct('a', 1)), array(named_struct('b', 1)))`, fl.N142; `equal_null(ar, array(1L))`) and refuses others with `BINARY_OP_DIFF_TYPES` (fl.N138 to N141). Binding them needs `<=>`'s per-argument coercion through the function api, as FL1-C10. No corpus statement. |

## Per-file rules

What the grid tests and their fixtures check, case by case. Until 2026-12-11 these sentences were the rows of `tests/grid/map.md` longer than 400 bytes; they moved here word for word, with one link made relative to this file, when that map was cut back to what each file is (owner ruling of 2026-12-11: rules live in the contract, maps point to it). A unit that changes what one of these tests checks changes its row here; the map row changes only when what the file is changes. Since unit FL1 the section also holds the rules of the dialect's source files and tests that units add or change.

| File | Rules |
|---|---|
| `tests/grid/composed.rs`, `tests/grid/joined.rs`, `tests/grid/windowed.rs`, `tests/grid/generated.rs`, `tests/grid/subqueried.rs`, `tests/grid/correlated.rs` | the six stored sets (composed, joined, windowed, generated, subqueried, correlated) and their `tests/fixtures/<set>.*` files: [tests/fixtures/map.md](tests/fixtures/map.md); `windowed.rs`'s `hides` is shared with `subqueried.rs`, which counts a level as grouped only under its first select list, counts every `not yet` name with `outer reference` as an outer reference, and, where Spark prints the unnamed `(OuterReference)`, prints its own outer references the same way and drops `outers [...]` |
| `tests/grid/aggregated.rs`, `tests/fixtures/aggregated.*` | the aggregated set (unit A3c), judged through `judge_all`; `REPARK_AGGREGATED_FRESH=<prefix>` compares a set recorded outside; `aggregated.rs` exports `is_distinct`, `render`, `headed`, `call_parts`, `calls` and `Seen` (`Seen::with_targets` prints a cast's target; answers whose casts print a target use it, older ones keep `Seen::new`); the rule-citation test excuses only `a3c.s1.checks581`'s unprinted WHERE condition (`unprinted_where`), not every refusal by name. The binding render prints the four higher-order functions as Spark's classes (`arraytransform`, `arrayfilter`, `arrayexists`, `arrayforall`), a lambda as `lambdafunction` over its body and one `namedlambdavariable` per parameter, a variable as `namedlambdavariable`. Over a grouped plan whose select projection sits on projections that keep their input and define lateral aliases, the harness reads down to the aggregate and shows a sort or filter key as Spark's recorder does over its alias projections: an aggregate output or a complex alias by `(attribute <name>)` (a key's name is Spark's pretty SQL of its value), an alias of a column one level deep, and a key that recomputes a select item by that item's name. Grouping sets: `aggregated/map.md`. |
| `tests/grid/dml.rs` | builds each cell's world from the names in its statement as the grid's Spark run made it, and pins the 337 cells by count: an inner, ambiguous or top-level name that binds, or a Spark refusal the engine gives, is answered in full; each cell's outer references, as the table and column each reads, are compared with Spark's (`grid337.outer.tsv`); a cell Spark refuses must refuse with Spark's condition; the cells left stop at a named refusal (`not yet: a scalar, EXISTS or IN subquery with an outer reference in its FROM`: 9301 and 9302, a subquery that starts with WITH, where Spark reads the target; `not yet: an outer reference`: 9317 and 9318, two levels out, where Spark says `UNRESOLVED_COLUMN.WITH_SUGGESTION`). Counts: 302 compared by column, 31 Spark refusals equal, 4 stopped. |
| `tests/fixtures/grid337.outer.tsv` | for each of the 337 row-change cells, Spark 4.1.2's answer (`answered` or `refused <condition>`) and the outer references of its analyzed plan (`EXPLAIN EXTENDED` on Iceberg, a hadoop catalog), each written `catalog.namespace.table.column`, sorted, without repeats, `-` for none; the target table is created per cell with the grid's columns, the side tables by their family, and a bare `t_N` that is not a CTE is a temporary view over `ice.ns.sv`, as `spark_world` builds it. |
| `tests/grid/lambdas.rs` | lambda cells by rows: binds each statement of `fixtures/lambdas.rows.tsv` over `ice.ns.h` and compares Spark's names, types with every nullability and rows (an evaluator of Scan, Values, Project, Filter and Sort, with the higher-order functions below), or the fallback construct, or Spark's condition and parameters. The evaluator folds (`aggregate`, `reduce`), zips with NULL padding, walks map entries (`map_filter`, `transform_values`, `transform_keys`; a NULL or duplicate key fails), merges two maps (`map_zip_with`), sorts by a comparator, and casts between the value kinds it holds (card LAM1-C6 closed); five tests by family (G, Z, M, S rows; refusals and run-time failures) and one test of each lambda parameter's type and nullability over the bound plan. The evaluator also runs `Generate` (explode, posexplode, inline, stack, json_tuple, range; `_outer` and an outer node give one NULL row) and `Join` (inner, left, semi, anti; a condition that reads the outer row), with struct values (`Row(x=1, y='a')`), over two more columns of `ice.ns.h`: `p` (array of structs) and `j` (JSON text); the dependent join (each left row is the outer scope of the inner plan; `Left` keeps an unmatched row with NULLs), outer references, aggregates (count, sum, max, min), LIMIT/OFFSET and a set operation (`lambdas/lateral.rs` `combined`) are evaluated too, and `not`; `checked_in` reads another rows file; the evaluator reads a map element and gives a generator the outer row; it also runs a scalar, `EXISTS` or `IN` subquery with the current row as its outer row, over `ice.ns.t (k)` (rows 1 and 2; `lambdas/subqueries.rs`). |
| `tests/grid/lambdas/lateral.rs` | LATERAL cells by rows: table functions (unit LAT1), subqueries (unit LAT2, prefix `sub.`), select-list cells (unit LAT3, prefix `sel.`) and set-operation and outer-star cells (unit LAT4, prefixes `set.`, `star.`) and outer references in the subquery's `FROM` (unit LAT5, prefix `sfr.`); generators over a subquery under LATERAL VIEW, in a select list and under `, LATERAL` or `JOIN LATERAL` (unit FIX1, prefix `view.`) and a window named by a GROUP BY ordinal with its neighbours and Spark's order of refusals for it (unit FIX1, prefix `win.`), compared by names and types where Spark answers, by Spark's condition where the engine gives it and by the engine's own name where it falls back (two tests); each statement of `fixtures/lateral.rows.tsv` binds through `support::bind`, which runs the plan validator, and compares Spark's names, types with nullability and rows, or Spark's condition and parameters, or the engine's own name; two plan tests for table functions (the generator without a condition is the `Generate` LATERAL VIEW binds; a condition filters an inner generator and an uncorrelated call joins); a plan test of the dependent join's kind, its correlation and the sides its condition reads, with a LATERAL subquery nested in another, of select-list correlations (`[id && k]`, `[s && k]`) and of the set-operation cases (`sets.rs`); a test of the fallback names by position, with an earlier failure before each reach refusal (set-operation and star fall-backs too), which also reads the select-list names and the outer references two levels out that stay `an outer reference`; and one test that a LATERAL subquery and a non-lateral table function keep their answers |
| `tests/grid/lambdas/lateral/from.rs` | the LAT5 cases of a `LATERAL` subquery's `FROM`: the dependent join's correlation when the outer row is read in a derived table, a join condition, a set operation in a derived table or a nested dependent join's outer side (`nested`); a join inside the subquery keeps its outer condition, for left, semi, anti and inner joins (`join`); the fallback names of the `FROM` forms that stay refused (some behind an earlier failure), in an `EXISTS` and in a nested `LATERAL` join |
| `tests/grid/lambdas/subqueries.rs` | the scalar, `EXISTS` and `IN` subquery cells by rows (`qry.`, [`tests/fixtures/subqueries.rows.tsv`](tests/fixtures/map.md)) in five tests: Spark's names, types and rows for a subquery whose `FROM` reads the outer row; Spark's condition or the engine's own name for each refused form; a generator over the outer row, which binds only where its select has no `FROM`; the outer columns each `FROM` reads at depth one; the fall-back names by position |
| `tests/grid/metadata.rs` | the 109 measured metadata-column cells (`tests/fixtures/mc.rows.tsv`): the time-travel cells M42..M45 bound as `travelled.rs` does, a refusal's condition and every measured parameter compared with Spark's; the world gains `t4` (version 3, `id int, w string`); six tests: the cells, each bound cell's metadata reads at the ordinal their name holds, reads per scan, join side, outer and derived reads, and the version 3 stand-in |
| `src/operators/rules.rs` | `replaced` gives the chained casts of the functions Spark replaces by an operator (unit FL1): `equal_null` runs `<=>`'s own coercion and gives each argument its first cast (a retyped NULL gets none); `nanvl` casts a NULL-typed second argument to the first argument's type. `SparkTypes::chained` (`src/types.rs`, through `operators::chained`) asks it before the operator rows; the operators' own coercion is unchanged. |
| `tests/grid/measured.rs`, `tests/fixtures/fl.rows.tsv` | FL1: binds the 142 cells of `fl.rows.tsv` (measured on Spark 4.1.2, both modes) over their tables, the table `w` built as the FL1 check built it, and asserts with no list of exceptions the names, full types and nullability of each bound cell (82), the condition and every parameter of each refusal (28), and the fall-back name of the rest (the cells of `nullif` and `nullifzero`, of wrong argument counts, `FILTER`, names Spark lacks, and fl.N138 to N142, the complex pairs of `equal_null`); compares each bound call's argument casts with Spark's analyzed text (92 calls; `equal_null`, which Spark's analyzed text prints uncast, is compared through the testkit's cells); one named test per cast kind of `equal_null` and `nanvl`. |
