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
| FN2-S1 | output name | The three-argument `nth_value` is named `nth_value(v, 1, true)` where Spark prints `nth_value(v, 1) ignore nulls`, and `nth_value(v, 1, false)` where Spark prints no suffix. Type and nullability agree. Not in the corpus. |
| FN2-S2 | tree shape | The bound tree prints `try_avg` and `try_sum` under their own names where Spark's tree prints `average` and `sum` in try mode, and lacks `percentile_approx`'s default accuracy. Stored rows. |
| FN2-S3 | refuses where Spark answers | With ANSI off, a percentage array of FLOAT, TINYINT, BIGINT or DECIMAL, or an empty array, is refused with `UNEXPECTED_INPUT_TYPE` where Spark casts it to `ARRAY<DOUBLE>`. No statement reaches it today (FN2-C3 refuses the array first). |
| FN2-S4 | refuses by name | `struct` and `arrays_zip` are not declared: their field names come from the argument expressions, and a function rule sees no argument names. 39 corpus statements stop at `struct`. A bin count, offset or accuracy written as a BIGINT literal past INT, or as a string, is refused as not supported yet where Spark casts or reports `CAST_OVERFLOW`. |
