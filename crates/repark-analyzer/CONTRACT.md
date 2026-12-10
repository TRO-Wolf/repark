# Contract: repark-analyzer

The navigation map of this crate is [map.md](map.md).

## The one job

Take a plan spec, the loaded table descriptions, the function lookup, a dialect's rule tables and a settings
snapshot, and return the bound logical plan or the one error the dialect says to report. This is the only place
in the engine where a name is turned into a column, a table or a function.

The crate is the machinery. What Spark does in each case is not written here: it is a table in
`repark-semantics-spark`, reached through the interfaces this crate defines. A second dialect brings its own
tables and uses the same machinery.

## What it owns

- **The scope stack.** What names are visible at a point in a statement, in which order they are searched, and
  what each clause may see.
- **The id allocator.** Column ids for one query, minted in a fixed order.
- **Binding** of relations, expressions, subqueries with their outer references, and row changes.
- **Type checking driven by tables:** it asks the dialect which conversion applies and inserts the cast.
- **The rule interfaces** a dialect implements: the name lookup order, the coercion and cast tables, store
  assignment, the names of output columns, and which error wins.
- **The pre-pass** that lists the tables and functions a plan spec refers to, so the caller can load their
  descriptions before analysis starts.

## What must always hold

1. **A name is bound once, here.** The output holds no unresolved node; the logical plan has no type for one.
   Nothing downstream resolves a name again (rule 1).
2. **The output is valid.** Every plan this crate returns passes the logical plan's validator. The validator
   runs on every analyzer output in tests.
3. **It is a pure function.** The same plan spec, descriptions, function lookup, tables and snapshot give the
   same plan with the same ids, on every run and every machine. No input or output, no clock, no randomness; a
   value such as the query's start time is passed in by the caller.
4. **Scopes are explicit.** Every lookup goes through the scope stack in the order the dialect's table gives.
   There is no lookup that goes around it.
5. **One error, the dialect's choice.** When a statement is wrong in more than one way, the error returned is
   the one the dialect's precedence table selects.
6. **Row changes are bound here.** What each clause of `DELETE`, `UPDATE` and `MERGE` can see is decided here,
   with source and target columns told apart by id, and the row identifier added as a column no user name can
   reach. Nothing later re-reads a row-change condition as text.
7. **Fallback is decided here and early.** While the old route exists, a statement the new front cannot bind
   yet is reported as "not supported yet" during analysis, before any file is written. It is never discovered
   half way through a write.
8. **No Spark constant in this crate.** A rule that could differ between dialects is behind a rule interface.
9. **No speed and no meaning rewrites.** The analyzer resolves and types. Rewrites that give a construct its
   meaning are the lowering stage's; rewrites for speed are the optimizer's.
10. **State is passed** (rule 7): no global, no thread-local.
11. **A time-travelled scan reads what the description says.** The clause becomes the connector's time-travel
    request; the scan uses the schema of the description that answered it, never the current schema by
    assumption. The dialect's rule folds a timestamp only where it folds exactly as the dialect's engine
    does; anything else is not supported yet, by name.

## What it may depend on

`repark-plan-spec`, `repark-plan-logical`, `repark-function-api`, `repark-connector-api`, `repark-types`,
`repark-conf` and `repark-error`. The test kit as a `dev` dependency. No outside crate today.

## What it must not contain

- `repark-semantics-spark` or any other dialect crate as a product dependency. The dialect depends on this
  crate, not the other way round.
- Catalog access, execution, or a DataFusion type (rule 6).

## Exit tests

- **A1** scopes and names: the single-table rows of the 337-cell binding grid bind as Spark binds them; output
  names equal Spark's on a measured grid.
- **A3** relational shapes: output columns equal Spark's for every corpus statement with joins, aggregates,
  windows, set operations, common table expressions, values and generators.
- **A4** subqueries: the subquery rows of the binding grid; Spark's subquery test files in the nightly.
- **A5** which error wins: the error condition equals Spark's on a measured grid of wrong statements.
- **A6** (merge class: verifier) row-change binding: all 337 cells of the binding grid bind as Spark binds them.

**Stop rule:** if more than one `SELECT` in ten of the corpus still falls back after A1 to A5, the switch of
`SELECT` waits and the analyzer units are planned again.

## Open cards

Rated by the rule in [the build plan](../../docs/engine/build-plan.md#two-gates-for-the-rule-tables). Each is a
stored row of `crates/repark-semantics-spark/tests/fixtures/composed.differences.tsv` with both answers.

| Card | Kind | What |
|---|---|---|
| A3a-C1 | refuses where Spark answers | `WITH RECURSIVE` is refused by name. The corpus holds 104 such statements. |
| A3a-C2 | refuses where Spark answers | A `LIMIT` or `OFFSET` value that is foldable but no literal (`1 + 1`, `CAST(1 AS INT)`, `abs(-1)`) is refused by name: the analyzer evaluates nothing. Three corpus statements use a cast. |
| A3a-C3 | refuses where Spark answers | A common table expression is bound again at each read, under a budget of 4,096 bindings. A chain in which each definition reads the one before it twice is refused from 11 deep, and so are 5,000 reads of one definition. Cost stays bounded. |
| A3a-C4 | error text | `LIMIT ?`, `LIMIT :n` and `LIMIT (SELECT 1)` are refused by name, where Spark reports an unbound parameter or an unfoldable limit. |
| A3a-C6 | latent | The analyzer ignores the column list of a `Values` relation, which the SQL parser always leaves empty. |
| A3b-C1 | refuses where Spark answers | `SORT BY` and `CLUSTER BY` are refused by name, and `DISTRIBUTE BY` as the relation Repartition. Four corpus statements. |
| A3b-C2 | refuses where Spark answers | A sort key qualified by a table of the first side of a set operation (`... UNION ALL ... ORDER BY p.a`) is not found: Spark's union keeps the first side's qualifiers. Not in the corpus. |
| A3b-C3 | refuses where Spark answers | A sort key the select list dropped is carried through one projection only. Spark carries it through every single-input node but `DISTINCT`, an alias and a pipe, so `(SELECT a FROM p LIMIT 1) ORDER BY b` answers there. Not in the corpus. |
| A3b-C4 | latent | A dialect whose sort lookup does not start with the output columns gets an internal error; Spark's starts there. |
| A3b-C5 | not measured | Which error wins when a sort key is wrong in two ways, or `DISTINCT` meets another error, belongs to unit A5. |
| VAL1-C1 | tree shape | The later side of an `INTERSECT` or `EXCEPT` whose struct field names differ from the first side's only in letter case gets a cast Spark does not add. The cast cannot fail, the output type is Spark's, and the plan is valid. |
| A3c-C1 | refuses where Spark answers | A select expression equal to a grouping key only after Spark reorders operands (`1 + a` or `1 + a + 1` against the key `a + 1`) is refused as missing from the keys. Not in the corpus. |
| A3c-C3 | refuses where Spark answers | In an aggregate query: a lateral column alias (14 corpus statements); `ORDER BY ALL`; a `GROUP BY` name that is only a generated select name; a pipe `AGGREGATE` with an expression key; a select item equal to a non-deterministic key written with the same seed (`a + rand(1)`). |
| A3c-C4 | refuses where Spark answers | `PIVOT`, `UNPIVOT` and `FILTER (WHERE ...)` are refused by name. `GROUPING SETS`, `ROLLUP` and `CUBE` bind since unit GS1 (cards GS1-C1 to GS1-C7), and `grouping()`, `grouping_id()` and `grouping__id` since unit GRP1 (cards GRP1-C1 to GRP1-C5). |
| A3c-C5 | cost | Binding an aggregate query grows with the square of the select list's length: about 4.5 seconds for 2,000 items in a debug build. It ends, and the answers are right. |
| A3c-C6 | latent | The check of a select item against the keys does not look inside a lambda or a subquery. A lambda in a grouped query outside an aggregate's argument is refused before it (LAM1-C3); a subquery is refused before it. |
| A3d-C1 | wrong column order, on a form the corpus never uses | A qualified star whose qualifier names three `USING` sides lists the hidden keys in the order of the relations; Spark lists the newest first. Two stored cells. |
| A3d-C2 | wrong columns, on a form the corpus never uses | `USING (a, a)`: Spark lists the hidden key twice under a qualified star, the engine once. |
| A3d-C3 | refuses where Spark answers | An aliased join in parentheses, `(q JOIN r USING (a)) x`, is refused by name. A `LATERAL` join is refused by name; it is the first stop of 212 corpus statements and belongs to the subquery unit. `NATURAL` with `LEFT SEMI` or `LEFT ANTI` is refused by name, where Spark fails without a condition. |
| A3d-C4 | error text | After `FULL JOIN ... USING`, `HAVING` over a qualified key gives another condition than Spark's. An aggregate or a window in a join's `ON` is refused by name, where Spark reports an unsupported expression. Where a name is ambiguous and wrong in a second way, which error wins belongs to unit A5. |
| A3e-C1 | refuses where Spark answers | A window call with `IGNORE NULLS` (14 corpus statements); a window inside another window's arguments or keys; a frame bound, or a `lag` or `lead` offset, that is foldable but no literal (`1 + 1`), since the analyzer evaluates nothing; `lag(a, -2147483648)`. `QUALIFY` is a parse error in Spark 4.1.2 and here. |
| A3e-C2 | wrong accept, on a form the corpus never uses | With ANSI on, a `RANGE` bound whose cast to the sort key's type overflows (`ORDER BY CAST(a AS TINYINT) RANGE ... 300 FOLLOWING`) is accepted; Spark reports `CAST_OVERFLOW`. With ANSI off the engine refuses one such frame that Spark answers. |
| A3e-C3 | rule in the wrong crate | The comparison of a frame's two literal bounds, with the conversion of each bound to the sort key's type, is written in this crate. It is Spark's rule and belongs behind the dialect's interface (invariant 8). The answers equal Spark's on the stored cells. |
| A3e-C4 | plan shape | `rank(count(*)) OVER (...)` with `GROUP BY` adds an aggregate that nothing reads; Spark adds none. `ORDER BY DATE'...' + a` inside `OVER` binds as an addition where Spark binds a date function. Output equal in both. |
| A3e-C5 | error text | A window in a grouped query with `HAVING`, a lateral alias in a ranking window's keys, `GROUP BY` over a window, and `cume_dist(a)` or `row_number(a)` give another condition than Spark's, or list one invalid expression where Spark lists all. |
| A4a-C1 | refuses where Spark answers | An outer reference is bound one level out, inside the `WHERE` of the subquery's own query (unit A4b). Anywhere else it is refused by name and never bound: the inner select list, `GROUP BY`, `HAVING`, `ORDER BY`, a join's `ON` inside the subquery, an aggregate's or a window's argument, a derived table or a set operation inside the subquery, a subquery that starts with `WITH`, two levels out, and `LATERAL`. Spark answers many of these. Two of the 337 cells of the row-change grid and six corpus statements stop here. |
| A4a-C2 | refuses where Spark answers | `IN` and `NOT IN` over structs whose field names differ, where Spark compares by position and casts nothing: the logical plan's validator refuses an uncast pair of different names, so the engine refuses by name. A call inside an inline table (`VALUES (array(1))`) is refused by name, because no function's foldability is declared yet; about 118 corpus statements. |
| A4a-C3 | error text | Three cases are refused as not supported yet where Spark reports an unresolved column: a name two levels out, an ambiguous outer name, and a missing field of an outer struct. `HAVING` with an ungrouped column beside a subquery gives another condition than Spark's. |
| A4a-C4 | plan shape | For struct and array pairs of an `IN` the engine adds a cast Spark leaves out; the result's type and nullability agree. Where only the value is cast Spark keeps a projection over the inner plan that the engine does not. |
| A4b-C1 | printed name | Where the subject of a `BETWEEN` is an outer column, the engine lists that column twice in the subquery's printed name (`exists(a, a)`); Spark lists it once. The set of outer columns the plan carries is the same. Not in the corpus. |
| A4b-C2 | error text | `HAVING EXISTS (... outer column ...)` where the outer column is not grouped, and an outer name two levels out or ambiguous: both engines refuse, with different conditions. |
| A3f-C1 | refuses where Spark answers | A generator in an aggregate query; a generator over another generator's alias in the same select list (a lateral column alias); `range` over a foldable expression, a double or a string; a table function reading a column of an earlier relation; the DataFrame `Range` relation. `inline`, `inline_outer`, `stack` and three other table functions are declared by no crate. |
| A3f-C2 | refuses where Spark fails | A generator whose argument holds a window function is refused by name; Spark fails on it too, most often with its own internal error. A statement that stacks more than 4,089 generators or `LATERAL VIEW`s is refused by name at the logical plan's depth limit; Spark was not measured at that size. |
| A3f-C3 | error text | A generator in `GROUP BY`, `HAVING`, `ORDER BY` or inside an expression of a grouped select list keeps a refusal by name where Spark names its own condition. `range(0, (SELECT 1))` gives another condition than Spark's. |
| A3f-C4 | latent | Spark's parser lowercases a `LATERAL VIEW` alias, so `T.X` under `spark.sql.caseSensitive` can differ from Spark. |
| SET2-C1 | error text | `ORDER BY ALL` over `GROUP BY` where the input holds a column named `all` that is not grouped, with `spark.sql.caseSensitive` off: the engine reports `MISSING_AGGREGATION`, Spark `UNRESOLVED_COLUMN.WITH_SUGGESTION`. Two stored cells (`set2f1.s1.orderall12`, `13`). |
| SET2-C2 | refuses by name | A `UNION` of inline tables whose values are `named_struct` calls is refused as not supported yet (the call in an inline table), where Spark answers; it falls back. |
| GR1-C1 | refuses where Spark refuses | A call written by name to a function only the grammar builds (`` `timestampadd`(HOUR, ..) ``, a unit Spark's grammar lacks, a backticked, qualified or computed unit, two or four arguments, named arguments, `DISTINCT`), `interval (a + 1) days` (which Spark reads as a call to `interval`), and a parameter marker in the unit's place are refused as not supported yet, so they fall back; Spark refuses each with `UNRESOLVED_ROUTINE`, `UNRESOLVED_COLUMN`, `WRONG_NUM_ARGS` or `INVALID_PARAMETER_VALUE.DATETIME_UNIT`. Refusing as Spark does needs the registry and the session's functions. |
| GR1-C2 | error text | A unit form followed by `FILTER (...)` or `OVER (...)` is a parse error in the engine's parser; Spark reads an ordinary call and reports `UNRESOLVED_ROUTINE`. Both refuse. Not in the corpus. |
| GR1-C3 | test gap | No test pins which argument of `TIMESTAMPDIFF` the `TIME` refusal names, and no bind-time code reads the time-zone facet of the unit forms, so two seeded defects there pass every test; neither changes an answer today. |
| FN2-C1 | output name | The whole output name of a declared function is compared with Spark's on every typed cell; 70 functions still differ and are stored with exact counts and reasons in the test kit (an alias Spark prints as written, defaults that depend on another argument or a session setting, `date_part`'s `YEAR FROM` form and others). Blocks the switch of SELECT. |
| FN2-C3 | refuses by name | Only a literal is passed to a function rule as foldable, so `percentile_approx(a, array(0.25, 0.75))`, a `CAST` of a literal or `0.25 + 0.25` as percentage, accuracy, bin count or offset is refused as not supported yet where Spark answers; it falls back. Ten corpus statements. |
| FN2-C4 | refuses by name | A declared function called with an argument count its declaration lacks is reported as a function the lookup does not hold, whether Spark takes that count or refuses it with `WRONG_NUM_ARGS`. 43 corpus statements over 32 names; they fall back. |
| FN2-C6 | accepts where Spark refuses | One stored cell (`a3.k143`) binds where Spark refuses with `FAILED_TO_PARSE_TOO_COMPLEX`: the parsers' depth limits differ. One corpus statement. |
| DEF1-C1 | refuses by name | A scalar call written through an alias (`position(a, s)`, `substr(s, 2)`) that leaves out a defaulted argument is refused as not supported yet: Spark prints the alias as written, the scalar printer prints the declaration's name. Twelve corpus statements fall back; six of them (`substr` with two arguments) bound before the defaults were declared, under a name Spark does not print. |
| DEF1-C2 | refuses by name | A call that would append a string default beside a string argument in a collation other than `UTF8_BINARY` (`mask(s COLLATE UTF8_LCASE)`, `replace(c, 'a')` over a collated column) is refused as not supported yet: Spark retypes each defaulted literal to that collation and prints it with the collation. |
| DEF1-C3 | test gap | The type of a NULL default in the bound tree is pinned by no test: `mask`'s NULL default typed VOID where Spark types it STRING passes every test. The declaration types it STRING. |
| DEF1-C4 | accepts where Spark refuses | `regexp_replace(s, p, r, 0)` binds where Spark refuses the position with `DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE`, and `overlay` over two different explicit collations binds where Spark refuses with `COLLATION_MISMATCH.EXPLICIT`. One corpus statement each. Older than the defaults. |
| WIN2-C1 | refuses where Spark refuses | A window-only function written with no `OVER`, with or without a clause, is refused as not supported yet; Spark refuses with `WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE`, a condition `repark-error` lacks. 27 stored cells. |
| WIN2-C2 | refuses by name | `lag` and `lead` with `IGNORE NULLS` are refused as not supported yet where Spark answers: the bound window function has no slot for the flag. They fall back. |
| WIN2-C3 | error text | Where a clause and another error meet on one window call, the engine names the clause and Spark names the other: a missing named window beside a `WINDOW` clause (`MISSING_WINDOW_SPECIFICATION`), an invalid argument of `lag` beside `DISTINCT` or `FILTER` (`FAILED_FUNCTION_CALL`, `INVALID_PARAMETER_VALUE.BOOLEAN`), an invalid `FILTER` condition of an aggregate beside `IGNORE NULLS` (`INVALID_AGGREGATE_FILTER`), and `rank(DISTINCT)` with no argument, which Spark reads as a column. Both refuse. Not in the corpus. |
| WIN2-C4 | not measured | A function alias used with a clause, and `nth_value` over an unordered window without `IGNORE NULLS`. |
| AGG2-C1 | refuses where Spark answers | Over a `HAVING`, an `ORDER BY` aggregate binds only while the `HAVING` adds nothing beside the select list. Where Spark matches a `HAVING` expression to a select expression only after reordering operands (`1 + sum(b)` against `sum(b) + 1`), and wherever the select list holds an expression and the `HAVING` adds something, the statement falls back. Where the aggregates differ only by operand order (`max(a + b)` selected, `max(b + a)` in `HAVING`), the engine reports `UNSUPPORTED_EXPR_FOR_OPERATOR` and Spark answers. Not in the corpus. |
| AGG2-C2 | refuses by name | Three forms fall back where Spark refuses with its own condition: an `ORDER BY` aggregate over a column that is neither a key nor shown, under a `HAVING` that adds something (`UNRESOLVED_COLUMN.WITH_SUGGESTION`); a `HAVING` expression with a nondeterministic call that a select item repeats; an `ORDER BY` aggregate over a name that is both a select alias and another input column (`MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION`). `HAVING sum(b) > 0 ORDER BY b` over an ungrouped `b` reports `MISSING_AGGREGATION` where Spark reports an unresolved column. |
| AGG2-C3 | accepts where Spark refuses | Without `HAVING`, an `ORDER BY` aggregate over a name that is both a select alias and another input column binds (`SELECT a, sum(b) AS b FROM p GROUP BY a ORDER BY max(b)`); Spark refuses with `MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION`. Older than the `HAVING` rule; measured on twelve forms, not stored. Not found in the corpus. |
| AGG2-C4 | test gap | The aggregated harness compares keys, filters, aggregates and sort keys, not where the trimming projection sits, and under a wrapping query (a CTE or a derived table) the recorded plan holds only the outer columns, so no stored cell checks the inner sort key there. |
| AGG2-C5 | refuses where Spark answers | A window function in the select list beside `HAVING` and an `ORDER BY` aggregate stays refused by name; `SORT BY` beside `HAVING` and an outer reference in `HAVING` fall back. Four windowed corpus statements with an aggregate in `ORDER BY` and no `HAVING` report `UNSUPPORTED_EXPR_FOR_OPERATOR` where Spark reports an unresolved column. A commuted aggregate in `HAVING` or `ORDER BY` alone adds a second aggregate where Spark reuses one; `HAVING CASE ... END` lacks Spark's cast to BOOLEAN. |
| GS1-C1 | refuses by name | A grouping-set query binds only when every grouping key is a column reference. Any other key (arithmetic, a cast, a function, a literal, a subquery, a struct field, an alias or ordinal of an expression) makes the statement fall back, by the name `GROUPING SETS, ROLLUP or CUBE with an expression key`: Spark decides whether an expression above the aggregate reads such a key by its semantic equality (operand order of commutative operators, casts, `BETWEEN` kept as one expression), which the engine lacks. Three independent checks each found a query returning wrong rows before this rule. Six corpus statements with stand-in tables fall back by it; Spark answers them. |
| GS1-C3 | refuses where Spark answers | Under grouping sets these fall back where Spark answers: an expression above the aggregate that nests a never-null key some set leaves out (`a + 1`, `HAVING a > 0`); `HAVING` or `ORDER BY` over a column or an aggregate the select list does not hold; an `ORDER BY` expression over an aggregate that reads a key (Spark sums the keys as the set nulls them); a window function; a key or a bare select column written in another letter case than its column, and one key written in two ways (Spark names the output by the key's spelling). |
| GS1-C4 | error text | An aggregate in a grouping set is refused by name where Spark reports `MISSING_GROUP_BY`; more than 64 keys is refused by name where Spark reports `GROUPING_SIZE_LIMIT_EXCEEDED`, a condition `repark-error` lacks; `ROLLUP()` with no key is a parse error where Spark reports `UNRESOLVED_ROUTINE`. More than 4,096 sets is refused by name; Spark has no such limit and answers a `CUBE` of 13. |
| GS1-C5 | for execution | The plan carries the sets by key position in Spark's order (`ROLLUP` from every key down to the empty set, `CUBE` in the order of Spark's grouping id, the cross product of several `GROUP BY` elements with the left element outer) and a grouping id whose bit `n-1-i` is set when key `i` is left out. Duplicate sets are kept: `GROUPING SETS ((a), (a))` returns each group twice, as Spark's hidden position column makes it. |
| GS1-C6 | test gap | The corpus test binds each statement and does not run the plan validator over the bound plan; the stored cells and the rows test do. The rows test evaluates the bound plan over five rows for the operators it knows and judges the rest by rule. |
| GS1-C7 | latent | `k BETWEEN 1 AND v` binds as two comparisons; Spark keeps one `Between` expression and does not hold the two forms equal. Under grouping sets that read the wrong key (now a fallback, GS1-C1). Not measured elsewhere: the output name of an unaliased `BETWEEN`, and a select, `HAVING`, `ORDER BY` or window key matched to a plain `GROUP BY` key by bound equality. |
| GRP1-C1 | refuses where Spark answers | These fall back by name where Spark answers: a grouping function inside an aggregate (`sum(grouping(k))`, `max(grouping_id())`, an aggregate's `FILTER` that reads one) or in a window's `ORDER BY`; a key written as an ordinal beside a grouping function; `grouping__id` inside an unaliased expression; `grouping__id` in `HAVING` beside a select alias of that name (Spark reads the alias); grouping functions in both `HAVING` and `ORDER BY` of one query. Not in the corpus. |
| GRP1-C2 | refuses where Spark refuses | These fall back by name where Spark names its own condition: a select alias as the argument, or a key written as an alias (`GROUPING_COLUMN_MISMATCH`); a grouping function in `HAVING` or `ORDER BY` over a column the select list does not show under its own name (`UNRESOLVED_COLUMN.WITH_SUGGESTION`, whose suggestion order the engine does not reproduce). A statement that passes the grouping function and stops at a test's own function is refused as not supported yet where Spark reports `UNRESOLVED_ROUTINE`. |
| GRP1-C3 | error text | `GROUPING_COLUMN_MISMATCH` and `GROUPING_ID_COLUMN_MISMATCH` print column names where Spark prints its expression ids (`v#1108`). `UNSUPPORTED_GROUPING_EXPRESSION` is raised at the call outside a grouped query and at the end of the grouped binding inside one; Spark raises it last over the whole plan, so an error Spark ranks higher elsewhere in the statement is not measured. |
| GRP1-C4 | for execution | `grouping(c)` binds to `cast((shiftright(grouping id, n-1-i) & 1) as tinyint)`, never null, where `i` is the place of `c` among the distinct keys in first-written order; `grouping_id()`, `grouping__id` and `grouping_id(the keys in order)` bind to the grouping id, a bigint never null (33 keys give 8589934591, 64 keys -1). In `HAVING` and `ORDER BY` the id is a hidden column of the aggregate. |
| GRP1-C5 | test gap | The rows test prints a single-column row as `(5)` where Spark's recorded form is `(5,)`, so such a cell is never compared by rows. The state a subquery saves for grouping placeholders has no test that fails without it. The corpus statements that now bind and read a grouping function over a table have no Spark rows; the eleven over inline values equal Spark's rows. The functions' names and rule live in the analyzer, not in the dialect crate. |
| LAM1-C2 | refuses where Spark answers | These fall back by name where Spark answers: a field of a lambda variable (`x -> x.f`, one corpus statement); a window function inside a lambda; a higher-order function whose second argument is no lambda (`transform(a, 42)`, which Spark binds through a hidden lambda: three corpus statements). |
| LAM1-C3 | refuses where Spark answers | A lambda in a grouped query's key, select list, `HAVING` or `ORDER BY`, outside an aggregate's argument, falls back by name: each lambda has its own parameter ids, so `GROUP BY transform(a, x -> x + 1)` never equals the same select item, where Spark holds the two equal. A lambda inside an aggregate's argument binds. Not in the corpus. |
| LAM1-C4 | refuses where Spark refuses | These fall back by name where Spark names its own condition, none of which `repark-error` holds: a parameter count the function does not take and two parameters of one name (`INVALID_LAMBDA_FUNCTION_CALL` and its kinds); a lambda given to a function that takes none; a subquery anywhere in a higher-order call (`UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.HIGHER_ORDER_FUNCTION`); an aggregate inside a lambda (`MISSING_GROUP_BY`). An unresolved name inside a lambda, and a lambda variable used outside its lambda, give `UNRESOLVED_COLUMN` with qualified column names in the suggestion where Spark suggests the short names. |
| LAM1-C5 | for execution | A lambda's parameters are columns of their own with the element's type and nullability (the index parameter of `transform` and `filter` is an INT that is never null); a variable resolves before a column of the same name, ignoring letter case; an inner parameter shadows an outer one. `transform` gives an array of the body's type and nullability; `exists` and `forall` are nullable when the array or the body is, with three-valued logic over NULL elements. |
| LAM2-C1 | refuses where Spark answers | These fall back by name where Spark answers: `map_zip_with` over maps whose key types differ (Spark casts to the wider key type when one exists, casts STRING against INT with ANSI off and refuses with `DATATYPE_MISMATCH.MAP_ZIP_WITH_DIFF_TYPES` with ANSI on); an `aggregate` whose merge lambda gives NULL for a typed start value; a struct accumulator read by field; an aggregate function inside a lambda, and a lambda call in a grouped query outside an aggregate's argument (LAM1-C3); a merge, finish or other argument that is no lambda where a lambda is due (Spark binds a hidden lambda: four corpus statements). |
| LAM2-C2 | refuses where Spark refuses | These fall back by name where Spark names its own condition: a parameter count the function does not take (`INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH`, 14 corpus statements); a first argument that is no array or map (`UNEXPECTED_INPUT_TYPE`, with the lambda printed by its written names); an `array_sort` comparator that does not return INT (`DATATYPE_MISMATCH.UNEXPECTED_RETURN_TYPE`, a condition `repark-error` lacks). |
| LAM2-C3 | for execution | `aggregate` and `reduce` without a finish bind with three arguments; Spark's plan holds the identity finish as a fourth, so a missing finish is the identity. Bound forms Spark fails at run time: integer overflow in the fold with ANSI on, a duplicate or a NULL map key from `transform_keys`, a comparator that returns NULL. A comparator that is not a total order gives rows that depend on the sort algorithm: Spark sorts with Java's TimSort, and one stored cell is compared by name and type only for that reason. Spark reads the NULL of a not-null array element as its type's zero. |
| LAM2-C4 | test gap | The test kit's own text for a bound lambda writes the parameter names where Spark prints `namedlambdavariable()`; those name cells are a stored class of the kit, and the analyzer's output name is pinned by the grid's lambda cells. The kit lists a function's lambda positions as every position after the first, so its generator would draw a lambda for `aggregate`'s start value; the typing cells of these functions are written by hand. |
| TT1-C1 | refuses where Spark answers | `TIMESTAMP AS OF` falls back by name where Spark answers: a string or a `CAST` of a string (38 corpus statements; Spark's string-to-timestamp parse lives only in the parser crate), a call or arithmetic Spark folds (`current_timestamp()`, `to_timestamp`, interval arithmetic, a scalar subquery; 16 statements), and a DATE or TIMESTAMP_NTZ literal under a region session time zone. A DATE or TIMESTAMP_NTZ past the 64-bit microsecond range falls back where Spark raises an arithmetic exception with no condition. Spark refuses `rand()` with `INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.NON_DETERMINISTIC`; the engine falls back. |
| TT1-C2 | for a connector | A table description that does not declare the time-travel capability gets Spark's `UNSUPPORTED_FEATURE.TIME_TRAVEL`, which reaches the user as an error and not as a fall-back. A connector for a format that can time-travel must declare it (connector contract rule 4). The corpus stand-in tables declare no capability, so 96 stand-in statements stop there in the corpus count; the kit's Iceberg tables declare it. |
| TT1-C3 | test gap | The test kit stands in for Spark's uncoded failures: an unknown version, a timestamp before the first snapshot, and an identifier that names a branch or tag together with a clause are `IllegalArgumentException` in Spark and `REPARK_TABLE_VERSION_NOT_FOUND` in the kit (stored as differences). The kit does not describe metadata tables, so `t.snapshots VERSION AS OF` binds in Spark and is not found here. Two stored cells carry no Spark-measured microseconds and are compared by snapshot only. |

## Ideas this follows

Spark's single-pass resolver; PostgreSQL's namespace flags; DuckDB's binder and its depth for correlated
columns; Trino's scope chain; Sail's resolver, which writes Spark's lookup order out in Rust (read as a
reference, not copied).
