# repark-analyzer `src/`: the file that holds each part of the binder

Up: [../map.md](../map.md).

| File | Holds |
|---|---|
| `lib.rs` | the modules and the public names |
| `analyze.rs` | `Inputs`, `ViewBodies`, `analyze`, the binder's state with `windows`, `window_place` and `named_windows` |
| `reach.rs` | the structural check: GROUP BY and HAVING are in reach; a join is in reach unless `LATERAL` (`LateralJoin`, unit A4); GROUPING SETS, ROLLUP and CUBE are refused as `GroupingSets`; PIVOT and UNPIVOT by relation tag; `OVER` and `WINDOW` are in reach (A3e); `QUALIFY` stays refused, Spark 4.1.2 has none |
| `relation.rs` | the query, `FROM`, tables, views, alias lists; returns a `Selected` (the plan under the projection, the FROM entries (one per relation read, in order), items, columns and which items were renamed) that `sort.rs` reuses |
| `derived.rs` | derived tables, common table expressions, column alias lists |
| `inline.rs` | inline tables, `LIMIT` and `OFFSET`, `foldable` and `constant`; an inline value is Spark's `CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE` only when it certainly varies: it reads a column, an outer name, a variable or a subquery, or calls a function declared per row. A call whose foldability is not declared (and is not evaluated late) is refused by name as not supported yet, so the statement falls back; no list of foldable functions is kept |
| `setop.rs` | set operations: `TypeRules::set_output` takes the first side's column names beside the types; with no widening each column takes `set_merged` as is; the later side of `INTERSECT` and `EXCEPT` is kept as is when it equals that type with nullability ignored; a later side cast only because its struct field names differ in case takes the union-merged type (the first side's names, nullability widened), so that cast never narrows nested nullability; the dialect raises a map or variant set refusal with Spark's `colName`, the first side's column name in backticks, and `dataType`, the column's type quoted |
| `sort.rs` | binds `ORDER BY` and `SELECT DISTINCT`. A sort key is looked up in the sources the dialect lists, in order (Spark: the select list's output, then the input of the projection); a key found in the input is carried below the projection and a projection above the sort drops it. Ordinals, `ORDER BY ALL` and the null order are dialect rules. `SELECT DISTINCT` is an `Aggregate` with every output column as a key and no aggregate; a key outside its select list is not found. |
| `group.rs` | the grouped binder: GROUP BY, aggregate calls, HAVING and ORDER BY over an aggregate. Keys are looked up in the sources the dialect lists, in `GroupSource` order; select items are rewritten over the keys; HAVING is looked up in `HavingSource` order; aggregate arguments above the aggregate read the input. An aggregate over an argument holding a `PerRow` function is refused as `Misplaced::Nondeterministic` after its shape is built, so that Spark's `sqlExpr` prints `DISTINCT`, and such a key matches no select or HAVING subtree. `offending` binds a misplaced aggregate once more only to print it (a failure gives an empty `Offending`, so the refusal and its precedence do not change); `ordinal_offending` binds the written select item that an ordinal names; `qualified` and `qualifier_of` rewrite a shape's columns as paths |
| `join.rs` | joins `INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `LEFT SEMI`, `LEFT ANTI` and the comma form: the ON condition must be boolean (`not_boolean`) and hold no per-row call (`not_deterministic`, through `group.rs`'s `Binder::per_row`; WHERE, USING and NATURAL are not checked); an outer join's unmatched side is nullable, nested fields keep theirs; a semi or anti join keeps its left entries; USING and NATURAL: keys found among the visible columns by the case rule, condition `l = r AND ...` through the dialect's comparison, the key kept per `using_key` (left, right, or `merge`, a call such as `coalesce` in a projection over the join), the other copy `Access::Qualified`, every visible copy of a key leaves the star by column id |
| `window.rs` | a call with `OVER`, in steps: `window_called`, `window_ordered` (a `takes_order` function's written arguments are bound for their errors, then give way to the sort keys), `window_fixed`, `window_function`, the keys, then the frame (`fixed_frame`, `written_frame`, else the dialect's default); the FROM scope is seen, select aliases are not; a named window is found by exact name; `Window` sits above `Aggregate`; a frame bound that is no literal is not yet supported |
| `subquery.rs` | binds scalar, `IN` and `EXISTS` subqueries that read nothing from the statement around them. The inner query binds with new ids and sees only its own `FROM` and the common table expressions visible where it stands (the binder mirrors that list in `visible`). The enclosing clause's state (aggregates, windows, aliases, sort fallbacks) is set aside while it binds. A name the inner query does not hold, that an enclosing scope (`outer`) holds, is refused by name as an outer reference and never bound. `IN` leaves every pair as it stands when each value and its column have the same structure, nullability set aside (Spark's `InSubquery` is then resolved and `InConversion` does not run). Else it converts each pair by the dialect's `IN` list rule, and casts a side only where its type is not the common type, as Spark does; the inner side's casts stand in a projection over the inner plan. A pair Spark leaves alone that the plan validator's invariant 3 refuses (a value that may be null against a column that may not, or names that differ in case) takes the conversion path. An IN pair whose sides still differ in field names after the IN list rule (Spark leaves such structs alone; the plan validator refuses them) is refused by name as a type conversion, never left to the validator. A name a HAVING subquery does not hold that is a select alias of the enclosing statement is refused by name as an outer reference (Spark resolves it against the aggregate output) |
| `expr.rs` | columns, paths, element access |
| `between.rs` | `BETWEEN`, bound as `lower(v, a) AND upper(v, b)` |
| `call.rs` | calls through the function lookup |
| `star.rs` | items and stars; a qualified star lists its entries' qualified-only columns first when the dialect's `qualified_star_hidden` says so; a struct star whose base is ambiguous is refused as ambiguous |
| `lookup.rs` | the walk of the order over the scope stack; a soft lookup (sort keys under a dialect whose sort rule falls through) turns an ambiguous match or a failed field step into not found; a `Qualified` column answers only the qualified interpretations |
| `scope.rs` | the scope stack; see the crate map's scope paragraph |
| `rules.rs` | the rule interfaces; `AggregateRules`, `GroupSource`, `HavingSource` and `Misplaced` for aggregates; `JoinRules` for joins; `WindowRules` for windows; `SubqueryRules` (where a subquery may stand, and its refusals) |
| `output.rs` | `Shape` |
| `prepass.rs` | the pre-pass; see below |
| `unsupported.rs` | the one fallback; `PartitionOrder`: "SORT BY, DISTRIBUTE BY or CLUSTER BY"; `GroupingSets`: "GROUPING SETS, ROLLUP or CUBE"; `InlineCall` (unit A2) |

**The pre-pass and loading.** `refers(statement)` lists relation names and function names in the order
written, each with its origin. The caller makes `connector_api::Reference`s, runs `Descriptions::requests`,
loads, adds; for each view found it parses the view's text into `ViewBodies` and repeats under
`Context::inside(view)` until nothing is new (the Spark dialect's grid test does exactly this).

**Inputs.** The relation lookup, its `Context`, the parsed `ViewBodies`, the function lookup, the dialect, the
settings snapshot, the session's variable names and the statement text (for positions); all borrowed, all data.

**Fallback.** `unsupported.rs`: `REPARK_NOT_SUPPORTED_YET` with the construct and the unit that removes it.
`reach.rs` reports the first construct in walk order before any name is bound; the binder reports what only
binding can see (a call the lookup does not hold or that needs a conversion, an output name that needs a
printing rule, a metadata column, a lateral alias, a session variable, a view whose
columns need a cast, a qualifier longer than the order's longest qualifier step). A
later unit deletes a variant and the compiler lists every place that named it.

