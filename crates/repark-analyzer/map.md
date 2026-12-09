# repark-analyzer: the machinery that binds every name once

**Ring 3 (analysis) of RePark's own engine.** Status: binds relations, derived tables, sorts, set operations, aggregates, joins, `USING` and windows; generators and lateral column aliases are next (the A3 row below).
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Notes for the next unit

Not contract text. Unit A1, 2026-12-07: scopes and names over one relation. Spark's rows and the grid that
measured them are `repark-semantics-spark`'s ([its notes](../repark-semantics-spark/map.md)).

**Files.** `lib.rs` (the modules and the public names), `analyze.rs` (`Inputs`, `ViewBodies`, `analyze`, the binder's state with `windows`, `window_place` and `named_windows`), `reach.rs` (the structural
check: GROUP BY and HAVING are in reach; a join is in reach unless `LATERAL` (`LateralJoin`, unit A4); GROUPING SETS, ROLLUP and CUBE are refused as `GroupingSets`; PIVOT and UNPIVOT by relation tag; `OVER` and `WINDOW` are in reach (A3e); `QUALIFY` stays refused, Spark 4.1.2 has none), `relation.rs` (the query, `FROM`, tables, views, alias lists; returns a `Selected` (the plan under the projection, the FROM entries (one per relation read, in order), items, columns and which items were renamed) that `sort.rs` reuses), `derived.rs` (derived tables, common table expressions, column alias lists), `inline.rs` (inline tables, `LIMIT` and `OFFSET`, `foldable` and `constant`), `setop.rs` (set operations: `TypeRules::set_output` takes the first side's column names beside the types; with no widening each column takes `set_merged` as is; the later side of `INTERSECT` and `EXCEPT` is kept as is when it equals that type with nullability ignored; a later side cast only because its struct field names differ in case takes the union-merged type (the first side's names, nullability widened), so that cast never narrows nested nullability; the dialect raises a map or variant set refusal with Spark's `colName`, the first side's column name in backticks, and `dataType`, the column's type quoted), `sort.rs` (binds `ORDER BY` and `SELECT DISTINCT`. A sort key is looked up in the sources the dialect lists, in order (Spark: the select list's output, then the input of the projection); a key found in the input is carried below the projection and a projection above the sort drops it. Ordinals, `ORDER BY ALL` and the null order are dialect rules. `SELECT DISTINCT` is an `Aggregate` with every output column as a key and no aggregate; a key outside its select list is not found.), `group.rs` (the grouped binder: GROUP BY, aggregate calls, HAVING and ORDER BY over an aggregate. Keys are looked up in the sources the dialect lists, in `GroupSource` order; select items are rewritten over the keys; HAVING is looked up in `HavingSource` order; aggregate arguments above the aggregate read the input. An aggregate over an argument holding a `PerRow` function is refused as `Misplaced::Nondeterministic` after its shape is built, so that Spark's `sqlExpr` prints `DISTINCT`, and such a key matches no select or HAVING subtree. `offending` binds a misplaced aggregate once more only to print it (a failure gives an empty `Offending`, so the refusal and its precedence do not change); `ordinal_offending` binds the written select item that an ordinal names; `qualified` and `qualifier_of` rewrite a shape's columns as paths), `join.rs` (joins `INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `LEFT SEMI`, `LEFT ANTI` and the comma form: the ON condition must be boolean (`not_boolean`) and hold no per-row call (`not_deterministic`, through `group.rs`'s `Binder::per_row`; WHERE, USING and NATURAL are not checked); an outer join's unmatched side is nullable, nested fields keep theirs; a semi or anti join keeps its left entries; USING and NATURAL: keys found among the visible columns by the case rule, condition `l = r AND ...` through the dialect's comparison, the key kept per `using_key` (left, right, or `merge`, a call such as `coalesce` in a projection over the join), the other copy `Access::Qualified`, every visible copy of a key leaves the star by column id), `window.rs` (a call with `OVER`, in steps: `window_called`, `window_ordered` (a `takes_order` function's written arguments are bound for their errors, then give way to the sort keys), `window_fixed`, `window_function`, the keys, then the frame (`fixed_frame`, `written_frame`, else the dialect's default); the FROM scope is seen, select aliases are not; a named window is found by exact name; `Window` sits above `Aggregate`; a frame bound that is no literal is not yet supported), `expr.rs` (columns, paths, element
access), `between.rs` (`BETWEEN`, bound as `lower(v, a) AND upper(v, b)`), `call.rs` (calls through the function lookup), `star.rs` (items and stars; a qualified star lists its entries' qualified-only columns first when the dialect's `qualified_star_hidden` says so; a struct star whose base is ambiguous is refused as ambiguous), `lookup.rs` (the walk of
the order over the scope stack; a soft lookup (sort keys under a dialect whose sort rule falls through) turns an ambiguous match or a failed field step into not found; a `Qualified` column answers only the qualified interpretations), `scope.rs`, `rules.rs` (the rule interfaces; `AggregateRules`, `GroupSource`, `HavingSource` and `Misplaced` for aggregates; `JoinRules` for joins; `WindowRules` for windows), `output.rs` (`Shape`),
`prepass.rs`, `unsupported.rs` (the one fallback; `PartitionOrder`: "SORT BY, DISTRIBUTE BY or CLUSTER BY"; `GroupingSets`: "GROUPING SETS, ROLLUP or CUBE"). Tests: `tests/toy/` (a made-up dialect, the pre-pass, the
fallback names, a statement at the parser's depth limit on a 2 MiB thread), `tests/toy/relations.rs` (the made-up dialect's relation rules and their tests).

**The scope.** `ScopeStack` of `Scope`s, innermost last; a `Scope` is the `Entry`s one clause sees, in `FROM`
order; an `Entry` holds every qualifier the relation answers to (the dialect's `qualifiers`), its columns
(name, id, type, nullability, `Access`) and `Sees { qualified, unqualified }` (PostgreSQL's `p_rel_visible`,
`p_cols_visible`). `Visible` columns are reached by name and by a star; `Hidden` (Iceberg's metadata columns,
ids minted right after the schema's) only by the order's `Hidden*` steps and never by a star; `Qualified` (a USING join's hidden key) by a qualified name only, never by a bare star; `Unreachable`
(A6's row identifier) by nothing. How each later unit extends it, with no rewrite:

| Unit | Adds |
|---|---|
| A2 | Done: `Dialect::coercion` and `Dialect::types` in place of the probe; casts, `CASE`, `LIKE`, `BETWEEN`, `COLLATE`, element keys, the literal functions, float and timestamp literal names. Left: a lambda's scope |
| A3 | Done (unit A3a): CTEs and derived tables as entries named by their alias. Done (unit A3c): GROUP BY, aggregate calls, HAVING and ORDER BY over an aggregate (`group.rs`). Done (unit A3d): joins and `USING` (`join.rs`). Done (unit A3e): windows (`window.rs`). Left: generators and lateral column aliases |
| A4 | a subquery pushes a scope; a column found at depth d is an outer reference of depth d (`lookup.rs` already walks every scope and reports the depth) |
| A5 | `Dialect::precedence` and the suggestion list (today the scope's columns in order) |
| A6 | row changes: the target entry with its `Unreachable` row identifier, per-clause `sees` for `MERGE`, metadata columns read when named |

**Rule interfaces.** `Dialect` (10 methods: `names`, `identifiers`, `output`, `operators`, `relations`, `sorts`, `aggregates`, `joins`, `windows`, and `rules`,
which reads the settings snapshot once per statement and gives the `Mode`, the `Coercion` and the
`TypeRules` for it, or the `Unsupported::Setting` a value it does not model is refused with); `NameRules` (8:
`order`, `qualifier_match`, `qualifiers`, `on_failure`, `step`, `star`, `literal_functions`,
`lateral_aliases`); `Identifiers` (1: `same`); `OutputNames` (2: `name`, and `sql`, the text an error
quotes); `Operators` (7: `unary`, `binary`, `in_list`, `like`, `between`, `replaced`, a call the dialect
types as another expression, and `case_nullable`); `TypeRules` (15: `written`, `cast`, `case`, `element`,
`may_be_null`, `chained`, `spelled`, `fails`, `collate`, `collated`, `inline_column`, `set_column`, `set_output`,
`set_merged`, `set_resolved`); `RelationRules` (9: `order`, `renamed`, `inline_name`, `inline_arity`,
`inline_value`, `evaluated_late`, `limit`, `limit_and_offset`, `set_arity`); `SortRules` (9: `sources`, `on_failure`, `ascending`, `nulls_first`, `ordinal`, `out_of_range`, `all`, `orderable`, `distinct`); `AggregateRules` (10: `sources`, `aliases`, `ordinal`, `out_of_range`, `all`, `missing`, `misplaced` (`(place, &Offending)`), `groupable`, `having`, `spelled`); `JoinRules` (8: `not_boolean`, `not_deterministic`, `using_missing`, `using_key`, `merge`, `natural`, `natural_kinds`, `qualified_star_hidden`; `JoinSide`, `UsingKey` and `CommonNames` are its types); `WindowRules` (9: `default_frame`, `fixed`, `takes_order`, `padded`, `refuse`, `range_cast`, `range_pair`, `accepts`, `name`); `SortSource` (`Output`, `Input`); `RelationKind` gains `Derived`,
`CommonTable` and `Inline`; new types `RelationSource`, `LimitClause`, `LimitValue`, `SetOperator` and
`SetOperation`; the coercion is function-api's
`Coercion` (3). The new public type `Offending` (`sql`: the aggregate as Spark names it; `qualified`: the aggregate in Spark's SQL form, each column with its relation's longest qualifier and its written name; `position`: an ordinal and the select item's name) is what `misplaced` takes: five of the eleven grouping conditions print the offending expression (`aggExpr`, `sqlExpr`, `invalidExprSqls`), and `misplaced(place)` gave the dialect no expression. The analyzer holds no Spark constant; a test runs it under a dialect that tries a field
path before a qualifier and lets an alias keep the table's name.

**Fix round of A2 (2026-12-08).** A call's arguments reach `replaced` and `chained` as function-api
`Argument`s, a literal with its value: the dialect may replace an argument by a literal, the call by a
literal, or the call by other calls over its arguments (`Rewrite`), each bound through the lookup. `CASE`
gives the dialect each condition's type and text (`Branches::condition_sql`); its nullability is
`Operators::case_nullable` over each condition's literal value, and where that differs from the rule the
logical plan's validator computes (every value), the statement is not yet supported, never a plan the
validator refuses; a value is cast to the `CASE`'s type unless the validator's equality already holds
(field names with case, which Spark ignores: a shape difference the grid counts). A string literal put on a
collation is retyped in place, as Spark's `Literal.copy`. A refusal whose text the dialect cannot print is
not yet supported (`OutputName`), never an empty parameter. A table with a `CHAR` or `VARCHAR` column is
not yet supported (`CharColumn`): Spark reads such a column as `STRING` with padding, which needs the
connector to describe it so. A call with more arguments than function-api's `MAX_ARGUMENTS` is not yet
supported by name. `plain` (field metadata off a result type) goes through `stack::descend`;
`Shape::strength` is a loop.

**Ids.** One `Ids` from 1: relations in `FROM` order, depth first (a view's body before the view); a table's
schema columns in order, then its metadata columns; then each item that defines a column, left to right (a
star over a struct defines one per field; a column reference and a plain star keep ids). Nothing iterates a map.
A scan reads every schema column, as Spark's analyzed plan does; pruning is the optimizer's (invariant 9), so
F4's hand-pruned golden plans (`24-between`) differ from ours only in the scan's columns and the ids after them.

**The pre-pass and loading.** `refers(statement)` lists relation names and function names in the order
written, each with its origin. The caller makes `connector_api::Reference`s, runs `Descriptions::requests`,
loads, adds; for each view found it parses the view's text into `ViewBodies` and repeats under
`Context::inside(view)` until nothing is new (the Spark dialect's grid test does exactly this).

**Inputs.** The relation lookup, its `Context`, the parsed `ViewBodies`, the function lookup, the dialect, the
settings snapshot, the session's variable names and the statement text (for positions); all borrowed, all data.

**Types (unit A2).** A call's arguments are bound, the dialect may name a first cast for each (`chained`, a
value Spark casts twice), the declaration's rule resolves with the dialect's `Coercion`, and every
`Conversion::Cast` becomes a `Cast` node (`CastKind::Implicit`, the session's ANSI facet as its mode,
nullable when its input is or the dialect says the conversion may give null); a NULL a rule replaces becomes
a typed NULL literal. A refusal's `Fill::Call` is the call's text as the dialect prints it, a replaced NULL
as `NULL`; a `\u{1}N\u{1}` in a refusal's text is argument N's text. `CAST`/`::` is `Explicit`, `TRY_CAST`
`Try`, the type as the dialect writes it (`CHAR(n)` is `STRING`), nullability from `TypeRules::cast`.
`CASE` asks `TypeRules::case` for the common type and casts each value that is not the same type ignoring
case and nullability. `LIKE`, `ILIKE`, `RLIKE` and `IN` are calls through the lookup; an element key is cast
when `TypeRules::element` names a type. A call's shape carries the dialect's spelling when Spark names it by
another expression (`date_add(c20, c2)` for `c20 + c2`) and a replaced NULL as `NULL`. `BETWEEN` (a call the
dialect names in `Operators::between`) binds as `lower(v, a) AND upper(v, b)`, `v` bound twice and cast for
each comparison on its own; a value with a per-row function in it is not yet (`between.rs`); the shared value
is named as the dialect says in errors (a call with no arguments). A literal function written as a bare name
is a call with no arguments. `x COLLATE c` is an `Explicit` cast to the type `TypeRules::collate` names
(shape `Collate`; the shape keeps the collation name as written, `collate(c1, utf8_lcase)`, the type carries the canonical one). Before a call's rule and before `CASE`'s common type, `TypeRules::collated` may cast
arguments to one collation, given each argument's `Strength`, SQL's collation derivation over the written shape
(`Shape::strength`: `COLLATE` explicit; a literal or a cast default; a call
or `CASE` its strongest argument, a call with none default; a column, field, element, outer reference or variable is implicit only when its type holds a string; a reference of any other type, and a cast of one to a string (explicit or implicit), is default. `Shape::strength` reads the bound argument for that (`references_text`, a loop)).

**Errors.** The vocabulary is `repark-error`'s (Spark's condition names); A5 moves the choice per failure and
each parameter's text behind `Dialect::precedence`. Unresolved: `UNRESOLVED_COLUMN.WITH_SUGGESTION` (or `WITHOUT` when the scope is empty); two
candidates in one step: `AMBIGUOUS_REFERENCE`; a field step: `FIELD_NOT_FOUND` or
`INVALID_EXTRACT_BASE_FIELD_TYPE`; a star: `CANNOT_RESOLVE_STAR_EXPAND` or `_LEGACY_ERROR_TEMP_1050`. Each
carries the reference's position when the caller passes the text.

**Fallback.** `unsupported.rs`: `REPARK_NOT_SUPPORTED_YET` with the construct and the unit that removes it.
`reach.rs` reports the first construct in walk order before any name is bound; the binder reports what only
binding can see (a call the lookup does not hold or that needs a conversion, an output name that needs a
printing rule, a metadata column, a lateral alias, a session variable, a view whose
columns need a cast, a qualifier longer than the order's longest qualifier step). A
later unit deletes a variant and the compiler lists every place that named it.
