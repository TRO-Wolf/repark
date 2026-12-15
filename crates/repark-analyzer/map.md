# repark-analyzer: the machinery that binds every name once

**Ring 3 (analysis) of RePark's own engine.** Status: binds relations, derived tables, sorts, set operations, aggregates, joins, `USING`, windows, subqueries with no outer reference, and a scalar, `EXISTS` or `IN` subquery in a `WHERE` or an ungrouped select list, which binds an outer reference one level out in its own `WHERE`, its own select list and inside its `FROM` (derived tables, set-operation sides, join conditions) (unit SUB1); generators in a plain select list, `LATERAL VIEW`, a `LATERAL` table function (unit LAT1), a `LATERAL` subquery over a set operation too, with outer references in its own `WHERE` and select list, an outer star and inside its `FROM` (derived tables and join conditions) (units LAT2 to LAT5) and table functions in `FROM`; row changes `DELETE`, `UPDATE` and `MERGE` (unit A6; `INSERT` is not yet); a subquery in a grouped query, in `HAVING` or in `GROUP BY`, and the other positions, are not bound yet; so are lateral column aliases, a generator in an aggregate query and the DataFrame Range generator (the A3 and A4 rows below).
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## Notes for the next unit

Not contract text. Unit A1, 2026-12-07: scopes and names over one relation. Spark's rows and the grid that
measured them are `repark-semantics-spark`'s ([its notes](../repark-semantics-spark/map.md)).

**Files.** Every file under `src/` has its row in [src/map.md](src/map.md). NS1 adds `src/nanos.rs` (the fence) and `tests/toy/nanos.rs`.

Tests: `tests/toy/` (a made-up dialect whose `ChangeRules` stores nothing, the pre-pass, the
fallback names, a statement at the parser's depth limit on a 2 MiB thread), `tests/toy/relations.rs` (the made-up dialect's relation rules and their tests).
`tests/toy/deep.rs` also pins the depth `analyze_reached` hands `with_depth` (inline at 64 or less, a hop past it), seen through the thread the relation lookup runs on; its 1,000-deep statement hops and binds, and a set-operation chain at the parser depth limit binds from a 2 MiB thread. `tests/toy/nanos.rs` pins `over_nanos` in subqueries; the toy dialect now names `in`.

**The scope.** `ScopeStack` of `Scope`s, innermost last; a `Scope` is the `Entry`s one clause sees, in `FROM`
order; an `Entry` holds every qualifier the relation answers to (the dialect's `qualifiers`), its columns
(name, id, type, nullability, `Access`) and `Sees { qualified, unqualified }` (PostgreSQL's `p_rel_visible`,
`p_cols_visible`). `Visible` columns are reached by name and by a star; `Hidden` (Iceberg's metadata columns,
ids minted right after the schema's) only by the order's `Hidden*` steps and never by a star; `Qualified` (a USING join's hidden key) by a qualified name only, never by a bare star; `Unreachable`
(A6's row identifier) by nothing. How each later unit extends it, with no rewrite:

| Unit | Adds |
|---|---|
| A2 | Done: `Dialect::coercion` and `Dialect::types` in place of the probe; casts, `CASE`, `LIKE`, `BETWEEN`, `COLLATE`, element keys, the literal functions, float and timestamp literal names. Done (unit LAM1): a lambda's scope (`lambda.rs`) |
| A3 | Done (unit A3a): CTEs and derived tables as entries named by their alias. Done (unit A3c): GROUP BY, aggregate calls, HAVING and ORDER BY over an aggregate (`group.rs`). Done (unit A3d): joins and `USING` (`join.rs`). Done (unit A3e): windows (`window.rs`). Done (unit A3f): generators in a plain select list, `LATERAL VIEW` and table functions in `FROM` (`generate.rs`). Left: lateral column aliases, a generator in an aggregate query, the DataFrame Range generator |
| A4 | Done (unit A4a): a subquery with no outer reference binds (`subquery.rs`); a scalar, `EXISTS` or `IN` subquery binds an outer reference one level out in its own `WHERE` (card A4a-C1); other outer references are refused by name. Not yet: an outer reference in any other position |
| A5 | `Dialect::precedence` and the suggestion list (today the scope's columns in order) |
| A6 | Done (unit A6): row changes `DELETE`, `UPDATE` and `MERGE` (`change.rs`, `change/align.rs`), with the target entry's `Unreachable` row identifier and per-clause `sees` for `MERGE`. Not yet: `INSERT`; a metadata column in a row change's condition (card A6-C4). Metadata columns read when named: unit MC1 (`_row_id`, `_last_updated_sequence_number`, `_file`, `_pos`, `_spec_id`) |
| LAT1 | Done (unit LAT1): a `LATERAL` table function (`lateral.rs`). |
| LAT2 | Done (unit LAT2): a `LATERAL` subquery as the dependent join, with outer references in its own `WHERE` (`lateral.rs`, `subquery.rs`). |
| LAT3 | Done (unit LAT3): an outer reference in a `LATERAL` subquery's own select list (`subquery.rs` `own_items`, `expr.rs`, `lateral.rs`). Not yet: an outer reference in an aggregate query, a window, a `GROUP BY`, `HAVING`, `ORDER BY` or `FROM`; a generator over an outer reference under a left join; a lateral column alias; an outer map, variant or calendar interval outside the one-row form, unless `m[key]` or in a `WHERE` Spark pulls up. |
| LAT4 | Done (unit LAT4): a `LATERAL` subquery over a set operation, and an outer star in its select list (`lateral.rs`, `subquery.rs`, `star.rs`, `relation.rs`, `analyze.rs`). Not yet: an outer reference in an aggregate query, a window, a `GROUP BY`, `HAVING`, `ORDER BY` or `FROM`; an outer star in an expression, with `EXCEPT` or `REPLACE`, under a column list, or a struct star (`x.st.*`) |

**Rule interfaces.** `Dialect` (13 methods: `names`, `identifiers`, `output`, `operators`, `relations`, `sorts`, `aggregates`, `joins`, `windows`, `subqueries`, `generators`, `changes`, and `rules`,
which reads the settings snapshot once per statement and gives the `Mode`, the `Coercion` and the
`TypeRules` for it, or the `Unsupported::Setting` a value it does not model is refused with); `NameRules` (8:
`order`, `qualifier_match`, `qualifiers`, `on_failure`, `step`, `star`, `literal_functions`,
`lateral_aliases`); `Identifiers` (1: `same`); `OutputNames` (3: `name`, and `sql`, the text an error
quotes, and `spoken`); `Operators` (7: `unary`, `binary`, `in_list`, `like`, `between`, `replaced`, a call the dialect
types as another expression, and `case_nullable`); `TypeRules` (15: `written`, `cast`, `case`, `element`,
`may_be_null`, `chained`, `spelled`, `fails`, `collate`, `collated`, `inline_column`, `set_column`, `set_output`,
`set_merged`, `set_resolved(operation, types)`: whether the sides already fit, by the dialect's per-operator match (Spark: `UNION` by position, ignoring names and nullability; `INTERSECT`/`EXCEPT` by name)); `RelationRules` (9: `order`, `renamed`, `inline_name`, `inline_arity`,
`inline_value`, `evaluated_late`, `limit`, `limit_and_offset`, `set_arity`); `SortRules` (9: `sources`, `on_failure`, `ascending`, `nulls_first`, `ordinal`, `out_of_range`, `all`, `orderable`, `distinct`); `AggregateRules` (11: `sources`, `aliases`, `ordinal`, `out_of_range`, `all`, `missing`, `misplaced` (`(place, &Offending)`), `groupable`, `having`, `spelled`, `canonical` (the dialect's `Canonical` table, `Canonical::LITERAL` by default); `JoinRules` (8: `not_boolean`, `not_deterministic`, `using_missing`, `using_key`, `merge`, `natural`, `natural_kinds`, `qualified_star_hidden`; `JoinSide`, `UsingKey` and `CommonNames` are its types); `WindowRules` (9: `default_frame`, `fixed`, `takes_order`, `padded`, `refuse`, `range_cast`, `range_pair`, `accepts`, `name`); `ChangeRules` (2: `store`, `refuse`; `ChangeRefusal` and `AssignmentFault` are its types); `SortSource` (`Output`, `Input`); `RelationKind` gains `Derived`,
`CommonTable` and `Inline`; new types `RelationSource`, `LimitClause`, `LimitValue`, `SetOperator`, `SetOperation`, `Canonical` and `Domain`; the coercion is function-api's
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