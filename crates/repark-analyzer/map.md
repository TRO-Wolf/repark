# repark-analyzer: the machinery that binds every name once

**Ring 3 (analysis) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit A1.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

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

## Ideas this follows

Spark's single-pass resolver; PostgreSQL's namespace flags; DuckDB's binder and its depth for correlated
columns; Trino's scope chain; Sail's resolver, which writes Spark's lookup order out in Rust (read as a
reference, not copied).

## Notes for the next unit

Not contract text. Unit A1, 2026-12-07: scopes and names over one relation. Spark's rows and the grid that
measured them are `repark-semantics-spark`'s ([its notes](../repark-semantics-spark/map.md)).

**Files.** `analyze.rs` (`Inputs`, `ViewBodies`, `analyze`, the binder's state), `reach.rs` (the structural
check), `relation.rs` (the query, `FROM`, tables, views, alias lists), `expr.rs` (columns, paths, element
access), `call.rs` (calls through the function lookup), `star.rs` (items and stars), `lookup.rs` (the walk of
the order over the scope stack), `scope.rs`, `rules.rs` (the rule interfaces), `output.rs` (`Shape`),
`prepass.rs`, `unsupported.rs` (the one fallback). Tests: `tests/toy/` (a made-up dialect, the pre-pass, the
fallback names, a statement at the parser's depth limit on a 2 MiB thread).

**The scope.** `ScopeStack` of `Scope`s, innermost last; a `Scope` is the `Entry`s one clause sees, in `FROM`
order; an `Entry` holds every qualifier the relation answers to (the dialect's `qualifiers`), its columns
(name, id, type, nullability, `Access`) and `Sees { qualified, unqualified }` (PostgreSQL's `p_rel_visible`,
`p_cols_visible`). `Visible` columns are reached by name and by a star; `Hidden` (Iceberg's metadata columns,
ids minted right after the schema's) only by the order's `Hidden*` steps and never by a star; `Unreachable`
(A6's row identifier) by nothing. How each later unit extends it, with no rewrite:

| Unit | Adds |
|---|---|
| A2 | Done: `Dialect::coercion` and `Dialect::types` in place of the probe; casts, `CASE`, `LIKE`, `BETWEEN`, `COLLATE`, element keys, the literal functions, float and timestamp literal names. Left: a lambda's scope |
| A3 | joins as two entries in one scope; `USING` as a merged entry and `sees` flags on the sides; CTEs and derived tables as entries named by their alias; `ORDER BY`, `LIMIT`, aggregates, windows, generators, lateral column aliases |
| A4 | a subquery pushes a scope; a column found at depth d is an outer reference of depth d (`lookup.rs` already walks every scope and reports the depth) |
| A5 | `Dialect::precedence` and the suggestion list (today the scope's columns in order) |
| A6 | row changes: the target entry with its `Unreachable` row identifier, per-clause `sees` for `MERGE`, metadata columns read when named |

**Rule interfaces.** `Dialect` (5 methods: `names`, `identifiers`, `output`, `operators`, and `rules`,
which reads the settings snapshot once per statement and gives the `Mode`, the `Coercion` and the
`TypeRules` for it, or the `Unsupported::Setting` a value it does not model is refused with); `NameRules` (8:
`order`, `qualifier_match`, `qualifiers`, `on_failure`, `step`, `star`, `literal_functions`,
`lateral_aliases`); `Identifiers` (1: `same`); `OutputNames` (2: `name`, and `sql`, the text an error
quotes); `Operators` (7: `unary`, `binary`, `in_list`, `like`, `between`, `replaced`, a call the dialect
types as another expression, and `case_nullable`); `TypeRules` (10: `written`, `cast`, `case`, `element`,
`may_be_null`, `chained`, `spelled`, `fails`, `collate`, `collated`); the coercion is function-api's
`Coercion` (3). The analyzer holds no Spark constant; a test runs it under a dialect that tries a field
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
(shape `Collate`). Before a call's rule and before `CASE`'s common type, `TypeRules::collated` may cast
arguments to one collation, given each argument's `Strength`, SQL's collation derivation over the written shape
(`Shape::strength`: `COLLATE` explicit; a column, field or alias implicit; a literal or a cast default; a call
or `CASE` its strongest argument, a call with none default).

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
