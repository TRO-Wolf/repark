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
