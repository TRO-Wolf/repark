# repark-plan-logical: the bound plan, where a column is an id

**Ring 1 (contracts) of RePark's own engine.** Status: skeleton (engine unit F0). First code: unit F4.
The layout of record is [docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their
exit tests are in [docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

The plan after analysis. Every column is an id the analyzer minted, every expression has its type and
nullability written on it, every function and table is resolved. No stage after this one can look a name up,
because this crate has no type that could hold one for lookup. That is what ends the name-capture family of bugs
measured on 2026-12-06.

## What it owns

- **The column id** and the column: an id, a type, nullability, and a label used only for display.
- **Operators.** Scan of a resolved table; projection; filter; join with its kind and which side it can null;
  aggregation; window; sort; limit; set operations; values; generators; the dependent join, which carries a
  correlated subquery with its outer references; the row-change operators for `DELETE`, `UPDATE` and `MERGE`;
  insertion; and the output operator, the one place where result columns get their names.
- **Expressions.** A reference to a column id; an outer reference with the depth of the scope it reaches; a
  literal; a call of a resolved function with its mode; a cast with its kind; `CASE`; a lambda; aggregate and
  window calls; subquery references. Each stores its type and nullability.
- **The table reference.** Which catalog and which table, the schema with field ids, and the version the
  description was read at. Data, not a live object.
- **The validator,** the `EXPLAIN` printer, and the serialized form with its reader.

## What must always hold

The validator checks each of these, and each has a test in which a broken plan is rejected.

1. **No name can be looked up.** A column is referred to by id only. A label exists for `EXPLAIN` and for the
   output operator; no function in this crate finds a column by label.
2. **One producer per id.** Every column id is produced by exactly one operator. Every reference is to a column
   its operator can see: one of its inputs' outputs, or an outer column with the right depth.
3. **Types are written and agree.** Every expression carries its type and nullability. The arguments of a call
   have exactly the types its resolved signature takes: every conversion is an explicit cast in the plan, and
   nothing is left for a later stage to coerce.
4. **Correlation is explicit.** An outer reference states its depth. A dependent join states which columns of
   its outer side its inner side uses.
5. **A row change is bound.** A row-change operator holds its target's table reference, the hidden row
   identifier as a column no user name can reach, and its conditions and assignments as expressions over column
   ids, with source and target columns already told apart.
6. **Functions by id, tables by reference** (rule 8). The plan serializes and loads back equal.
7. **The plan is closed.** Its enums are not `non_exhaustive`, and no code matches them with a catch-all arm
   (rule 9).
8. **Output names live in one place.** The output operator maps ids to the names Spark would give the result.
   Changing a name there changes no reference anywhere.
9. **It holds no behaviour** (rule 4): types, the validator, printers and readers only. No rewrite lives here.
10. **Depth is bounded once, for every stage.** A bound plan nests at most as deep as the engine's plan nesting
    limit (`repark-error`), the same limit the plan spec has. The validator checks it. Up to the limit a plan is
    built, validated, printed, serialized, read back, compared, cloned and dropped from a thread with an ordinary
    2 MiB stack, through the helper of `repark-error` where a frame is large.

## What it may depend on

`repark-function-api` (a declared same-ring edge: a call holds a function id and its resolved signature),
`repark-types` and `repark-error`. No outside crate today; the serialized form is this crate's own text format
with its own reader.

## What it must not contain

- `repark-plan-spec`. The bound plan does not know the unresolved one exists (rule 1).
- Any rule about which plan is better, any rewrite, any physical choice.
- A node kept only so a later stage can resolve something. If the analyzer cannot resolve it, it is an error.

## Exit tests

- **F4:** one test per invariant above in which a broken plan is rejected, with the invariant named in the
  failure. Serialization round trip over plans that cover every operator and expression kind. `EXPLAIN` is the
  same on every run.

## Ideas this follows

Spark's expression ids; DuckDB's table and column indexes; Trino's typed plan of sixteen node kinds; PostgreSQL,
which records which joins can null a column and how many levels up an outer reference reaches.
