# repark-bridge-datafusion: the temporary hand-over from our analyzer to DataFusion

**Beside the rings (support, temporary) of RePark's own engine.** Status: skeleton (engine unit F0). First
code: unit B1, after the probes of unit A0. The layout of record is
[docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their exit tests are in
[docs/engine/build-plan.md](../../docs/engine/build-plan.md).

This file is the crate's contract. Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads this file first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

## The one job

While RePark's own planner and executor do not exist, hand a bound logical plan to DataFusion so that it runs.
Every column reaches DataFusion named by its id, and one final step gives the result columns their names. That
is the whole point of stages S0 to S2: DataFusion can no longer capture a name, because it never sees one.

This crate is a migration aid. It is deleted when DataFusion is.

## What it owns

- **The translation** of a bound logical plan into a DataFusion plan, with id-named columns and the final
  rename.
- **The call path to today's functions,** by function id, until each function family has its own home.
- **The route table.** A tracked file that lists each statement kind as old, shadow or new, the constructs that
  still fall back, and the date by which each kind's old route is deleted.
- **The check on what DataFusion did.** After DataFusion plans, the schema it will return is compared with the
  bound plan's.

## What must always hold

1. **DataFusion is named here and nowhere else in the engine** (rule 6).
2. **Columns are ids on the way in.** The name a column carries into DataFusion is made from its id, in a form
   no user-written name can equal. Result names are applied once, at the end.
3. **DataFusion may not change the plan's meaning.** The bound plan is fully typed, so DataFusion's own
   analyzer and type coercion have nothing to do. If the schema DataFusion produces differs from the bound
   plan's in a type or in nullability, the bridge fails loudly. It does not adapt.
4. **A row change is handed over as a plan,** never as text that is parsed again.
5. **No semantics live here.** When an answer differs from Spark's, the fix is in the analyzer, in a rule table,
   or the statement falls back. The bridge is never patched to make an answer come out right.
6. **Fallback is decided before any write.** The route for a statement is chosen during analysis.
7. **The fallback list only shrinks.** The route table's list of constructs that fall back may not grow, and a
   statement kind moves from one route to another by one line (rule 10).
8. **A statement on the old route is untouched.** Shadow mode compares; it cannot change an answer.

## What it may depend on

In F0: `repark-plan-logical`, `repark-function-api`, `repark-connector-api`, `repark-types`, `repark-conf` and
`repark-error`. Its edges to DataFusion and to today's session crates are declared in unit B1, after the five
probes of unit A0 have said what the bridge can rely on, and they are the owner's to approve.

## What it must not contain

- `repark-plan-spec` (rule 1). The bridge receives bound plans only.
- Name resolution, type coercion, or a rewrite that gives a construct its meaning.
- Anything that should outlive DataFusion. If a piece is worth keeping, it belongs in another crate.

## Exit tests

- **A0** (scratch only, before this crate has code): five written answers of yes or no, each with its evidence.
  Do id-named columns pass through today's session unchanged? Does DataFusion's type coercion leave a fully
  typed plan alone? Can a bound `DELETE` or `UPDATE` be handed over as a plan? Can today's functions be called
  by id? Can temporary views and cached frames enter as relations? A "no" changes the design of B1 or B2 before
  either is built.
- **B1:** the whole facade suite passes with `SELECT` on the new route in a CI job of its own. The fallback
  list is written down. The cost on the workload replay is measured; a slowdown outside today's noise holds the
  switch.
- **B2 (merge class: owner):** 0 wrong cells on the 337-cell binding grid and on the two verifiers' 593 cells.
  No scoreboard cell moves off Spark.
- **B3:** the fragment tests of the facade suite on the new route.
- **X1 to X4 (merge class: owner):** one line each in the route table, with the old route's removal date set.
  For the row-change switches, the refusal rules of #1498 and the text rewrite behind the name-capture bug are
  deleted and the AWS acceptance runs pass on the new route.

**Stop rule:** a switch that gives one wrong row on a write goes back to the old route the same day, by its one
line, and the fix happens off the route.

## Ideas this follows

Sail runs this way permanently and most of its source files name DataFusion, which is the state this crate
exists to prevent. Flink's leak, a Calcite type inside its neutral tree, is the warning for invariant 1.
