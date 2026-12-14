# Contract: repark-bridge-datafusion

The navigation map of this crate is [map.md](map.md).

## The one job

While RePark's own planner and executor do not exist, hand a bound logical plan to DataFusion so that it runs.
Every column reaches DataFusion named by its id, and one final step gives the result columns their names. That
is the whole point of stages S0 to S2: DataFusion can no longer capture a name, because it never sees one.

This crate is a migration aid. It is deleted when DataFusion is.

## What it owns

- **The translation** of a bound logical plan into a DataFusion plan, with id-named columns and the final
  rename. A projection gives the result its names when they are all different; a rename of the result batches
  gives them when two outputs share a name, which DataFusion refuses inside a plan and Spark returns.
- **The call path to today's functions,** by function id, until each function family has its own home: a table
  from function id to a handle of today's implementation, filled once per session. No call goes through a
  registered name.
- **The rule list.** Which of DataFusion's analyzer and optimizer rules run on the new route.
- **The route table.** A tracked file that lists each statement kind as old, shadow or new, the constructs that
  still fall back, and the date by which each kind's old route is deleted.
- **The check on what DataFusion did.** After DataFusion plans, the schema it will return is compared with the
  bound plan's.

## What must always hold

1. **DataFusion is named here and nowhere else in the engine** (rule 6).
2. **Columns are ids on the way in.** The name a column carries into DataFusion is made from its id, in a form
   no user-written name can equal. Result names are applied once, at the end.
3. **DataFusion may not change the plan's meaning.** The bound plan is fully typed. Today's session gives `+`,
   casts from a string, decimal arithmetic, division and integer literals their Spark meaning in analyzer rules
   that run after a plan is handed over (unit A0 counted 49). On the new route the analyzer emits those calls
   itself, by function id, and the bridge runs DataFusion with a reduced rule list: without its type coercion,
   without the rules that change a type, and without the rules whose work the analyzer has done. After
   DataFusion analyzes, and again after it optimizes, the type and nullability of every id are compared with the
   bound plan's. A difference is recorded as drift, with its class (narrowed, widened or retyped), the stage and
   the rule after which it first shows. The bridge does not adapt. One kind of difference is recorded and not
   counted: a column the optimizer proves cannot be null (narrowed, at optimize). Spark's optimizer narrows the
   same way, and the schema a Spark user sees comes from the analyzed plan (owner, 2026-12-14). Every other
   difference counts. On the new route, a counted difference stops the statement before it runs.
4. **A row change is handed over as a plan,** never as text that is parsed again. The Iceberg write path gets
   one entry per verb that takes the source as a plan and the conditions and assignments as expressions over
   ids; the conflict filter and the pruning predicate are made from those expressions, not from text.
5. **No semantics live here.** When an answer differs from Spark's, the fix is in the analyzer, in a rule table,
   or the statement falls back. The bridge is never patched to make an answer come out right.
6. **Fallback is decided before any write.** The route for a statement is chosen during analysis.
7. **The fallback list only shrinks.** The route table's list of constructs that fall back may not grow, and a
   statement kind moves from one route to another by one line (rule 10).
8. **A statement on the old route is untouched.** Shadow mode compares; it cannot change an answer, and it prints
   nothing. Its work runs on a thread of its own name; a panic there is caught, recorded, and kept off the user's
   stderr, and a panic anywhere else prints as it did before.
9. **An id never passes through an API that parses names.** DataFusion's `col()` and its qualified-name readers
   fold case and split at dots. The bridge builds a column from its exact name only, and the names a user gave
   a table's columns stay below the first projection over the scan, qualified by a relation id, so that a user
   column named like an id cannot meet one. The crate's `clippy.toml` lists those calls under
   `disallowed-methods`, and `make engine-clippy` holds it.
10. **What cannot be stated over ids is lowered before the hand-over.** A `USING` or `NATURAL` join reaches the
    bridge as an equi-join and a projection. A set operation's output ids are mapped by the bridge, because
    DataFusion keeps the left input's.
11. **An error names what the user wrote.** An error DataFusion raises on the new route is mapped back to the
    user's names and to Spark's condition before a user sees it; an id in a user-visible message is a defect.
12. **A SQL temporary view is bound by the new front,** at each reference, from its stored text and the
    settings it was created under, as Spark does. Until that exists, a statement that reads one falls back.
    The attribute ids the DataFrame door already writes into field metadata are a different scheme and are
    kept apart from id names.

## The baseline

Counted drift, bridge errors and plans that are not bridged may only fall (owner, 2026-12-14). They were measured
at B1b-2a on three sources: the facade suite, the grid of generated statements, and the corpus. Each bridge error
condition, each drift class, stage and rule, and each kind that is not bridged has its own row in
[`docs/engine/bridge-baseline.tsv`](../../docs/engine/bridge-baseline.tsv). In that file:

- an error's text has its numbers written `N` and its quoted text written `<n>`; text of 90 characters or more is
  cut at the last space in its first 90;
- a drift row counts the ids it names, so one record with several drifting ids adds to several rows.

A unit that touches the bridge measures the same rows, and it may not raise a grid or corpus row. Those two sources
give the same numbers on every run. The facade's raw counts move between runs, because some facade shapes repeat a
different number of times in each run. So a facade row may rise only when every statement behind the rise is one
of those shapes, and the unit's hand-back must name them. A unit that lowers a row writes the lower number into the
file. B1c compares rows only for statements that bridge with no counted drift.

| At B1b-2a | Facade | Grid | Corpus |
|---|---:|---:|---:|
| Plans recorded | 152,366 | 7,242 | 21,847 |
| Bridged | 116,790 | 2,675 | 13,587 |
| Not bridged | 12,063 | 3,841 | 2,924 |
| Drift with a counted record | 15,325 | 211 | 2,635 |
| Drift, only narrowed at optimize (not counted) | 4,015 | 263 | 2,126 |
| Bridge errors | 4,173 | 252 | 575 |

The facade column was measured at B1b-2a's fourth round. Its last round changed only the thread the shadow's work
runs on, and it moved no grid row.

## What it may depend on

In F0: `repark-plan-logical`, `repark-function-api`, `repark-connector-api`, `repark-types`, `repark-conf` and
`repark-error`. Its edges to DataFusion and to today's session crates are declared in unit B1, after the five
probes of unit A0 have said what the bridge can rely on, and they are the owner's to approve. B1b-2a declared
`datafusion` (owner, 2026-12-12); the lockfile changed only in the member lists.

## What it must not contain

- `repark-plan-spec` (rule 1). The bridge receives bound plans only.
- Name resolution, type coercion, or a rewrite that gives a construct its meaning.
- Anything that should outlive DataFusion. If a piece is worth keeping, it belongs in another crate.

## Exit tests

- **A0** (scratch only, before this crate has code): five written answers of yes or no, each with its evidence.
  Do id-named columns pass through today's session unchanged? Does DataFusion's type coercion leave a fully
  typed plan alone? Can a bound `DELETE` or `UPDATE` be handed over as a plan? Can today's functions be called
  by id? Can temporary views and cached frames enter as relations? A "no" changes the design of B1 or B2 before
  either is built. **Answered 2026-12-07:** yes, under five conditions; no; yes, with a new entry in the write
  path; yes, by handles; yes, with SQL temporary views bound again by the new front. The consequences are the
  rule list, the second half of invariants 3 and 4, and invariants 9 to 12.
- **B1:** the whole facade suite passes with `SELECT` on the new route in a CI job of its own. The fallback
  list is written down. The cost on the workload replay is measured; a slowdown outside today's noise holds the
  switch. **B1b-2a (2026-12-14):** the relational core bridges in the shadow; no plan aborts the process (a plan
  deeper than the bound is recorded as not bridged); Iceberg metadata tables reach the bridge by their derived
  name; a panic in the shadow's work prints nothing. B1b-2b (subqueries, dependent joins, windows, generators,
  `CASE`, lambdas, element access and the remaining functions) and B1c follow.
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
