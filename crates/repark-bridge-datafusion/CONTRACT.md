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
  registered name. `map(k1, v1, ...)` is called as today's SQL planner calls it,
  `map(make_array(keys), make_array(values))`, through the `map` and `make_array` handles. Element access is
  called as today's SQL planner calls it, an array item through the `array_element` handle and a map value through
  `get_field`, and the kept analyzer rules give both today's meaning. A map subscript's key is passed without its
  bound implicit cast when that cast renames a struct field at any depth (a struct field, or the element of an
  array): DataFusion's cast pairs struct fields by name where the bound cast pairs them by position, and today's
  map subscript rule then casts the uncast key by position with Spark's leaf cast, as it does on today's route
  (SKO1). Every other cast, explicit casts included, passes as bound. `extract` and `locate` are called through the
  handles the session's expression planners build for `EXTRACT` and `POSITION`. `variance`, `first`, `last` and
  `listagg` are called through the aggregates today's planner resolves for `var_samp`, `first_value`, `last_value`
  and `string_agg`. A window call reaches the handle today's SQL planner picks for its name: the aggregate, except
  `first_value`, `last_value` and `nth_value`, which reach the window function; the bound IGNORE NULLS flag is
  DataFusion's null treatment. Partition keys, order keys and the frame pass as bound, with each frame offset in
  DataFusion's form. A generator reaches today's implementation by function id: `range` through today's table
  function, the others through today's placeholder, the `_outer` one when the bound outer flag is set; today's
  generator rules rewrite the placeholder at the `Generate` before its parent is built. Grouping sets pass as bound,
  and the bound grouping id is DataFusion's `__grouping_id` masked to the key bits, as today's `grouping_id` reads
  it. What would need Spark's meaning stays not bridged under its own kind: a RANGE frame over a date, the outer
  form of `json_tuple` and `stack`, and grouping sets whose first keys are not in key order. `range` reaches the
  table function only over one empty row; over any other input it stays `not bridged Generate range over rows`.
  An aggregate reaches today's implementation with the argument types it accepts. The bridge casts an argument
  only when (function id, bound type, cast type) is a row of the crate's widening table (`src/casts.rs`), today's
  implementation returns the bound result type for the cast input, and the cast cannot fail and gives the value
  Spark's function computes with; under `DISTINCT` only an exact widening is cast. Spark's analyzed plan shows no
  cast for any row, and a row is added only with that evidence; a cast Spark's plan shows is the analyzer's work.
  `VALUES` is built with `values_with_schema` against the bound schema, and the `array` call casts list arguments
  to the bound element's form only when their Arrow types differ; both change only Arrow field names and nested
  nullability flags. The bridge never asks DataFusion to choose a type. `named_struct`, `array` and `map` reach
  today's handles through a wrapper whose field carries the bound call's nested nullability (struct fields, list
  elements, map values) where today's type equals the bound type up to those flags; values are unchanged, and a null
  under a not-null flag is an error at run, never invalid data. The function ids in the crate's declared table
  (`src/casts.rs`, beside the combined table) reach today's handles through the same wrapper, whose field carries
  the bound call's top-level nullability where today's type equals the bound type; the flag comes from the bound
  plan only, a bound nullable flag loosens today's, and a null under a not-null flag is an error at run. A row is
  added only with a live Spark schema, a probe that fails without it, and a reading of the kernel showing it returns
  no null for a not-null input under the flag's settings. A call whose result or argument is or holds a nanosecond
  timestamp keeps today's handle. Where DataFusion needs identical Arrow types, the
  bridge casts flags only, and a flag is only ever loosened: at each union input in the projection that gives it the
  output ids, at each `INTERSECT` and `EXCEPT` input before the join, at `CASE` branches, at the two operands of `=`,
  `<=>`, `<`, `<=`, `>`, `>=` and `IN`, and at the arguments of the function ids in the crate's combined table
  (`src/casts.rs`, beside the widening table). Each member is cast to the form whose every nested flag is nullable
  where any member's is; at a union column, a `CASE` and a table row whose output is the merged type, also where the
  bound type's is, so a member at or below the bound flags gets exactly the bound type, and a member wider than the
  bound type keeps the output wider and its drift counted. A different field name, metadata or leaf type is never
  cast. A table row is added only with a probe that fails without it and a live Spark schema. The two nanosecond
  timestamp types map to the Arrow types today's route uses, and the bridge holds no nanosecond rule: no `WIDENED`
  row, no array-element cast and no declared field or combine cast names a nanosecond type, and a constructor or
  combine site whose type is or holds one keeps today's handle and takes no cast.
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
   Two kinds of fold change an answer, and the bridge holds neither back (D-FNNULL, 2026-12-16). DataFusion's
   optimizer folds a null test (`IS [NOT] NULL`, `IS [NOT] UNKNOWN`) over an expression the bound plan holds not
   null, and drops the expression, its arguments and the producers of its columns, so an error they would raise is
   not raised. Spark folds the same way at a literal and at a table column; there the bridged answer is Spark's and
   today's route raises. Over inline `VALUES` rows Spark evaluates the rows first and raises, and the bridged plan
   answers; that departure is pinned with today's route's, the bridged plan's and Spark's answers under card
   `VALUES-FOLD-1`. DataFusion's simplifier, its passes and its function hooks can also rewrite an expression to a
   value when an operand is held not null, and so drop an operand that would raise, where Spark evaluates the
   operand and raises. The bridge's tests pin examples of that class, at least one for every rule found reached,
   each with the three answers, under card DATAFUSION-SIMPLIFIER-UPSTREAM-1 (with `A & 0` and `0 & A` under its
   sibling card `BIT-AND-ZERO-ERROR-DROP-1`); a new shape of the class is a row added to the card, not a block. Both
   cards block the switch of `SELECT` to the new route, and nothing in either is built in the bridge: no hold and no
   workaround. Since unit SIMP1-NEG (2026-12-19) the analyzer both routes share turns integer unary minus, and
   the SQL function `negative()` over an integer, into RePark's own function, so the simplifier's negation
   identities no longer fire on integers; the bridge's tests pin that today's route, the bridged plan and Spark
   agree on those statements. Inside a lambda body the minus stays DataFusion's negation; where one of those
   identities would match, its operand is wrapped in an identity function the simplifier cannot see through, so
   the statement answers as written (pinned in the facade's tests, not in the bridge's).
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
   stderr, and a panic anywhere else prints as it did before. It reads the session's time zone, ANSI mode and case
   sensitivity once per statement, as today's route holds them, and changes none of them; the parser and the
   analyzer see that one reading, and a zone's offset at an instant is today's route's
   (`repark_common::zone_horizon`). A value the shadow cannot read records `not yet a value of <key> the new engine
   cannot read` and is never replaced by a default.
9. **An id never passes through an API that parses names.** DataFusion's `col()` and its qualified-name readers
   fold case and split at dots. The bridge builds a column from its exact name only, and the names a user gave
   a table's columns stay below the first projection over the scan, qualified by a relation id, so that a user
   column named like an id cannot meet one. The crate's `clippy.toml` lists those calls under
   `disallowed-methods`, and `make engine-clippy` holds it.
10. **What cannot be stated over ids is lowered before the hand-over.** A `USING` or `NATURAL` join reaches the
    bridge as an equi-join and a projection. A set operation's output ids are mapped by the bridge, because
    DataFusion keeps the left input's. Each input of a `UNION` takes the output ids, unqualified, before the inputs
    are combined (a projection input in place, as `type_coercion` does on today's route), so every input of a
    DataFusion union carries the union's names, as DataFusion's union rules assume. The check reads an input's
    column against that input's bound column, and, once the optimizer may have reshaped the union, against the
    union node's own field, which is itself read against the bound output; a drift the analyze stage recorded is
    not recorded again. `INTERSECT` and `EXCEPT`, which DataFusion builds as joins, are projected to the output ids
    after the join. Each input of a set operation takes the flag-only cast of "What it owns" in that projection (a
    union) or before the join (`INTERSECT`, `EXCEPT`).
11. **An error names what the user wrote.** An error DataFusion raises on the new route is mapped back to the
    user's names and to Spark's condition before a user sees it; an id in a user-visible message is a defect.
12. **A SQL temporary view is bound by the new front,** at each reference, from its stored text and the
    settings it was created under, as Spark does. Until that exists, a statement that reads one falls back.
    The attribute ids the DataFrame door already writes into field metadata are a different scheme and are
    kept apart from id names.

## The baseline

Counted drift, bridge errors and plans that are not bridged may only fall (owner, 2026-12-14), except by plans that
move toward bridged (owner, 2026-12-14, for a unit that bridges more). They were first measured at B1b-2a on three
sources: the facade suite, the grid of generated statements, and the corpus. Each bridge error
condition, each drift class, stage and rule, and each kind that is not bridged has its own row in
[`docs/engine/bridge-baseline.tsv`](../../docs/engine/bridge-baseline.tsv). In that file:

- an error's text has its numbers written `N` and its quoted text written `<n>`; text of 90 characters or more is
  cut at the last space in its first 90;
- a drift row counts the ids it names, so one record with several drifting ids adds to several rows.

Each plan has a rank: not bridged 0, a bridge error 1, counted drift 2, drift only narrowed at optimize 3, bridged 4.
A unit that touches the bridge measures the same rows at its base and at its head, and no plan may lower its rank. A
plan may drop its rank when its old rank came from a wrong answer the unit fixes; each such plan is listed by
statement with its three answers (owner, 2026-12-16). A
fixed error or a newly bridged kind sends DataFusion plans it never planned before, and some land in a drift row or a
new error row. So a row may rise only by plans that raised their rank in that unit, and the hand-back names each row
that rose and by how much. A row may also rise by plans that kept their rank when the unit changed only their drift
class, stage, rule or error text; the hand-back lists each such plan by statement (owner, 2026-12-15). A plan that stays not bridged may move from a kind the unit bridges to the next kind
its bound tree holds; that kind's row rises, and the hand-back lists each such plan by statement (owner, 2026-12-15).
A statement the base bound with a type or setting that differs from today's route's may become not yet; the
hand-back lists each by statement (owner, 2026-12-15).
The grid and the corpus give the same numbers on every run and number every statement, so
both are checked statement by statement. The facade's raw counts move between runs, because some facade shapes repeat
a different number of times in each run. So a facade row may rise only by statements of the kinds the unit fixes or
adds, or by those shapes, and the hand-back names them. A unit writes its head's grid and corpus numbers into the
file, and its head's number for each new facade row. A facade row already in the file becomes its earlier number
moved by the change the unit's own shapes made to it, counting only shapes recorded the same number of times at the
base and at the head; shapes that repeat a different number of times in each run never move a facade row, up or
down. B1c compares rows only for statements that bridge with no counted drift.

One exception names its unit (owner, 2026-12-14). Fixing a bridge error can let translation reach a construct the
error stopped it before, so a plan can fall from a bridge error to `not bridged`. For BERR1 (the map call and the
set-operation chain), measured together with B1b-2b1 against main, such a plan is allowed when its outcome at main is
an error of those families and it lands on `not bridged <K>` where its bound tree at main already held a K node, or on
another bridge error whose failing DataFusion site the hand-back names and a card records. Each such plan is listed
statement by statement. A plan at counted drift or above at main gets no exception. The exception holds for the unit
it names and for no other.

| At SKO1 | Facade | Grid | Corpus |
|---|---:|---:|---:|
| Plans recorded | 153,636 | 7,242 | 21,847 |
| Bridged | 135,553 | 3,269 | 15,488 |
| Not bridged | 7,029 | 3,308 | 2,055 |
| Drift with a counted record | 6,231 | 312 | 1,860 |
| Drift, only narrowed at optimize (not counted) | 4,679 | 299 | 2,217 |
| Bridge errors | 144 | 54 | 227 |

The numbers of D-FNNULL, D-NEST, NS1, SESS1, PHYS1, B1b-2b2, B1b-2b1, BERR1 and B1b-2a are in the file's history.
The facade column is the head's own run. The file's facade rows move only by each unit's same-count shapes, so the
file's facade totals differ from this run's by the repeat-count shapes. SKO1's facade run recorded 1,473 more plans
than D-FNNULL's, all in repeat-count shapes. The file's facade rows moved only by SKO1's same-count shapes:
`total bridged` fell by 3 and `total bridge error` by 1, and `total drift, only narrowed at optimize` and
`narrowed/optimize/optimize_projections` rose by 4, the four plans lowered under the owner's amendment of
2026-12-16.

## What it may depend on

In F0: `repark-plan-logical`, `repark-function-api`, `repark-connector-api`, `repark-types`, `repark-conf` and
`repark-error`. Its edges to DataFusion and to today's session crates are declared in unit B1, after the five
probes of unit A0 have said what the bridge can rely on, and they are the owner's to approve. B1b-2a declared
`datafusion` (owner, 2026-12-12); the lockfile changed only in the member lists.

## What it must not contain

- `repark-plan-spec` (rule 1). The bridge receives bound plans only.
- Name resolution, type coercion (a type the bound plan does not hold, chosen in the bridge), or a rewrite that
  gives a construct its meaning.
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
  name; a panic in the shadow's work prints nothing. **B1b-2b1 (2026-12-14):** `CASE`, element access and the
  functions today's route reaches under another name or argument shape bridge in the shadow. Where today's meaning
  departs from Spark's (an index out of range under ANSI, a NULL map key, `extract` of seconds), the departure is
  pinned with both answers, not built in the bridge. The 64 function ids today's route refuses stay
  `not bridged function <name>`. **B1b-2b2 (2026-12-15):** windows, generators and grouping sets bridge in the
  shadow, with Spark's rows for every shape the unit pins. Where today's route refuses a shape (a `LATERAL VIEW`, a
  multi-alias generator, a generator as a table function, `WITH ROLLUP` with `grouping_id`), the bridge answers as
  Spark; where today's meaning departs from Spark's (a RANGE frame that counts a NULL key, `last_value(x, true)`),
  the departure is pinned with the answers, not built in the bridge. **PHYS1 (2026-12-15):** bridged plans of the
  widened aggregates, of `VALUES` with lists and of the `array` list shape build and run with Spark's rows; on the
  facade, bridged plans that fail physical planning fall from 788 to 259 (235 of them tests that damage manifest
  files on purpose), and no plan lowers its rank. **SESS1 (2026-12-15):** the shadow parses and binds with the
  session's time zone, ANSI mode and case sensitivity, read at each statement; every listed region's offset equals
  live Spark's at 24 instants from the year 1000 to 2800, a zone the settings cannot hold records `not yet`, the
  user's answer is unchanged with the shadow off and on, and no plan changes rank. **NS1 (2026-12-15):** the
  engine's data type holds RePark's two nanosecond timestamp types, whose oracle is today's route, not Spark (Spark
  refuses both). A statement over a nanosecond value binds only where a named test proves its shape equal to today's
  route, and records `not yet` wherever its bound output differs from today's route in a column's name, type or
  nullability; the shadow compares names exactly as today's frame shows them. In the eight nanosecond test files,
  3,817 statements bind that did not; 966 that bound with a microsecond description no longer do (the owner's
  standing rule); no plan lowers its rank. **D-NEST (2026-12-16):** struct, array and map constructors bridge with
  the bound nested nullability, and the casts at combine sites only loosen a flag. No run returns a null under a
  not-null flag, no plan lowers its rank, 5,475 facade plans rise (most from counted drift to bridged), and no run
  that succeeds at main fails. **D-FNNULL (2026-12-16):** ten function handles declare the bound result flag; the
  folds this lets DataFusion make are pinned under `VALUES-FOLD-1` and DATAFUSION-SIMPLIFIER-UPSTREAM-1, which block
  the switch of `SELECT`; no plan lowers its rank; 3,120 facade plans rise, and counted facade drift falls from
  8,571 to 4,805. **SKO1 (2026-12-17):** a map subscript's key whose implicit cast renames a struct field at any
  depth reaches today's positional key lookup. `struct_keys::*` in
  `crates/repark-spark/src/router/shadow/bridge/tests/struct_keys.rs` pin the bridged answer of a struct map key
  whose fields are reordered, renamed, partly renamed, in another case, nested three deep, in an array or an array
  of arrays, NULL, or a TIMESTAMP_NTZ leaf, and of a struct key read from a field and an array key read from an
  element, equal to today's route and Spark in UTC, America/New_York and Asia/Kolkata; `exprs::tests::*` in
  `src/exprs_tests.rs` pin each branch of `lookup`, a key of every expression kind, and `types::renames`. Six
  plans (four facade, two corpus) drop from bridged to drift only narrowed at optimize under the owner's amendment
  of 2026-12-16, each listed with its three answers. **WR1 (2026-12-17, a change of today's route):** today's
  route answers `GROUP BY ... WITH ROLLUP` and `WITH CUBE` with Spark's rows, `grouping_id` included (card
  GROUP-BY-MODIFIER-DROP-1), so that shape is no longer one today's route refuses;
  `a_with_rollup_list_reaches_rollup_today_and_bridged_with_sparks_answers` in `grouping_sets.rs` holds both routes
  to Spark's answer. Today's route refuses the Hive form `GROUP BY a, b GROUPING SETS (...)`, which the bridge
  answers as Spark. The rest of B1b-2b (subqueries, dependent joins and lambdas) and B1c follow.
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
