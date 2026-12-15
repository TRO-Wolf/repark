# repark-bridge-datafusion: the temporary hand-over from our analyzer to DataFusion

**Beside the rings (support, temporary) of RePark's own engine.** Status: B1b-2a, BERR1, B1b-2b1 (`CASE`,
element access, functions reached under another name or shape), the relational core, shadow only; no longer a
skeleton. The layout of record is
[docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their exit tests are in
[docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

| File | What it holds |
|---|---|
| `src/lib.rs` | The module list and the public re-exports: `bridge`, `bridge_named`, `Outcome`, `Report`, `Planned`, `Tables`, `Functions` and the rule-list names. |
| `src/translate.rs` | `Translator`: one DataFusion node per bound node; scans under a relation id, user names below a first projection; `Values` id-named schema; each `UNION` input given the operation's output ids unqualified (`outputs_of`; projection inputs re-aliased by `sources`), in `union_inputs`; `INTERSECT`/`EXCEPT` to fresh ids; `Tables` (`Sync`); `falls_back` names a fallback. |
| `src/exprs.rs` | Expressions: columns, literals, calls by id, `map` by key/value lists (`pairs`), `locate` as today's `strpos(str, substr)` (`reversed`; other third args not bridged), casts, struct fields, `CASE` branches/`ELSE` as bound, element access via today's `array_element`/`get_field` handles, aggregates, sort keys. |
| `src/functions.rs` | `Functions`: id to handle (scalar, aggregate, window), filled once per session; operator ids to DataFusion shapes; `map` holds today's `map`/`make_array` (`Pairs`); `field`/`item` for field/element access; `extract`/`locate` from session planners (`Reversed`); `SPELLED`: `variance`/`first`/`last`/`listagg` to today's aggregates. |
| `src/rules.rs` | The reduced rule list: today's analyzer entries minus `REMOVED_ANALYZER_RULES`; `planning_state` for a caller that runs the plan. |
| `src/check.rs` | Drift check after analysis/optimization: type/nullability per id/output, classed (`Class`), blamed (`blame`); `Walker` reads a renamed union-input column by position at analyze (`Below::Input`), else output/input types (`Below::Output`, `any_input_holds`), plus union field at optimize (`union_holds`); union node read exactly against bound output; `joins_by_name`. |
| `src/check_tests.rs` | Unit tests for the drift check over hand-built DataFusion unions: a drifting union field is recorded once though inputs hold that type; a nullable column below a non-nullable union field is recorded. |
| `src/rename.rs` | The final rename: a projection when output names differ, a batch rename (`rename_batch`) when two share a name. |
| `src/names.rs` | `Naming`: the id forms and relation ids; parsing an id back, and mapping ids to user names in an error. |
| `src/types.rs` | Spark logical types to Arrow and back, literals to scalars; collation, char length and interval range stay out of the comparison. |
| `src/planning.rs` | `bridge_then`: refuse first later kind by name (subquery, lambda, dependent join, window, generate; `CASE` translated since B1b-2b1), then translate, analyze, check, optimize, check, in `with_depth(depth)`; `Outcome` (`bridged`, `not bridged`, `drift`, `bridge error`). |
| `src/depth.rs` | `reached`: a bound plan's depth (plan and expression levels) measured without recursion; past 512 it refuses without recursing. |
| `src/depth_tests.rs` | Pins for the depth measure and its 512 bound, and for planning on the caller's thread at 64 levels or on a sized thread past it. |
| `clippy.toml` | The workspace clippy settings plus `disallowed-methods` banning name-parsing and by-name calls; live under `make engine-clippy`; a workspace change is copied here. |
| `tests/name_parsing.rs` | Pins that no source file calls DataFusion through a name-parsing helper (`col`, qualified-name and table-reference parsing). |
