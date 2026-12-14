# repark-bridge-datafusion: the temporary hand-over from our analyzer to DataFusion

**Beside the rings (support, temporary) of RePark's own engine.** Status: B1b-2a, the relational core,
shadow only; no longer a skeleton. The layout of record is
[docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their exit tests are in
[docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

| File | What it holds |
|---|---|
| `src/lib.rs` | The module list and the public re-exports: `bridge`, `bridge_named`, `Outcome`, `Report`, `Planned`, `Tables`, `Functions` and the rule-list names. |
| `src/translate.rs` | `Translator`: one DataFusion node per bound node; scans under a relation id with user names below a first projection; `Values` with an id-named schema; set operations projected to fresh ids; `Tables` (`Sync`), with `falls_back` naming a caller's fallback construct. |
| `src/exprs.rs` | Expressions: columns, literals, calls by function id, casts, struct fields (`get_field` by handle), aggregate calls and sort keys. |
| `src/functions.rs` | `Functions`: function id to handle (scalar, aggregate, window), filled once from the caller's session; operator ids mapped to DataFusion operator shapes. |
| `src/rules.rs` | The reduced rule list: today's analyzer entries minus `REMOVED_ANALYZER_RULES`; `planning_state` for a caller that runs the plan. |
| `src/check.rs` | The drift check after analysis and after optimization: type and nullability per id and on the output, classed (`Class`) and blamed on the rule (`blame`); `joins_by_name`. |
| `src/rename.rs` | The final rename: a projection when output names differ, a batch rename (`rename_batch`) when two share a name. |
| `src/names.rs` | `Naming`: the id forms and relation ids; parsing an id back, and mapping ids to user names in an error. |
| `src/types.rs` | Spark logical types to Arrow and back, literals to scalars; collation, char length and interval range stay out of the comparison. |
| `src/planning.rs` | `bridge_then`: refuse the first later kind in plan order by name, then translate, analyze, check, optimize, check, inside `with_depth(depth)`; `Outcome` (`bridged`, `not bridged`, `drift`, `bridge error`). |
| `src/depth.rs` | `reached`: a bound plan's depth (plan and expression levels) measured without recursion; past 512 it refuses without recursing. |
| `src/depth_tests.rs` | Pins for the depth measure and its 512 bound, and for planning on the caller's thread at 64 levels or on a sized thread past it. |
| `clippy.toml` | The workspace clippy settings plus `disallowed-methods` banning name-parsing and by-name calls; live under `make engine-clippy`; a workspace change is copied here. |
| `tests/name_parsing.rs` | Pins that no source file calls DataFusion through a name-parsing helper (`col`, qualified-name and table-reference parsing). |
