# repark-bridge-datafusion: the temporary hand-over from our analyzer to DataFusion

**Beside the rings (support, temporary) of RePark's own engine.** Status: B1b-2a, BERR1, B1b-2b1 (`CASE`,
element access, functions reached under another name or shape), B1b-2b2 (window functions, generators and
grouping sets), PHYS1 (the bridge calls today's aggregates with the argument types they accept), the
relational core, shadow only; no longer a skeleton. The layout of record is
[docs/engine/architecture.md](../../docs/engine/architecture.md); the units and their exit tests are in
[docs/engine/build-plan.md](../../docs/engine/build-plan.md).

The crate's contract is [CONTRACT.md](CONTRACT.md). Code comments are banned in this repository, so the reasons live here. A lane
that works in this crate reads CONTRACT.md first and builds to it; a change to the contract is its own reviewed
change, made before the code that needs it.

| File | What it holds |
|---|---|
| `src/lib.rs` | The module list and the public re-exports: `bridge`, `bridge_named`, `Outcome`, `Report`, `Planned`, `Tables`, `Functions` and the rule-list names. |
| `src/translate.rs` | `Translator`: per bound node; relation-id scans, user names below projection; `Values` via `values_with_schema` on bound id-named schema after nested-nullability guard, else uncast (struct-narrowing/refused); `UNION` unqualified; `INTERSECT`/`EXCEPT` to fresh ids; `Tables`/`falls_back`; `Window`/`Generate`/grouping sets via `window_node`/`generate_node`/`grouping_sets`. Keeps input `scope` for combine casts; union/intersect/except inputs take flag-only casts. |
| `src/exprs.rs` | Expressions: columns, literals, calls by id (aggregates via `casts::widen`, scalars via `casts::elements`), `map` by key/value lists (`pairs`), `locate` as today's `strpos(str, substr)` (`reversed`; other third args not bridged), casts, struct fields, `CASE` branches/`ELSE` as bound, element access via today's `array_element`/`get_field` handles, aggregates, sort keys. CASE/comparison/IN and combined-table args take flag-only casts; constructors via declared wrapper. |
| `src/window.rs` | Windows: bound `Window` as one DataFusion `Window` per identical partition/order keys, aliased to its id; `Functions::windowed` handle, ROWS/RANGE frames with folded offsets and IGNORE NULLS treatment, order regularized as the planner does; aggregate arguments via `casts::widen`. |
| `src/casts.rs` | Call casts: `WIDENED` (24 rows: `sum`/`avg`/`regr_*` numeric widenings, incl. `sum` float to double); `widen` casts only `exact` widenings under `DISTINCT`, else builds uncast; `elements` casts `array` args to the bound element Arrow type. NS1: no `WIDENED`/`exact` row names a nanos type, so nanos args stay uncast. Combined table (`coalesce`,`nvl`,`if`,`nullif`,`greatest`,`least`,`concat`,`array_union`,`array_intersect`,`array_except`,`map_concat`) loosened to one form; merged-output marked. D-FNNULL: `DECLARED` (10 ids: `typeof`, timestamp/parse/unix) declares bound top-level flag; `declares` reads it. |
| `src/casts/tests.rs` | Pins every `WIDENED` row and its value-holding/exact target (except bigint to double), id/bound-type lookup, both widen guards, `DISTINCT` exact-vs-inexact, and the nested-nullability/`elements` guard. NS1: three nanos tests (no row, uncast arg, uncast nanos lists). D-FNNULL: declared table answers builtin ids only, not same-named session functions. |
| `src/declared.rs` | Wraps today's `named_struct`/`make_array`/`map`: today's field with bound nested flags every depth when equal up to flags; casts `array` args (null under not-null errors). Nanos-typed calls keep today's handle. D-FNNULL: `nullable: Option<bool>`; bound flag on `DECLARED` ids when type-equal, else `None`; NULL under not-null refused. |
| `src/declared/tests.rs` | Flags at every depth; differing shape keeps today's field; null under not-null refused; map value list takes value's flag, never key's; nanos constructor keeps today's handle. |
| `src/declared/flag_tests.rs` | D-FNNULL: per `DECLARED` row flag (not-null/loosened), NULL-arg answers NULL, planted NULL refused; closed table excludes doubted ids; nanos keeps today's handle. |
| `src/combine.rs` | Flag-loosening casts for DataFusion type identity: union/intersect/except inputs, CASE, comparisons/IN, combined-table args; equal-up-to-flags only, widened to bound at union/CASE/table outputs; nanos sites uncast. |
| `src/combine/tests.rs` | Loosening at every depth; refuses non-flag differences; never narrows; bound widening; set-op columns; nanos-holding operands never cast. |
| `src/combine/property.rs` | Exhaustive (eleven shapes, depth two): combined flags ≥ each member's and bound's; at/below bound gets bound type; names/leaves/metadata unchanged. |
| `src/functions.rs` | `Functions`: id to handle (scalar, aggregate, window); operator ids to DataFusion shapes; `map` holds today's `map`/`make_array` (`Pairs`); `field`/`item`, `extract`/`locate` (`Reversed`); `SPELLED`: `variance`/`first`/`last`/`listagg`; `windowed`/`generator`/`outer`/`table`: planner handles for windows, generators and `range`. |
| `src/generate.rs` | Generators: bound `Generate` via table function (`range`) or placeholder rewrite (`Functions::generator`/`outer`), scanned over one empty row and aliased to bound ids; `range` over any other input stays `not bridged Generate range over rows`; unrewritten or wrong-width calls stay not bridged. |
| `src/generate/tests.rs` | Pins `range` over more than one input row as not bridged. |
| `src/grouping.rs` | Grouping sets: bound `Aggregate` with `Grouping::Sets` as DataFusion grouping sets plus masked `__grouping_id` cast to bound id; out-of-order or uncovered key sets stay not bridged. |
| `src/rules.rs` | The reduced rule list: today's analyzer entries minus `REMOVED_ANALYZER_RULES`; `planning_state` for a caller that runs the plan; `GENERATOR_RULES`/`generator_rules`: kept analyzer rules rewriting a generator, run by `generate.rs` at `Generate`. |
| `src/check.rs` | Drift check after analysis/optimization: type/nullability per id/output, classed (`Class`), blamed (`blame`); `Walker` reads a renamed union-input column by position at analyze (`Below::Input`), else output/input types (`Below::Output`, `any_input_holds`), plus union field at optimize (`union_holds`); union node read exactly against bound output; `joins_by_name`. |
| `src/check_tests.rs` | Unit tests for the drift check over hand-built DataFusion unions: a drifting union field is recorded once though inputs hold that type; a nullable column below a non-nullable union field is recorded. NS1: nanos types map to today's Arrow nanosecond types (both ways, incl. NULL scalars). |
| `src/rename.rs` | The final rename: a projection when output names differ, a batch rename (`rename_batch`) when two share a name. |
| `src/names.rs` | `Naming`: the id forms and relation ids; parsing an id back, and mapping ids to user names in an error. |
| `src/types.rs` | Spark logical types to Arrow and back, literals to scalars; `represented` (equal up to nested nullability), `tightens` (Arrow struct field nullable to non-null), `of_lists`; collation, char length and interval range stay out of the comparison. NS1: nanos types ↔ Arrow nanosecond timestamps both ways; `of_lists` no to nanos lists (`elements` never casts one). |
| `src/planning.rs` | `bridge_then`: refuse first later kind by name (subquery, lambda, dependent join; `CASE` translated since B1b-2b1, `Window` and `Generate` since B1b-2b2), then translate, analyze, check, optimize, check, in `with_depth(depth)`; `Outcome` (`bridged`, `not bridged`, `drift`, `bridge error`). |
| `src/depth.rs` | `reached`: a bound plan's depth (plan and expression levels) measured without recursion; past 512 it refuses without recursing. |
| `src/depth_tests.rs` | Pins for the depth measure and its 512 bound, and for planning on the caller's thread at 64 levels or on a sized thread past it. |
| `clippy.toml` | The workspace clippy settings plus `disallowed-methods` banning name-parsing and by-name calls; live under `make engine-clippy`; a workspace change is copied here. |
| `tests/name_parsing.rs` | Pins that no source file under `src/`, at any depth (incl. `src/casts/` and `src/generate/`), calls DataFusion through a name-parsing helper (`col`, qualified-name and table-reference parsing). |
