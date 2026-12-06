# map — repark-core/src/local_fs_policy

## Purpose

File-backed unit tests for `../local_fs_policy.rs`, the one local-file write policy of both SQL
doors and `repark.sql()`. Every refusal has a test beside a control that proves the guard is not
refusing everything. `native_ctas.rs` is the native door's Iceberg CTAS refusal (NATIVE-CTAS-ICEBERG-REFUSE-1).

## Contents

- [`tests.rs`](tests.rs) — the `#[cfg(test)] mod tests;` declared in `../local_fs_policy.rs`.
  Classification: the byte-5/7/9 boundaries, `the_location_is_read_the_way_the_write_reads_it`
  (DataFusion's `ListingTableUrl::parse` reading: `%2e%2e`, `%2E%2E`, `.%2e` and `..` removed as
  the URL parser removes them, `file:x` and `file:./x` as `/x`, `%20` decoded, a query dropped, a
  leading space kept and read against the cwd, a `file://<host>` refused as unreadable) and
  `the_written_reading_never_keeps_a_dot_dot` (no spelling leaves a `..` in the written path).
  Containment, owner ruling 114 (b) of 2026-10-16, where the bytes land: the nearest existing
  ancestor resolved through a symlink, a `..` after a missing directory refused by the resolver, a
  dangling symlink, a metadata read failing other than not-found; **V-01, V-02 and V-03**, each
  named "writes outside on today's head" (a symlink then `..`, a percent-encoded dot segment, a
  relative `file:` URL) refuse; `the_cells_of_ruling_114_land_inside_where_the_written_path_lands`
  (`deep/../dd_in`, `deep/../m1/dd_in2`, `s2/../sb_in`, `file://…/x/%2e%2e/pin2`, `x/../pin_bare`,
  `file://…/x/../pin_url`, `inner/x/../y`, each with its computed landing path); **RV-01** (a `[`,
  `?` or `*` in the warehouse path refuses its parent, its siblings and a bare path the glob cuts,
  while the `file:` spelling writes inside), **RV-02** (a `..` over a symlink above the warehouse
  lands inside), **RV-03** (U+E000 to U+E002, literal or percent-encoded, are ordinary characters);
  a warehouse registered through a symlinked path (the macOS `/tmp` shape) contains a direct write,
  a write through an in-warehouse symlink and missing middle directories. The plan walk over
  `Prepare`, `Analyze` and an `Explain` of an `Analyze`; the conf read; the native dialect's
  refusals, which name `repark.sql() does not allow local-file DDL` and no conf, and stay closed
  even with a `repark.sql` extension set true (V-04, ruling 104). **The wrap (ruling 113,
  2026-10-16):** with a recording inner dialect, `the_guard_forwards_every_method_to_the_dialect_it_wraps`
  (all five trait methods reach it; a refused write, direct or under `EXPLAIN ANALYZE`, through
  either execute method, does not, and leaves no file), `the_builder_wraps_the_dialect_it_would_otherwise_use`
  (the build reaches the inner hooks through the guard; the same dialect without the guard
  writes), and `the_judgment_plan_and_the_inner_plan_see_the_same_session_state` (the guard's
  plan and the inner plan both type `TIMESTAMP` with the inner dialect's planner, and its
  analyzer rule is in the state).
- [`native_ctas.rs`](native_ctas.rs) (+ [native_ctas/](native_ctas/map.md)) — **NATIVE-CTAS-ICEBERG-REFUSE-1
  (2026-11-12, owner ruling item 3 (b)):** `refuse_iceberg_ctas`, which `refuse_native_statement` runs
  on the plan the native guard already built. It walks the plan (`Explain`, `Analyze` and `Prepare`
  inputs included) for a `CreateMemoryTable` that carries a query (its input is not the
  `EmptyRelation` a plain `CREATE TABLE` plans), resolves the target against the session's default
  catalog and schema, and refuses with `UnsupportedMarker` (`refusal_message`, which names the
  two-step workaround, `spark.sql` and the card) when `refused_schema` holds: the target catalog
  is a registered Iceberg catalog and the target schema is not a `MemorySchemaProvider` (what a
  native `CREATE SCHEMA` registers). That predicate is the one place to widen the guard to every
  target. The in-memory catalog and in-memory schemas are untouched.

## Pointers

- Up: [src map](../map.md)
- The door pins: `crates/repark-spark/tests/unit/pa_local_fs_policy.rs`,
  `crates/repark-sql/tests/pa_local_fs_policy.rs`,
  `python/repark/tests/session/test_pa_local_fs_policy_1.py`
