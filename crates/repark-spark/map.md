# map — repark-spark

CC-3 (2026-08-30): comments condensed to one line; banners removed; truncated comments rewritten as complete sentences (D-001).

## Purpose

The **Spark SQL door** (tier 3): a statement
router (`execute` / `execute_with_read_only` / `execute_static_overwrite`) parses with DataFusion's `sqlparser` (Databricks
dialect + token-level normalisers for Spark-isms), intercepts the forms DataFusion cannot
execute against Iceberg, and passes everything else through the Spark passthrough
(`spark_ast` — eager analysis + eager DML/COPY commands + the G5b / G5b-R temporal-`RANGE`
conformance call; a bare sort key's NULL placement comes from the session's
`datafusion.sql_parser.default_null_ordering` option (`nulls_min`), not from a rewrite).
`SparkDialect` adapts the router to `repark_core::SqlDialect`; `SparkExtension` installs the
`build()` registrations (function registry + analyzer rules + cardinality/`repark.sql.*`
config) via `repark_core::SessionExtension`, and **composes `repark_ta::TaExtension`** for the
TA window UDFs.

Live: CTAS + column-def CREATE TABLE, DROP
TABLE, namespace DDL, ALTER (I6/I7), MERGE INTO, INSERT OVERWRITE (empty + stage-then-swap), CALL
(I3), branch/tag ref DDL (I5) + the write-to-branch sniff, DESCRIBE/SHOW namespace (Groups
Z + AB), metadata tables (I2), the time-travel scanner (I1 — the pin half lives in
`repark_core::time_travel`), the multi-statement / P11 / MoR-valve / SEC-02 guards, TRUNCATE
TABLE, and the DML passthrough. **Change-rename refusal (2026-09-21):** the Hive
`CHANGE COLUMN` intercept refuses the two-name rename form at parse time
(`[PARSE_SYNTAX_ERROR]`, SQLSTATE 42601) and keeps the same-name type/COMMENT
form ([router/hive_change_column.rs](src/router/hive_change_column.rs)). The unit
battery is under `tests/unit/` (navigation
[tests/unit/map.md](tests/unit/map.md)).

## Contents

- `Cargo.toml` — deps: repark-core, repark-iceberg, repark-functions, repark-ta (feature
  `datafusion`, for the composed `TaExtension`), datafusion + fork family, regex (SHOW … LIKE),
  async-trait (dialect seam), tracing (the purge sweep's single warn line, V-001), repark-common
  (**IPI-51 PR6 slice 3**, 2026-09-21: graduated dev → normal — `normalize.rs` renders through
  `repark_common::spark_error`, and the `#[cfg(test)]` Q13 matrix keeps auditing against the
  `surfaces` registry); dev-deps add chrono + futures (battery).
  **ICE-READ-PERF-0 (2026-09-19):** dev-dep `serde_json` (the bench's
  JSON output and bed manifest), a `[[bench]] ice_read_perf` (`harness = false`) and a
  `[[test]] ice_read_perf_pins` whose root is `benches/ice_read_perf/pins.rs`, so the bench's
  modules are unit-tested without a `#[path]` and without a second target on one file.
  **B1b-1:** product edges to the new front (the analyzer, parser-spark, semantics-spark,
  connector-api, conf, types, error, function-api and `fn-*` crates), for the shadow (decision 1, ruling Q1).
- [src/map.md](src/map.md) — module-by-module navigation.
- [benches/map.md](benches/map.md) — the Iceberg read-performance bench bed (ICE-READ-PERF-0).
- [tests/map.md](tests/map.md) — integration tests using Session + SparkExtension + SparkDialect.

## I want to...

| ...do this | go to |
|---|---|
| Follow a SQL statement through the router | [src/map.md](src/map.md) → `router.rs` |
| Add/adjust a Spark-ism normaliser | `src/normalize.rs` |
| Change temporal / unit-less `RANGE` window-frame semantics | `src/window_range.rs` |
| Change what the extension registers | `src/extension.rs` |
| See why a construct refuses | `src/router.rs` and the owning handler |

## Component contract

- **Owns:** the Spark SQL door — the statement router (`execute` / `execute_with_read_only` / `execute_static_overwrite`),
  `SparkDialect` (adapts to `repark_core::SqlDialect`), `SparkExtension` (installs the function
  registry + analyzer rules + cardinality config + `parse_float_as_decimal=true`, and composes `repark_ta::TaExtension`), the
  Spark-ism normalizers + the `spark_ast` passthrough. **U5:** `SparkExtension::configure`
  installs `spark.sql.ansi.enabled` (default TRUE). **FNP-4B (2026-09-15):** `configure` also
  wires the Databricks session parser dialect and the `escapedStringLiterals` build-conf carrier
  (default `false`); the router canonicalizes every statement once at the front door.
- **Does not own:** the shared Iceberg machinery (repark-iceberg); the function / analyzer
  implementations (repark-functions); TA kernels (repark-ta); the ANSI door (no door↔door edge).
- **Public inputs:** a `SessionContext` + `CatalogRegistry` + Spark-dialect SQL text; via the seams, a
  session at build time.
- **Public outputs:** DataFusion `DataFrame`s; the installed Spark semantics on a session.
- **State & lifecycle:** per-call routing over an `EngineContext` snapshot; registrations installed
  once at build via `SparkExtension`.
- **Allowed internal deps:** `repark-core`, `repark-iceberg`, `repark-functions`, `repark-ta` (feature
  `datafusion`), `repark-common` (condition catalogue + surface matrix) — same-tier edges to
  functions / ta are legal, and the new-front crates above (B1b-1) for the shadow.
- **Failure model:** `DataFusionError` propagation + targeted loud refusals for unsupported / wrong-form
  statements; folds to the session taxonomy in core.
- **Extension points:** add / adjust a Spark-ism normalizer (`normalize.rs`); change what the
  extension registers (`extension.rs`); add a router arm (`router.rs` + a handler module).
- **Test strategy:** `cargo test -p repark-spark` — Session + `SparkExtension` + `SparkDialect`
  integration; the lib-root unit battery; the Q13 surface-matrix audit.
- **Known limitations:** open issues for this door are listed in
  [../../STATUS.md](../../STATUS.md) "Known correctness issues". Every divergence that has been
  *disposed of* — declared, or backlogged with an intent to fix — has its semantics, its pin and
  its rationale in the divergence registry
  ([../../docs/spark-sql-iceberg-parity.md](../../docs/spark-sql-iceberg-parity.md)); this door's
  statement-surface gaps are its §2. Link, never restate.

## Pointers

- Up: [../map.md](../map.md). Design: `../../docs/design/sql-doors.md`; brief:
  `../../docs/history/port-v2/phase-2-sql-doors.md`.

## Debug

| Symptom | First check |
|---|---|
| Unexpected `NotImplemented` | Check the owning handler and its targeted refuse contract |
| Spark ORDER BY nulls in the wrong place | The session must install `SparkExtension`, which sets `datafusion.sql_parser.default_null_ordering` to `nulls_min` (a session without it, such as a plain `DataFusionDialect` session, keeps DataFusion's `nulls_max`) |
| Spark function unknown (`weekofyear`, …) | The session must install `SparkExtension` (register hook) |
| `ta_ema`/`ta_adx`/… unknown | Same hook — `SparkExtension` composes `repark_ta::TaExtension`; a bare `SessionContext` has no TA UDFs |

First checks: `cargo test -p repark-spark`. Escalate to: [../map.md#debug](../map.md).
