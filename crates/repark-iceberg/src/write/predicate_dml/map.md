# map — repark-iceberg/src/write/predicate_dml

ICE-CATALOG-SESSION-1 S9 (2026-09-20): the identity collectors' scratch ref and `survivor_sql`'s rewrite ref quote through the split-aware scratch quoter — a 3-part MERGE scratch name renders as three segments, never one dotted identifier (fixes the count_fold reds).

ICE-MIXED-CASE-1 (2026-09-17): predicate DML delegates column resolution to the shared scope helpers so UPDATE/DELETE WHERE folds case exactly like the SELECT door.

CC-3 (2026-08-30): comments condensed to one line; banners removed; truncated comments rewritten as complete sentences (D-001).

## Purpose

Children of [`predicate_dml.rs`](../predicate_dml.rs) (`execute_predicate_dml` — identity
DELETE / UPDATE with a subquery `WHERE`): the test batteries and, since V3-8, the projection
helpers. Both are split out because the parent sits near its size ceiling.

Created by **LRS-5 (2026-08-20)**: both had been included from `write/` with `#[path = "…"]`.
Source comments retain predicate and cleanup contracts; implementation narration is omitted.
AGENTS.md allows a test-fixture exception only where the canonical layout cannot work — here it
works, so the attribute is gone rather than documented.

## Contents

- `lineage.rs` — **V3-8 (2026-09-02):** the write-column list, the survivor/new-value SELECT
  lists and the update value schema, with the format-v3 lineage pair appended when the table
  carries it (`_last_updated_sequence_number` projected NULL for a changed row, as V3-7's MERGE
  writer does). Extracted so `predicate_dml.rs` stays under its exact size baseline.
  **V3-9 (2026-09-02):** also `push_identity_pair`, which reuses the previous `Arc<str>` when
  the matched row's data-file path is unchanged — one allocation per distinct path instead of
  one per row (600k rows on one file: 31.0 → 11.5 ms, 66,000,000 → 110 B retained). It lives
  here rather than in the parent because `predicate_dml.rs` sits at an exact line ceiling (1142 since RP-7). **RP-7 (2026-09-02):** `push_pairs_from_batch` moved here for the same reason; both identity collectors now stream and call it once per arriving batch.
  pins: v3-8-subquery-where-lineage/C-002; v3-9-mor-predicate-dml-dv/C-009
- `lineage.rs`, `../predicate_dml.rs` — **UPDATE-SCHEMA-BATCH-MISMATCH-1 (2026-11-13):** `project_update_data_batch` sets each value field's nullability to the declared value schema's OR the planned field of the identity stream's schema, which `collect_identity_update_rows` captures once and passes in, never from the batch's data. Every new-value batch of a statement then carries one schema, so `cow_commit.rs`'s `register_update_values_table` accepts the batches in any arrival order; before, a NULL-free batch first and a batch with a NULL later refused with `Mismatch between schema and batches`. A computed NULL into a required column still reaches the writer's NOT NULL refusal. Evidence: [task/wo/update-schema-batch-mismatch-1/](../../../../../task/wo/update-schema-batch-mismatch-1/map.md).
  Pinned by `tests/batch_nullability.rs` and the facade file `test_update_schema_batch_mismatch_1.py`.
- `cow_commit.rs` — **COW-UPDATE-UNMATCHED-1 (2026-12-03):** `register_update_values_table` consumes each new-value batch and casts it to `update_values_schema` (the column types and the v3 lineage pair) with `merge::cast_one_batch_to_write_schema`, the cast the writer gives merge-on-read's batches, before the `survivors UNION ALL newvals` rewrite. Both arms then carry the column type, so the union keeps the unselected rows exact; before, a `SET` whose type differed from the column's made DataFusion's union coercion pick another common type, which rounded a `DECIMAL` whose scale the `SET` cut and reparsed `STRING` text as a `DATE` (or refused). Evidence: [task/wo/cow-update-unmatched-1/](../../../../../task/wo/cow-update-unmatched-1/).
- `lineage.rs`, `../predicate_dml.rs` — **ICE-TSNS-TYPE-PLANNER-1, ruling 91 (2026-10-15):**
  an identity `UPDATE … WHERE` into a `TIMESTAMP` (the microsecond instant) narrows its SET
  value as the MERGE insert arm does. `analyzed_identity_update` (here, called by the
  parent's `collect_identity_update_rows`) analyzes the plain projection once;
  `instant_store_columns` names each instant target whose analyzed value
  `ntz_store::needs_ltz_instant_cast` flags (a nanosecond, NTZ or date value); the
  projection is planned again with `update_cast::store_assignment_cast_sql` around those
  values. Before, the raw nanosecond value reached U-3's guard (`store of column v would
  coarsen a timestamp … outside the narrowing kernel`) while the same SET without `WHERE`,
  and with a written `CAST(… AS TIMESTAMP)`, stored the floor. U-3's guard stays.
- `lineage.rs` — **WO NTZ-1 slice 2 (2026-09-27):** `update_projection_sql` wraps an
  assigned value whose target is `Timestamp(µs, None)` in the `ntz_store` wall-cast UDF
  call, so an identity UPDATE stores the session-zone wall; every other target keeps
  the raw projection.
- `lineage.rs` — **ICE-TSTZNS-WALL-1 (2026-10-10):** `update_projection_sql` asks
  `ntz_store::store_kernel_sql`, so an assigned value whose target is `timestamptz_ns` goes
  through the zoned kernel in both row-level modes. Reason and scope: the `ntz_store.rs` row
  of the parent directory map.
- `lineage.rs` — **ICE-TSNS-MERGE-WALL-1 (2026-10-09):** `update_projection_sql` asks
  `ntz_store::wall_cast_sql` for the wrap, so an assigned value whose target is
  `Timestamp(ns, None)` goes through the nanosecond wall kernel as a microsecond one goes
  through the NTZ kernel. Before, an identity UPDATE of a `TIMESTAMP` into a `timestamp_ns`
  column stored the instant's UTC wall. Reason and scope: the `ntz_store.rs` row of the parent directory map.
- `residual.rs` — **RP-7 (2026-09-02):** `identity_scan_residual`, the key-bounds residual the
  identity DML scratch scan carries. Re-parses `selection_sql` (the spec carries SQL, not an AST)
  and matches only a POSITIVE uncorrelated `IN` or a positive `EXISTS` whose correlation is one
  bare equality; everything else, and `repark.merge.scan-pruning=false`, leaves the scan
  unfiltered. `owner_side` resolves each qualifier ONCE and returns `None` when it names neither
  owner or BOTH, and `source_shadows_target` rejects the whole hint when the target alias also
  names the subquery relation — Spark binds the inner name to the subquery's relation, so a
  shadowed `s.id = s.id` is uncorrelated and deletes everything. Bounds come from `scan_prune::residual_bounds_predicate`, the same helper PERF-04
  gave MERGE. Extracted so `predicate_dml.rs` stays under its exact size baseline, which
  ratcheted 1164 → 1142 in the same change.
- `plain.rs` — **RP-9 r2 (2026-09-03):** `try_allowed_plain_identity` takes a three-part
  Iceberg `DELETE` whose `WHERE` is a scalar comparison (not an `IN` list, not a
  subquery, not a branch selector `catalog.ns.table.branch_*`), so the Spark and ANSI
  doors run it through `execute_predicate_dml` and the target-scan partition map. The
  fork's DataFusion delete exec was passing `HashMap::new()` into the DV close, so
  F-23's skip never engaged on `DELETE … WHERE id = 0`. UPDATE, literal `IN` lists,
  four-part `table.branch_*` names, and names whose catalog is not in the session
  registry (Spark rewrites a branch DELETE onto `datafusion.public.<temp>`) stay on
  the fork `TableProvider`.
  (`plain.rs::try_allowed_plain_identity` refuses with a plan error on an invalid target namespace; its `# Errors` doc is the one line the clippy `missing_errors_doc` gate forces on a `pub fn` returning `Result`)
  **ICE-LIST-NULL-2 (2026-09-19):** `selection_refs_non_primitive` parses the claimed
  selection and resolves every bare or target-qualified column against the table's
  Iceberg schema through the shared `conflict_filter::top_level_field` rule; any
  list, map or struct hit declines the identity claim. `plain_identity_needs_fork`
  is the shared async seat both doors call after loading the target (a failed load
  answers false, so the statement keeps the old loud path). Primitive-only
  selections stay on the identity path with no behaviour or performance change.
- `subquery_where.rs` — **REPARK-SQL-UPDATE-SUBQUERY-WHERE-1 (2026-10-16, owner ruling
  106 (a)):** the one home of the G3-E8 refusal for the ANSI door and `repark.sql()`.
  `refuse_dml_subquery_predicate(statement, identity_forms_execute)` refuses a `DELETE` or
  `UPDATE` whose `WHERE` holds a subquery, with the G3-E8 text byte for byte. With
  `identity_forms_execute` true it first lets the allow-listed forms through
  (`try_allowed_delete_in`, `try_allowed_update_in`), because the caller's identity path
  answers them. The ANSI router passes true; `DataFusionDialect`, the `repark.sql()` door,
  passes false, so there every form refuses. Moved from `repark-sql/src/guards.rs` without
  its comments; it reuses this module's subquery probe (`expression_contains_subquery`)
  where the guard had its own. The Spark SQL door keeps its copy in
  `repark-spark/src/normalize.rs` (ruling Q7 of round 2; a later tidy unit folds it).
- [tests/](tests/map.md) — DELETE and identity UPDATE batteries.
- `subquery_where.rs`, `plain.rs` — **DML-SUBQUERY-UDF-1 part 1 (2026-12-03):**
  `try_allowed_subquery_where` is the Spark door's widened allow-list: a `DELETE`, or an
  `UPDATE` whose `SET` holds no subquery, with any subquery in its `WHERE` (scalar, `[NOT] IN`,
  `[NOT] EXISTS`, under `AND`/`OR`/`NOT`/`CASE`, two subqueries, the target itself, `VALUES`,
  non-simple bodies) through `plain.rs`'s `allowed_delete_with`/`allowed_update_with`. It keeps
  out `ANY`/`ALL` (Spark 4.1.2 refuses them as a parse error), a full-name target column
  read inside a subquery over the target or anywhere once the target has an alias (the rename
  to the alias would rebind it; Spark refuses `UNRESOLVED_COLUMN`), and an `IN` list written
  `IN (SELECT '<string>')` with nothing else in the body (Spark parses it as a typed literal
  and refuses `UNSUPPORTED_TYPED_LITERAL`; `AS c`, `FROM`, `WHERE`, `LIMIT` and `= (SELECT 'b')`
  answer). `identity_matches_spark` plans `SELECT 1 FROM <target> AS <alias> WHERE <selection>`
  and answers false for any volatile expression in that plan, subqueries included (Spark refuses
  `INVALID_NON_DETERMINISTIC_EXPRESSIONS`; `current_date()`/`now()` are stable and answer), for
  an `IN` subquery seated where DataFusion's two-valued mark join differs from Spark's null-aware
  `NOT IN`: a `NOT IN` or `NOT (x IN …)` that is not a whole conjunct of its `WHERE`/`HAVING`,
  or a positive `IN` with anything but `AND`/`OR` above it (delta 2, 2026-12-06, measured in
  the evidence's `counts.json` `delta2_positions`), and for a correlation Spark can only plan with a domain join over the target, which Spark
  refuses on copy-on-write ("Unexpected row-level read relations"): an outer reference outside
  a `WHERE`, a non-equality correlation under an aggregate, `DISTINCT`, `LIMIT` or `ORDER BY`,
  any correlation under a set operation, join or window, `[NOT] EXISTS`/`IN` over an ungrouped
  aggregate, `HAVING` with an outer reference, and a correlated subquery nested in a subquery.
  The ANSI router and `repark.sql()` do not call either. Evidence:
  [task/wo/dml-subquery-udf-1/](../../../../../task/wo/dml-subquery-udf-1/).
- `plain.rs` — **WO U9-TYPES-1 PR2 (2026-09-26):** `selection_refs_non_primitive` becomes
  `selection_refs_needs_fork`: a `uuid` column in the `WHERE` joins the non-primitive ones on
  the fork path, and `plain_identity_needs_fork` also sends an UPDATE that assigns a `uuid`
  column there, so uuid text parses through the fork's uuid-as-string DML.
  **WO U9-TYPES-1 round-3 fixer (2026-09-26):** `carries_uuid` looks through struct, list and
  map children, so an UPDATE assigning a `STRUCT<u: uuid>` column (whole or one field) takes
  the fork path too, where it was planned as a UNION of stored bytes and presented text.
  **STRING-LITERAL-ESCAPE-1 verifier fold (2026-09-30):** selections render
  through `sql_text::render_for_reparse` so string values re-parse exactly.
- `plain.rs` (branch) — **ICE-SESSION-WRITE-CONF-1 round 1 (2026-09-19):** `split_branch_parts`
  reads a four-part `<catalog>.<ns>.<table>.branch_<name>` DML target into the table plus the
  ref, which lands on `PredicateDmlSpec.branch`; the executor scans that ref's snapshot and
  commits `to_branch`, so an owned identity DELETE / UPDATE can serve a branch.
- `plain.rs` — **ICE-SESSION-WRITE-CONF-1 round 1 (2026-09-19):** the UPDATE allow-list moves
  here from `predicate_dml.rs` (which re-exports both entry points, so no caller moves) and
  (the moved bodies shed their doc comments per the owner ban and carry
  `#[allow(clippy::missing_errors_doc)]`; the error contract is: a `DataFusionError::Plan`
  when the target namespace is invalid, `Ok(None)` for any shape outside the allow-list).
  `try_allowed_plain_update` is `try_allowed_update_in` with the plain scalar-comparison
  predicate instead of the uncorrelated `IN` hole (`allowed_update_with` is the shared body),
  so an owned identity UPDATE can serve a plain `UPDATE … WHERE col = v`.
- `plain.rs` — **ICE-SESSION-WRITE-CONF-1 round 3 (2026-09-19):**
  `try_allowed_plain_identity_or_update` is the ONE rule both doors ask — plain identity
  DELETE first, then the plain UPDATE allow-list. It exists because the two doors had drifted:
  the Spark door consulted the UPDATE arm only when a session write conf was set (so a
  codec-only conf could change a plain UPDATE's committed file count), and the native door
  never consulted it at all (so `repark.sql`'s UPDATE committed unstamped where the facade
  stamped). Neither door reads the session conf to decide ownership now.
- `cow_commit.rs` — **ICE-SESSION-WRITE-CONF-1 round 3 (2026-09-19):**
  `commit_identity_update_cow` drives ONE rolling writer. Its rewrite stream is
  `survivors UNION ALL new-values`, and the parallel driver opens a file per sink that
  receives a batch, so the plan's batch count — not the data — was choosing the committed
  layout: two data files where Spark and the unowned route both write one. The rolling writer
  still splits on the target file size, so only the plan-shaped fan-out is gone.
- `mor_commit.rs` — **ICE-SESSION-WRITE-CONF-1 round 1 (2026-09-19):** the merge-on-read
  arms of the identity DELETE and UPDATE (`commit_identity_delete_mor` /
  `commit_identity_update_mor`), split out of `predicate_dml.rs` along its declared seam
  (operation-specific execution) when the round threaded the resolved staging to the
  row-delta commit; the file-size baseline ratchets down with the split.
- `cow_commit.rs` — **ICE-SESSION-WRITE-CONF-1 (2026-09-19):**
  `commit_identity_cow` / `commit_identity_update_cow`, split out of
  `predicate_dml.rs` so the parent stays under its exact size baseline; the COW
  identity commits resolve the session write conf at the commit site
  (comment-free per the owner ban).
- `predicate_dml.rs` — **ICE-SESSION-WRITE-CONF-1 (2026-09-19):** identity
  DELETE / UPDATE resolve the empty-overrides session write (`resolve_empty_session_write`)
  and commit through `cow_commit`, so session snapshot properties and the session
  codec reach the identity path.

**ICE-RESOURCE-BOUND-1 (U-11, 2026-10-26):** `cow_commit.rs` line 64 builds its `WriteConcurrency` from the session (`concurrency_from_ctx(ctx).with_max_concurrent_files(1)`), so the copy-on-write UPDATE and MERGE writers keep the ordered-input bound (PP-01). The bare `UPDATE t SET ...` with no `WHERE` takes the fork's plain path (`plain_identity_needs_fork`), whose sort is charged to the pool and never reaches the PP-01 seam; `UPDATE ... WHERE` takes the RePark-owned identity path and does reach it.

**RP-POSDEL-BATCH-2 (2026-10-28, PR #1203):** `cow_commit.rs` — `commit_identity_update_cow` and `commit_identity_cow` read `position_delete_batch_rows(table.metadata().properties())` as their first fallible step and pass the bound to `register_identity_table`, so a table carrying `0` refuses the copy-on-write identity `DELETE` and `UPDATE` before any scratch table is registered. The fork's copy-on-write path does not read the property; this is a recorded behaviour change. The `DELETE` refusal is door-pinned; the `UPDATE` refusal is measured through the door at the head and not pinned (ledger C-015).

## Pointers

- Up: [`../map.md`](../map.md)
