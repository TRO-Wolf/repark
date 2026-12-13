# Unit ledger — U1 MEM-LAYOUT-1 · memory-catalog default create location `<warehouse>/<ns>/<table>` (Spark dialect)

**Unit:** U1 MEM-LAYOUT-1, work order layout-r1 · **Date:** 2026-09-23 · **Branch:** `fix/mem-catalog-layout` · **Base:** `88b6f59f`
**Model:** Claude Opus 5.5 (claude-opus-5-5) — delegated implementation tier
**Policy:** [AGENTS.md](../../../AGENTS.md). **Path:** STANDARD. **risk_tier: standard.**

**Ruling.** Q-55-7 (ii) (orchestrating session, 2026-09-22; spec
`v1-5-0-remainder-spec-2026-09-23.md` §U1). Q-55-6: a table's own subdirectory is sweepable, the
warehouse root is not.

**Design (orchestrator).** No new `LocationPolicy` variant, and `TempFallbackAllowed` keeps its
meaning. `CatalogRegistry` records a warehouse layout root per catalog entry.
`register_memory_catalog`, which the configured `type=memory|hadoop` path also calls, sets that
root to `memory_warehouse_fallback_root(warehouse)`, the same value the policy carries. The
Spark create resolver applies this precedence: explicit `LOCATION` > namespace `location` /
`location_uri` > recorded layout root → `<root>/<ns…>/<table>` > policy match (the
`repark_ctas` arm is unchanged).

**Not in this step:** the ANSI door (`repark_ansi_ctas`, no measured oracle), `call.rs`,
`view_ddl/`, the Python tests that hard-code `repark_ctas` (a separate follow-up round),
`v<N>.metadata.json` names (a follow-up), `map.md`, `STATUS.md`.

**Retires:** this ledger moves to `../completed/` when the unit's last commit lands.

## Before — U1 MEM-LAYOUT inventory (pasted verbatim from `/tmp/xo-xo-opus60/wo/u1-inventory.md`)

### U1 MEM-LAYOUT inventory (before), 2026-09-23 06:5x — Spark leg sb/out, RePark scoreboard 2026-09-23

| cell | Spark status | Spark location/metadata strings | RePark status | RePark strings |
|---|---|---|---|---|
| D-SHOW-CREATE-PLAIN | ok | <wh>/ns/t_d_show_create_plain | error |  |
| D-SHOW-CREATE | ok | <wh>/ns/t_d_show_create | error |  |
| R-MT-ENTRIES-SCHEMA | ok |  | ok |  |
| V-SHOW-CREATE | ok | <wh>/ns/vw_t_v_show_create | error |  |
| P-ORPHAN-DEFAULT | ok | file:<wh>/hc/ns/t_p_orphan_default/data/orphan-file.parquet | error |  |
| P-ORPHAN-DRY-RUN | ok | file:<wh>/hc/ns/t_p_orphan_dry_run/data/orphan-file.parquet | error |  |
| P-ORPHAN-LOCATION | ok | file:<wh>/hc/ns/t_p_orphan_location/data/orphan-file.parquet | error |  |
| P-ORPHAN-MAX-CONCURRENT | ok | file:<wh>/hc/ns/t_p_orphan_max_concurrent/data/orphan-file.parquet | error |  |
| P-ORPHAN-PREFIX-MODE | ok | file:<wh>/hc/ns/t_p_orphan_prefix_mode/data/orphan-file.parquet | error |  |
| P-ORPHAN-EQUAL-SCHEMES | ok | file:<wh>/hc/ns/t_p_orphan_equal_schemes/data/orphan-file.parquet | error |  |
| P-ORPHAN-PREFIX-LISTING | ok | file:<wh>/hc/ns/t_p_orphan_prefix_listing/data/orphan-file.parquet | error |  |
| P-ORPHAN-STREAM-RESULTS | ok | file:<wh>/hc/ns/t_p_orphan_stream_results/data/orphan-file.parquet | error |  |
| P-ORPHAN-FILE-LIST-VIEW | ok | <wh>/hc/ns/t_p_orphan_file_list_view/data/orphan-file.parquet | error |  |
| P-TABLE-STATS-DEFAULT | ok | <wh>/ns/t_p_table_stats_default/metadata/5403172835552297315-53d9ff31-0b4e-482d-a91e-aafe7921c29e.stats | ok | <wh>/repark_ctas/sc/ns/t_p_table_stats_default/metadata/8001141607003362924-a4f0abb9-b4a2-45cc-b107-7c469a44bcd7.stats |
| P-TABLE-STATS-SNAPSHOT | ok | <wh>/ns/t_p_table_stats_snapshot/metadata/2215583112995696087-bcaea824-9deb-45e4-ae00-dfa58f523ea3.stats | ok | <wh>/repark_ctas/sc/ns/t_p_table_stats_snapshot/metadata/2016010246163229127-2be84d7a-b2d5-4945-839c-2d2bb6be0cb7.stats |
| P-TABLE-STATS-COLUMNS | ok | <wh>/ns/t_p_table_stats_columns/metadata/2596545206281803208-992764a4-af10-496b-ace6-2e057cea4f6c.stats | ok | <wh>/repark_ctas/sc/ns/t_p_table_stats_columns/metadata/3173727125905441564-2685682a-8fde-43da-a652-cdfbc92c5186.stats |
| P-PART-STATS-DEFAULT | ok | <wh>/ns/t_p_part_stats_default/metadata/partition-stats-7853456528967498394-64109cc3-bd7d-4167-b407-cae5b4498254.parquet | ok | <wh>/repark_ctas/sc/ns/t_p_part_stats_default/metadata/partition-stats-5123052776826061068-12c09cdc-d0c5-49bc-bada-eb339a881eed.parquet |
| P-PART-STATS-SNAPSHOT | ok | <wh>/ns/t_p_part_stats_snapshot/metadata/partition-stats-7736687660218246162-20661f5c-c56f-49c8-8544-ae8c1d0b1c36.parquet | ok | <wh>/repark_ctas/sc/ns/t_p_part_stats_snapshot/metadata/partition-stats-1827288786059034678-46408714-95c7-4a81-b699-f860766624eb.parquet |
| P-RTP-DEFAULT | ok | <wh>/hc/ns/t_p_rtp_default/metadata/copy-table-staging-24d1256f-c15f-4fa3-a7c8-4a279fd91158/file-list<br>v4.metadata.json | ok | 00003-1f670d08-d840-4a15-8add-2ce2335fe181.metadata.json<br><wh>/hc/repark_ctas/hc/ns/t_p_rtp_default/metadata/copy-table-staging-18d7e867089a05cf-3457ee/file-list |
| P-RTP-STAGING | ok | <wh>/rtp-staging/t_p_rtp_staging/file-list<br>v4.metadata.json | ok | 00003-821d2ade-b457-4402-a9b9-80fd388047f3.metadata.json<br><wh>/rtp-staging/t_p_rtp_staging/file-list |
| P-RTP-NO-FILE-LIST | ok | v4.metadata.json | ok | 00003-f7dc4501-faa4-494d-9920-fcedf8b6bcec.metadata.json |

## Create paths that reach the location resolver

Every Spark-dialect create path that can reach the `repark_ctas` fallback goes through
`resolve_create_plan_for` (`crates/repark-spark/src/ctas.rs:443`). So every one of them now takes
the new layout.

| Path | Entry | Hop into the resolver | New layout |
|---|---|---|---|
| `CREATE TABLE … AS SELECT` (CTAS) | `crates/repark-spark/src/router.rs:320` → `ctas.rs::execute_ctas` | `ctas.rs:195` `resolve_create_plan` → `ctas.rs:428` | yes |
| `CREATE OR REPLACE TABLE … AS SELECT`, table absent | same, `existed == false` | `ctas.rs:195` | yes |
| `CREATE OR REPLACE` / `REPLACE`, table present | `ctas.rs` `CtasMode::Replace`; `create_table.rs:448` | keeps the existing table location; the resolver is not reached | n/a |
| Column-def `CREATE TABLE` | `crates/repark-spark/src/create_table.rs` | `create_table.rs:492` | yes |
| `df.write.saveAsTable` | `python/repark/src/repark/spark/dataframe/writer_readwriter.py:194` | CTAS SQL text → router → `ctas.rs:195` | yes |
| `df.writeTo(t).create()` / `.createOrReplace()` / `.replace()` | `writer_readwriter.py:870/886/896` | CTAS SQL text → router → `ctas.rs:195` | yes |
| `spark.catalog.createTable` / `createExternalTable` | `python/repark/src/repark/spark/catalog.py:736/761` → `catalog_surface.py:573` | column-def DDL → `create_table.rs:492` | yes |
| Service-managed (S3 Tables) create | `ctas.rs:190`, `create_table.rs:476` | routed before the resolver | n/a |
| ANSI door | `crates/repark-sql/src/create_table.rs:373` (`repark_ansi_ctas`) | own resolver | unchanged (out of scope) |
| `testing_oob_create_table` (`#[doc(hidden)]`, test only) | `crates/repark-core/src/session.rs:~634` | composes its own location | n/a |

## PROPOSITION LEDGER — U1 MEM-LAYOUT-1 — 2026-09-23

The pins below were proven red by the mutations their rows name, then green on the restored tree.
The mutations M-a to M-open and L-wire, L-ns and L-off (at d1f8fa9b), M-root, M-share, M-whole,
M-over and M-reason (layout-r7), and M-anc, M-stop, M-whole-anc, M-ns and M-cat (layout-r8) ran in
logged runs: a harness applies a mutation, runs the named pins, and restores the file byte for byte,
and each run keeps its diff and cargo log. M1 to M9 (C-001 to C-008) are reported from the
layout-r1 worker's hand-back, with no kept log. C-028 has no mutation run behind it (see its row).
Where a row names two mutations together (M-root with M-share, M-whole-anc with M-stop), both were applied
at once. These rows rest on other evidence, as each row states: C-009, C-021 and C-022 on green
runs and the fixture reds they record; C-010 on a code reading; C-011 on the ruling and the rows
it names; C-033 on one-off red calls of `_data_files`; and the C-012 half of C-019, which no
isolated normaliser mutation reds.

| Clause | Proposition (checkable) | Proof obligation | Verdict | Evidence |
|---|---|---|---|---|
| C-001 | `register_memory_catalog` and the configured `spark.sql.catalog.<c>.type=memory` path both keep `TempFallbackAllowed { root = warehouse }`, and both record a warehouse layout root equal to the warehouse. | `crates/repark-core/src/session/tests/session.rs::register_memory_catalog_fallback_root_is_the_warehouse`, `::configured_memory_catalog_fallback_root_is_the_warehouse` | **PROVEN** | M1 (delete the `set_warehouse_layout_root` call in `register_memory_catalog`): both pins FAILED (`0 passed; 2 failed`). Green on the restored tree: `cargo test -p repark-core --lib session` → `171 passed; 0 failed`. |
| C-002 | A memory catalog, a namespace created with no location, and a CTAS `ns.t` put the table at `<wh>/ns/t`, with metadata and data files under it and nothing under `<wh>/repark_ctas`. The same holds for a column-def CREATE and for the rewritten A13 door pin. | `crates/repark-spark/tests/unit/mem_layout.rs::mem_layout_ctas_lands_at_warehouse_namespace_table`, `::mem_layout_column_def_create_lands_at_warehouse_namespace_table`, `crates/repark-spark/tests/unit/ctas.rs::register_memory_catalog_location_less_ctas_lands_under_warehouse` | **PROVEN** | M2 (the resolver call site passes `None` instead of the recorded root): all three FAILED. M1: `mem_layout_ctas_lands…` FAILED. |
| C-003 | An explicit table `LOCATION` wins over the recorded layout root. | `mem_layout.rs::mem_layout_explicit_location_wins` | **PROVEN** | M3 (ignore `custom_location` when a layout root is recorded): FAILED. |
| C-004 | A namespace created with a `location` property wins over the recorded layout root. | `mem_layout.rs::mem_layout_namespace_location_wins` | **PROVEN** | M4 (move the layout-root branch above the namespace-location check): FAILED. |
| C-005 | A multi-level namespace `a.b` nests each level: `<wh>/a/b/t`. | `mem_layout.rs::mem_layout_multi_level_namespace_nests_each_level` | **PROVEN** | M5 (push only the last namespace level): FAILED. |
| C-006 | A `TempFallbackAllowed` entry with NO recorded layout root (`CatalogRegistry::from`) still resolves exactly `<root>/repark_ctas/<cat>/<ns>/<t>`. | `mem_layout.rs::mem_layout_unrecorded_temp_fallback_keeps_repark_ctas_path` | **PROVEN** | M6 (`CatalogRegistry::insert` records a layout root for every entry): FAILED. |
| C-007 | Path-escape identifiers (`..`, `/`) are refused before any path is built, even with a recorded layout root: a table name, a namespace level (top level `..` and `x/y`, and nested `ns.(..)` and `ns.(x/y)`, each created in the registry), and a catalog name (a registry entry named `..` or `x/y`). Each refusal is the complete Plan message, which names the identifier kind (`table`, `namespace`, `catalog`) and the segment. | `mem_layout.rs::mem_layout_refuses_path_escape_identifiers` | **PROVEN** | M7 (move the layout-root branch above the `reject_path_escape_ident` calls): FAILED. Layout-r8: M-ns (drop the namespace loop in `resolve_table_create_location`): FAILED on `mem.[".."].t: expected a Plan refusal, got Ok("<wh>/../t")`. M-cat (drop the catalog check there): FAILED on `got Ok("<wh>/ns/t")`. Under a recorded layout root the catalog name is not a path segment, so the catalog check guards the `repark_ctas` arm, and the pin still reds without it. |
| C-008 | A `file:///…` warehouse gives the same plain local location as the bare path, end to end. A `file:/…` root, normalised by `memory_warehouse_fallback_root`, gives the plain path through the registry → resolver seam. `register_memory_catalog` itself refuses a `file:/…` warehouse as a malformed location. That refusal predates this unit and is unchanged. | `mem_layout.rs::mem_layout_file_uri_warehouse_gives_the_plain_location`, `::mem_layout_single_slash_file_warehouse_root_gives_the_plain_location` | **PROVEN** | M8 (record `PathBuf::from(warehouse)` instead of the normalised root): FAILED. M9 (do not strip `file:`): FAILED. |
| C-009 | The Q-55-6 guard pins stay green. Under `crates/repark-spark/src/call`, the diff against `origin/main` changes only `call/remove_orphan_files.rs` (the C-011 co-tenancy guard: `refuse_scan_over_other_tables` becomes `pub(crate)` and takes the swept `Table`; `refuse_scan_over_foreign_metadata`, `metadata_probe_ancestors`, `foreign_metadata_file` and `foreign_metadata_refusal` are added; and `execute_remove_orphan_files` calls both refusals before a listing or a `file_list_view`), `call/orphan_file_list.rs` (layout-r8: `location_path_start` becomes `pub(super)` so the ancestor walk keeps the scan's spelling; its body is unchanged) and `call/map.md`. `call.rs`, every other `call/` file, `tests/call_orphan.rs`, `view_ddl/` and the ANSI `create_table.rs` are untouched. | `cargo test -p repark-spark --lib call_orphan` | **PROVEN** | `64 passed; 0 failed` at the layout-r8 head. `git diff origin/main...HEAD --stat -- crates/repark-spark/src/call.rs crates/repark-spark/src/call crates/repark-spark/tests/unit/call_orphan.rs crates/repark-spark/src/view_ddl crates/repark-sql/src/create_table.rs` lists `call/map.md`, `call/orphan_file_list.rs` (1 line) and `call/remove_orphan_files.rs` only. |
| C-010 | Every Spark-dialect create path that could reach the `repark_ctas` fallback reaches it only through `resolve_create_plan_for`, so all of them take the new layout. | The table above; grep `resolve_create_plan_for`, `resolve_table_create_location`, `repark_ctas` | **PROVEN** | The resolver has one caller (`ctas.rs:473`). `resolve_create_plan_for` has two (`ctas.rs:428`, `create_table.rs:492`). The Python writer and catalog helpers build SQL text that reaches those two. |
| C-011 | Two memory catalogs registered on the SAME warehouse, both `CREATE TABLE ns.t`, share `<wh>/ns/t`. Ruled 2026-09-23 (orchestrator, `u1-cotenancy-guard.md` with the tick-8 addendum, and layout-r7 for V-001): the layout stays, and under `TempFallbackAllowed` `remove_orphan_files` refuses a scan path that holds another table's files. It has two rules. (a) Before listing and before a `file_list_view`, the `*.metadata.json` files under the scan path at any depth, other than the swept table's current metadata file and its `metadata_log` files, are read in sorted path order until the first that refuses. A different `table-uuid` refuses, and so does an unreadable file. The same uuid does not refuse. (b) In the catalog walk, a scan path that equals or contains another registered table's location refuses, a scan path inside another registered table's location and outside the swept table's own refuses, and so does a scan path inside the swept table's own location when another table's location equals it. (c) Layout-r8 (V-001 r2): after (a), the same filter reads `<A>/metadata/` for each proper ancestor `A` of the normalised scan path in order, from its parent upward, stopping at the first refusal, spelled the way the scan path is spelled (`metadata_probe_ancestors`). A scan path strictly inside the swept table's own location stops at that location, inclusive; that last step is the layout-r7 own-metadata probe, and its message is unchanged. A scan path outside the own location walks to the storage root (`/`, or `s3://bkt/`). A scan path equal to the own location walks nothing. A hit at any other ancestor names that ancestor. In this step only `metadata/` directories are read, never a whole ancestor. `file_io.list` on a missing directory returns an empty list (measured on local storage in the bare, `file:///` and `file:/` spellings, on `/metadata`, and on memory storage), so a missing directory is empty; an unreadable one returns `Err` (measured: `Permission denied`), which fails the call. Rules (a) and (c) need no catalog, so they cover another catalog, another session, or no catalog at all. All three rules compare through `normalize_orphan_scan_path` and component-wise `Path::starts_with`. | `crates/repark-spark/src/call/remove_orphan_files.rs::refuse_scan_over_foreign_metadata`, `::metadata_probe_ancestors`, `::refuse_scan_over_other_tables`; C-012 to C-020, C-023 to C-032, C-034 | **PROVEN** (ruled 2026-09-23; the guard is proven by C-012 to C-020, C-023 to C-032 and C-034) | The pins below. See "Two catalogs, one warehouse". |
| C-012 | Two memory catalogs `m1` and `m2` on one warehouse each create `ns.t` at `<wh>/ns/t` and insert a row. `CALL m1.system.remove_orphan_files(table => 'ns.t')` refuses and names `m2`'s first metadata file in sorted order. The bare path, `file:///` and `file:/` scan locations give the same refusal. The planted orphan and both rows survive. | `crates/repark-spark/tests/unit/call_orphan_cotenancy.rs::call_orphan_cotenancy_two_catalogs_on_one_warehouse_refuse` | **PROVEN** | M-a (the probe returns `Ok` at once): FAILED. |
| C-013 | Two sessions each register catalog `ice` on one warehouse. The same outcome as C-012. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_two_sessions_with_one_catalog_name_refuse` | **PROVEN** | M-a: FAILED. |
| C-014 | `location => '<wh>/ns/b/data'` swept as `ns.a` (`b` in the same catalog, its files aged 10 days) refuses and names `ice.ns.b`. `b`'s live file and row survive. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_location_inside_another_table_refuses` | **PROVEN** | M-b (the inside-another-table comparison is dropped): FAILED. |
| C-015 | A copy of the swept table's own logged metadata file, put in its `data/` dir and aged, is listed and deleted as an orphan. The logged file and the row survive. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_own_history_metadata_copy_is_swept` | **PROVEN** | M-uuid (a same-uuid file refuses): FAILED. |
| C-016 | A stray `metadata/stray.json` that is not table metadata is not probed. It is swept as an orphan. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_stray_non_metadata_file_is_swept` | **PROVEN** | M-filter (probe every listed file): FAILED, along with 34 other `call_orphan` pins. |
| C-017 | A single catalog on the warehouse, `ns.t` at `<wh>/ns/t` with two snapshots: the default sweep lists and deletes the planted orphan, and both rows survive (P-ORPHAN-DEFAULT shape). | `call_orphan_cotenancy.rs::call_orphan_cotenancy_single_catalog_default_sweep_deletes_the_orphan` | **PROVEN** | M-naive (every `*.metadata.json` under the scan refuses, own files included): FAILED, along with 32 other `call_orphan` pins. |
| C-018 | Nested namespace `a.t` holds `x` at `<wh>/a/t/x`, and `a.y` sits at `<wh>/a/y`. Scan `<wh>/a/t/x/data` passes all three guards, both with no table `a.t` and after a table `a.t` is created at `<wh>/a/t`. A `CALL` cannot name `a.t.x` (`resolve_table_ident` takes one namespace level), so this pin calls the guards directly. Through `CALL`, a table `o.x` with `LOCATION '<wh>/a/t/x'` inside table `a.t` sweeps its own `data` dir. The host table's live file and both tables' rows survive. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_nested_namespace_table_data_dir_passes_the_guards`, `::call_orphan_cotenancy_table_located_inside_another_table_sweeps_its_data_dir` | **PROVEN** | M-unless (the own-location exception is dropped): both FAILED. |
| C-019 | The `file:///` and `file:/` spellings of the scan location give the bare path's verdict for C-012, C-014, C-023, C-024 and C-025. | the spellings loops in C-012, C-013, C-014, C-023, C-024 and C-025 | **PROVEN** | M-norm (the catalog walk compares the raw scan string): C-014 FAILED, and so did #807's `call_remove_orphan_files_refuses_a_location_holding_another_table`. The C-012 half has no single normaliser mutation that reds it. The probe lists through the fork's local storage, which strips `file:` itself, and it compares only listed plain paths. |
| C-020 | Fail closed: an unreadable `00009-broken.metadata.json` under the scan path refuses and names the file. The complete Plan message is pinned with `assert_eq!`, including the parser reason measured once (`DataInvalid => Failed to parse json string, source: key must be a string at line 1 column 3`). The file is not deleted, and the row survives. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_unreadable_metadata_file_refuses` | **PROVEN** | M-open (an unreadable file is skipped): FAILED. M-a: FAILED. M-reason (layout-r7: the message prints `(unreadable)` for `({reason})`, which the old prefix and suffix checks let through): FAILED. |
| C-021 | Facade: a memory table sits at `<wh>/ns/events`. The default sweep lists and deletes the 10-day orphan and keeps the 1-day one, and the table reads `[1]`. A `location` at the warehouse and at `<wh>/repark_ctas` still refuses with the unchanged shared-root text. | `python/repark/tests/iceberg/test_maintenance_call.py::test_remove_orphan_files_sweeps_a_memory_table_but_never_the_shared_root` | **PROVEN** | `15 passed` on a fresh `make develop`. The old name, with the `repark_ctas/mem/ns/events` path, failed on this branch (brief). |
| C-022 | The Q-55-6 pins stay green. After the rebase, #807's scope fixture (`call_orphan_scope.rs::ctas` and two `namespace_dir` lines) still built `repark_ctas/ice/ns/<t>` paths, and 20 `call_orphan` pins went red. Those paths moved to `<wh>/ns/<t>`. Against `origin/main`, the changed and added assertions are these. `call_orphan_scope.rs::ctas`: `assert!(table_dir.join("metadata").is_dir(), …)` keeps its condition on the moved path, and its message changes from `…places {table} under the shared fallback root` to `…places {table} at <warehouse>/ns/{table}`. `namespace_dir` in `call_remove_orphan_files_refuses_a_location_holding_another_table` and `…_of_another_namespace` is a fixture path, and no assertion there changed. `python/repark/tests/writes/test_a13_ctas_fallback.py::test_location_less_ctas_writes_under_the_warehouse`: the `.exists()` assertion moves from `_fallback_table_dir(tmp_path, …)` to `_table_dir(tmp_path, namespace, table)`. The new `assert not _shared_fallback_dir(tmp_path, …).exists()` is added. The process-temp `assert not shared.exists()` is unchanged apart from the helper's new name. `::test_two_warehouses_do_not_share_a_location_less_table`: the two `.exists()` assertions and the `samefile` assertion move to `_table_dir(warehouse_x, "ns", "events")`. Two `assert not _shared_fallback_dir(warehouse_x, "mem", "ns", "events").exists()` are added. | `cargo test -p repark-spark --lib call_orphan`; `git diff origin/main...HEAD -- crates/repark-spark/tests/unit/call_orphan_scope.rs python/repark/tests/writes/test_a13_ctas_fallback.py` | **PROVEN** | Before the fixture change: `22 passed; 20 failed`. After it: `42 passed`. With the guard and new pins: `51 passed; 0 failed`. At the layout-r7 head: `57 passed; 0 failed`. At the layout-r8 head: `64 passed; 0 failed`. The layout-r8 sweep of every removed `assert` line in `git diff origin/main...HEAD` found one weakened check outside this clause's two files, the `test_profiles1_table_properties.py` helper, restored by C-033. |
| C-023 | V-001 (layout-r7). Two memory catalogs `m1` and `m2` share `<wh>/ns/t` as in C-012. `CALL m1.system.remove_orphan_files(table => 'ns.t', location => '<wh>/ns/t/data')` refuses in the bare, `file:///` and `file:/` spellings, and so does the same call with `file_list_view => 'v'`. The complete Plan message says the path lies inside the swept table's own location `<wh>/ns/t`, whose metadata directory holds `m2`'s first metadata file in sorted order, and names both uuids. The planted aged orphan and every file under `<wh>/ns/t` survive, so both tables' data and metadata files are still there, and the ids stay `[1]` and `[2]`. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_two_catalogs_data_dir_scan_refuses` | **PROVEN** | M-root (the `<own location>/metadata/` probe returns `Ok` at once): FAILED. M-root with M-share: FAILED on `the CALL must refuse: ()`, so the unguarded sweep ran. That is the P1. |
| C-024 | Two sessions each register catalog `ice` on one warehouse. The same outcome as C-023. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_two_sessions_data_dir_scan_refuses` | **PROVEN** | M-root: FAILED. M-root with M-share: FAILED on `the CALL must refuse: ()`. |
| C-025 | One catalog: `ice.ns.t` at `<wh>/ns/t`, then `CREATE TABLE ice.o.t (id INT) LOCATION '<wh>/ns/t'` and an insert. Both statements succeed through the public SQL path (measured in layout-r7). Sweeping `ns.t` with the `data/` scan in all three spellings and through `file_list_view` refuses and names `ice.o.t`, which shares the swept table's own location. Sweeping `o.t` refuses the same way and names `ice.ns.t`. Every file under `<wh>/ns/t` survives, and the ids stay `[1]` and `[2]`. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_same_catalog_shared_location_data_dir_scan_refuses` | **PROVEN** | M-share (the equal-location clause in `refuse_scan_over_other_tables` is dropped): FAILED, because the root probe's message answers instead. M-root with M-share: FAILED on `the CALL must refuse: ()`. |
| C-026 | Near miss (Q-55-6): a lone memory table `ns.t` with `location => '<wh>/ns/t/data'` lists and deletes the aged orphan, and the row survives. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_lone_table_data_dir_scan_deletes_the_orphan` | **PROVEN** | M-over (every scan strictly inside the own location refuses): FAILED, with 7 other `call_orphan` pins, among them C-018's two, C-027, C-023's, C-024's, `call_orphan_scope.rs::call_remove_orphan_files_listing_path_resolves_an_aliased_location` and `call_orphan.rs::call_remove_orphan_files_reads_location_positionally`. |
| C-027 | Near miss: host table `a.t` at `<wh>/a/t` and `o.x` with `LOCATION '<wh>/a/t/x'`. Sweeping `a.t` with `location => '<wh>/a/t/data'` lists and deletes only the planted orphan. The nested table's files and both rows survive. So the root probe reads `<own location>/metadata/`, not the whole own location. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_host_table_data_dir_scan_ignores_a_table_nested_in_its_root` | **PROVEN** | M-whole (the root probe lists the whole own location): FAILED. M-over: FAILED. |
| C-028 | Class sweep: `refuse_shared_temp_fallback_location` refuses a scan path that equals or contains `<root>/repark_ctas` or `<root>/repark_ansi_ctas`. A path strictly inside the fallback root, such as one table's own `data/`, passes this guard by design and is left to the two co-tenancy refusals. | `call_orphan_cotenancy.rs::call_orphan_cotenancy_fallback_root_guard_passes_a_table_dir_inside_the_root` | **PROVEN** | The pin passes at the current head (`cargo test -p repark-spark --lib call_orphan`). No logged mutation run covers this clause: the layout-r7 worker reported M-fallback-inside (the guard also refuses a path inside the fallback root) as failing this pin, and the orchestrator's logged layout-r7 mutation run did not repeat it. |
| C-029 | V-001 r2 (layout-r8). Two memory catalogs on one warehouse: `m1.ns.a` at `<wh>/ns/a` and `m2.ns.b` at `<wh>/ns/b`, one row each, both trees aged 10 days, and an aged orphan in `<wh>/ns/b/data` and another in `<wh>/ns/b/data/sub`. `CALL m1.system.remove_orphan_files(table => 'ns.a', location => …)` with `<wh>/ns/b/data` and with `<wh>/ns/b/data/sub`, each in the bare, `file:///` and `file:/` spellings, and the `<wh>/ns/b/data` call with `file_list_view => 'v'`, refuse. The complete Plan message says the path lies inside `<wh>/ns/b` (in the scan's spelling), whose metadata directory holds `m2`'s first metadata file in sorted order, and names both uuids. Every file under `<wh>/ns/b` survives, and the ids stay `[1]` and `[2]`. | `crates/repark-spark/tests/unit/call_orphan_ancestor.rs::call_orphan_ancestor_two_catalogs_sibling_data_dir_scan_refuses` | **PROVEN** | M-anc (the walk keeps only the own-location step, the layout-r7 behaviour): FAILED on `the CALL must refuse: ()`, so the unguarded sweep ran. That is the P1. |
| C-030 | Two sessions each register catalog `ice` on one warehouse, the first creates `ns.a` and the second `ns.b`. The same outcome as C-029. | `call_orphan_ancestor.rs::call_orphan_ancestor_two_sessions_sibling_data_dir_scan_refuses` | **PROVEN** | M-anc: FAILED on `the CALL must refuse: ()`. |
| C-031 | `metadata_probe_ancestors(scan, own)` gives `/w/ns/b/data`, `/w/ns/b`, `/w/ns`, `/w`, `/` for `/w/ns/b/data/x` outside own `/w/ns/a`; `s3://bkt/w/ns/b`, `s3://bkt/w/ns`, `s3://bkt/w`, `s3://bkt/` for `s3://bkt/w/ns/b/data`; keeps the `file:///` and `file:/` spellings up to `file:///` and `file:/`; resolves `/w/ns/a/../b/data/` lexically; stops at the own location, inclusive, for `/w/ns/a/data/x`, `file:///w/ns/a/data` and `s3://bkt/w/a/data`; and gives nothing when the scan equals the own location in another spelling. | `call_orphan_ancestor.rs::call_orphan_ancestor_enumeration_walks_to_the_storage_root_or_the_own_location` | **PROVEN** | M-stop (the walk does not stop at the own location): FAILED, along with C-018's two pins. |
| C-032 | Near misses. With `m1.ns.a` and `m2.ns.b` as in C-029, a scan of `m1.ns.a`'s own `<wh>/ns/a/data`, and a scan of `<wh>/scratch/x` that no table lies above, pass `refuse_scan_over_foreign_metadata` in all three spellings. A bare-path `CALL m1.system.remove_orphan_files(table => 'ns.a', location => …)` then lists and deletes the aged file. Every file under `<wh>/ns/b` survives, and the ids stay `[1]` and `[2]`. C-018 (a table located inside another table sweeps its own `data/`), C-026 and C-027 stay green. | `call_orphan_ancestor.rs::call_orphan_ancestor_own_data_dir_scan_beside_another_catalog_deletes_the_orphan`, `::call_orphan_ancestor_scan_with_no_table_above_it_is_swept` | **PROVEN** | M-whole-anc (the walk lists each whole ancestor, not its `metadata/`): the scratch pin FAILED, and so did C-027. M-whole-anc with M-stop: the own-`data/` pin FAILED, with 8 other `call_orphan` pins. A `file://` location lists nothing on the fork's local listing (ORPHAN-3 row, unchanged), so the `CALL` runs on the bare path only. |
| C-033 | V-002 (layout-r8). `python/repark/tests/writes/test_profiles1_table_properties.py::_data_files` reads `<wh>/ns/<table>`, asserts that it is the only directory of that name anywhere under the warehouse, and asserts that `<wh>/repark_ctas` does not exist. That is at least as strong as the old `assert len(roots) == 1` over `repark_ctas/mem/ns`. | `test_profiles1_table_properties.py::test_bogus_distribution_mode_refuses_at_write`, `::test_target_file_size_applies_at_table` | **PROVEN** | `2 passed`. A one-off call of `_data_files` on a warehouse with a second directory named `t` at `x/t`, at `repark_ctas/mem/ns/t`, or at `ns/t/data/t` raised `AssertionError` each time; the clean layout passed. |
| C-034 | Class A sweep (layout-r8): a scan path inside a table nested in the swept table's own location. Host `a.t` at `<wh>/a/t` and `o.x` created with `LOCATION '<wh>/a/t/x'`, one row each, all files aged 10 days, an aged orphan in `<wh>/a/t/x/data`. Sweeping `a.t` with `<wh>/a/t/x/data` in all three spellings refuses with the complete ancestor message naming `<wh>/a/t/x` (in the scan's spelling) and `o.x`'s first metadata file. Sweeping `a.t` with `<wh>/a/t/x` refuses too: in one catalog with the catalog walk's "holds table `ice.o.x`" message, and with `o.x` in a second catalog `m2` with rule (a)'s "holds `<file>`" message. Every file under `<wh>/a/t/x` survives, and the ids stay `[1]` and `[2]`. Before layout-r8 the `data/` scan passed every guard even in one catalog: the catalog walk skips a scan inside the own location unless the other table's location equals the own, and neither the scan path nor `<own>/metadata/` holds `o.x`'s metadata. | `call_orphan_ancestor.rs::call_orphan_ancestor_same_catalog_scan_of_a_table_nested_in_the_own_location_refuses`, `::call_orphan_ancestor_other_catalog_scan_of_a_table_nested_in_the_own_location_refuses` | **PROVEN** | M-anc: both FAILED on `the CALL must refuse: ()`, so the unguarded sweep ran. |

## Coverage attestation

```text
COVERAGE_ATTESTATION:
  pr_unit: u1-mem-layout-1
  complete: true
  categories:
    - id: AT-1
      status: ATTACKED
      evidence: The Q-55-7 layout and both C-011 guard rules have pins.
      artifacts: [crates/repark-spark/tests/unit/mem_layout.rs, crates/repark-spark/tests/unit/call_orphan_cotenancy.rs, crates/repark-core/src/session/tests/session.rs]
    - id: AT-2
      status: ATTACKED
      evidence: Pins cover explicit and namespace locations, nested namespaces, path escapes, URI spellings, own-history metadata, stray JSON, and nested namespace scans.
      artifacts: [C-003..C-008, C-015, C-016, C-018, C-019]
    - id: AT-3
      status: ATTACKED
      evidence: C-020 refuses unreadable metadata, and each refusal row (C-012 to C-014, C-020, C-023 to C-025, C-029, C-030, C-034) states which files and rows survive the refused call.
      artifacts: [C-012..C-014, C-020]
    - id: AT-4
      status: ATTACKED
      evidence: C-012, C-013, C-023, C-024, C-029 and C-030 cover two catalogs and two sessions on one warehouse, sharing one table directory or holding sibling ones.
      artifacts: [C-012, C-013, C-023, C-024, C-029, C-030]
    - id: AT-5
      status: ATTACKED
      evidence: C-007 refuses traversal before path construction; C-012 and C-014 keep the sweep within table files.
      artifacts: [C-007, C-012, C-014]
    - id: AT-6
      status: ATTACKED
      evidence: The unrecorded TempFallbackAllowed fallback stays byte-identical, and Q-55-6 pins stay green.
      artifacts: [mem_layout_unrecorded_temp_fallback_keeps_repark_ctas_path, cargo test -p repark-spark --lib call_orphan]
    - id: AT-7
      status: N/A
      justification: No unbounded resource claim. Per CALL the probe lists the scan path at most once, then the `metadata/` directory of the ancestors `metadata_probe_ancestors` returns (at most the path depth) up to the first refusal, filters every listed entry by name, data files included, and reads each unlogged *.metadata.json it keeps until the first foreign one; a file reached both from the scan path and from an ancestor probe can be read twice.
    - id: AT-8
      status: ATTACKED
      evidence: Cargo.toml, Cargo.lock, and the fork are untouched; resolve_create_plan_for has two callers.
      artifacts: [crates/repark-spark/src/ctas.rs]
    - id: AT-9
      status: ATTACKED
      evidence: C-012 and C-020 name the foreign metadata file; C-014 names the other table.
      artifacts: [C-012, C-014, C-020]
    - id: AT-10
      status: ATTACKED
      evidence: At d1f8fa9b, M-a 3, M-b 1, M-uuid 1, M-filter 35, M-naive 33, M-unless 2, M-norm 2, M-open 1, L-wire 3, L-ns 5, and L-off 5 pins failed. At layout-r7, M-root 2, M-share 1, M-root with M-share 3, M-whole 1, M-over 8, and M-reason 1 pins failed; the layout-r7 worker also reported M-fallback-inside, which the logged run did not repeat (C-028). At layout-r8, M-anc 4, M-stop 3, M-whole-anc 2, M-whole-anc with M-stop 9, M-ns 1, and M-cat 1 pins failed.
      artifacts: [crates/repark-spark/tests/unit/call_orphan_cotenancy.rs, crates/repark-spark/tests/unit/mem_layout.rs]
```

## Two catalogs, one warehouse (measured 2026-09-23; guarded, C-011)

Ruled the same day: the shared directory stays, and `remove_orphan_files` refuses to sweep it
(C-011 to C-020). The measurement below is unchanged.

Scratch test, same session: `register_memory_catalog("m1", wh)` and `register_memory_catalog("m2", wh)`,
then `CREATE NAMESPACE`, `CREATE TABLE <c>.ns.t (id INT)`, and `INSERT … VALUES (<n>)` on each.

- Both creates succeed. Both inserts succeed.
- Both tables report `location = <wh>/ns/t`, so they share one directory. `ns/t/data/` holds two
  parquet files, and `ns/t/metadata/` holds two `00000-<uuid>` and two `00001-<uuid>` metadata
  files, plus two manifests and two snapshot lists. The UUID-named metadata files do not collide.
- Each catalog reads back only its own row (`rows=1` each). Neither catalog sees the other's table.
- Two sessions that each register catalog `ice` on the same warehouse show the same result.
- Before this unit, two catalogs with different names on one warehouse had separate trees
  (`repark_ctas/m1/…`, `repark_ctas/m2/…`). Two sessions with the same catalog name already shared
  `repark_ctas/ice/ns/t`.
- Inferred, not measured (the 24-hour floor stops a fresh run): `remove_orphan_files` on `m1.ns.t`
  now clears the `repark_ctas` refusal, because the table is no longer under it. The sweep would
  list `<wh>/ns/t` and treat `m2`'s live files (older than the cutoff) as orphans. Before this unit,
  that sweep listed `repark_ctas/m1/ns/t` only, and `m2`'s table sat in `repark_ctas/m2/ns/t`.

## Gates

- `cargo test -p repark-core --lib session` → `171 passed; 0 failed`
- `cargo test -p repark-spark --lib ctas` → `83 passed; 0 failed; 1 ignored`
- `cargo test -p repark-spark --lib call_orphan` → `14 passed; 0 failed`
- `cargo test -p repark-spark --lib mem_layout` → `9 passed; 0 failed`
- `cargo clippy -p repark-core -p repark-spark --all-targets -- -D warnings -A clippy::disallowed_methods`
  (the `make rust-clippy` form) → exit 0. `cargo clippy -p repark-core -p repark-spark --lib --bins -- -D warnings`
  (the panic-ban form) → exit 0.
- `scripts/check_rust_file_size.sh` → clean. `tests/ctas.rs`'s baseline ratchets from 1361 to 1357.

Layout-r4 (co-tenancy guard), 2026-09-23:

- `cargo test -p repark-spark --lib call_orphan` → `51 passed; 0 failed`
- `cargo test -p repark-spark --lib call_orphan_cotenancy` → `9 passed; 0 failed`
- `cargo test -p repark-spark --lib ctas` → `83 passed; 0 failed; 1 ignored`
- `cargo test -p repark-core --lib session` → `171 passed; 0 failed`
- `cargo test -p repark-spark --lib mem_layout` → `9 passed; 0 failed`
- `cargo clippy -p repark-core -p repark-spark --all-targets -- -D warnings -A clippy::disallowed_methods`
  → exit 0. `cargo clippy -p repark-core -p repark-spark --lib --bins -- -D warnings` → exit 0.
  Without `-A clippy::disallowed_methods`, `--all-targets` exits 101. The errors are 1481 test-code
  `unwrap`/`expect` uses across the two crates' test targets, and none is in
  `call/remove_orphan_files.rs`.
- `python -m pytest python/repark/tests/iceberg/test_maintenance_call.py -q` → `15 passed`

Layout-r7 (V-001 to V-003), 2026-09-23:

- `cargo test -p repark-spark --lib call_orphan` → `57 passed; 0 failed`
- `cargo test -p repark-spark --lib mem_layout` → `9 passed; 0 failed`
- `python3 scripts/check_rust_file_size.py` → clean. `pytest python/repark-parity/tests/test_cap_1_source_file_line_cap.py` → `23 passed`. The Python cap row for `tests/ctas.rs` moves from 1361 to 1357 to match the Rust gate.

Layout-r8 (V-001 to V-005 of critic r2), 2026-09-23:

- `cargo test -p repark-spark --lib call_orphan` → `64 passed; 0 failed`
- `cargo test -p repark-spark --lib mem_layout` → `9 passed; 0 failed`
- `pytest python/repark/tests/writes/test_profiles1_table_properties.py python/repark-parity/tests/test_cap_1_source_file_line_cap.py` → green (tails in the round's hand-back)
- Mutation table: `/tmp/xo-xo-opus60/wo/mutr8/results.md`, with each mutation's diff and log beside it.
