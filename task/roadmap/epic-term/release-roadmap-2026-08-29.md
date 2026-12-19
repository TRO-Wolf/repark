# Release roadmap — v0.6 through 3.0

For delivery order and milestone exits see [ROADMAP.md](../../../ROADMAP.md).
This document preserves the version commitments. [STATUS.md](../../../STATUS.md) names the active work.

**Set 2026-08-29 · the owner's ruling is the merge of the change that added this file.**
**Retires:** a release section leaves for [../mid-term/](../mid-term/map.md) when an intake
evaluates it into units (this bin holds direction, not unit lists); a section retires when its
tag ships. The v1.0 section is a pointer — the v1.0 definition's single home stays
[v1-0-iceberg-v3-northstar.md](v1-0-iceberg-v3-northstar.md).

**The ruling.** The three major versions are three promises: **1.0 the format promise** (Iceberg
v3 correct end to end), **2.0 the API promise** (frozen native door, semver, a server any driver
can reach), **3.0 the trust promise** (a server safe to expose to people and systems you do not
fully trust). The SQL door is the primary interface: every configured source — Iceberg catalog,
database, remote engine — is one name in one namespace, and `repark.sql()` queries across them
with no per-source function. [PROJECT.md](../../../PROJECT.md) states intent and points here;
[STATUS.md](../../../STATUS.md) stays the home of current state.

Current shipped release when set: **v0.5.0** (2026-08-20). Shipped as of 2026-09-04: **v1.0.1** — [STATUS.md](../../../STATUS.md) Release state.

**Numbering convention.** Each heading is a release tag. Inside the 1.x and 2.x sections the
item number is the minor version (`1.x` item 3 = **v1.3**). Order within a section is
priority order, not strict dependency order; dependencies are called out where they exist.

## Release lines, one outcome each

**Set 2026-11-09; the merge of the change that added this section is the ruling.** This table is
the one statement of what each release line is for. [PROJECT.md](../../../PROJECT.md) points here
and does not restate it. The sections below carry agreed scope and never a second outcome. Which
line is active and what has shipped is state, and state lives in
[STATUS.md](../../../STATUS.md).

| Line | The one outcome | Source | Acceptance lives in |
|---|---|---|---|
| **1.0** | Production-grade Iceberg format-v3 | owner, 2026-08-23 | [v1-0-iceberg-v3-northstar.md](v1-0-iceberg-v3-northstar.md) |
| **1.1 to 1.4** | Example documentation, the torture suite, Never-OOM truth, the maintenance minor | renumbered 2026-09-03; 1.4 re-themed 2026-09-10 | shipped; the sections below and STATUS.md |
| **1.5** | One-to-one Spark–Iceberg parity on the Spark door | PROJECT.md, moved here 2026-11-09 | [ice-parity-inventory-2026-09-19.md](../mid-term/ice-parity-inventory-2026-09-19.md) |
| **1.6** | Postgres connectivity (`repark-connect`) as a chartered seam; no Trino connector | PROJECT.md, moved here 2026-11-09 | card 1.6 of [roadmap-design-plan-2026-08-29.md](roadmap-design-plan-2026-08-29.md); the read bar is on [C-3](../../wo/c-3-partitioned-reads.md) |
| **1.7** | Micro-batch CDC from bronze to silver, with durability, recovery and replay guarantees | PROJECT.md, moved here 2026-11-09 | [cdc-microbatch-north-star-2026-10-05.md](cdc-microbatch-north-star-2026-10-05.md) |
| **1.8** | The inference readers (smart CSV, Excel, JSON) as their own crate, `repark-io` | PROJECT.md, moved here 2026-11-09 | chartered at intake; [crate-layout-1-8-2026-10-01.md](crate-layout-1-8-2026-10-01.md) is the means, not the outcome |
| **1.9** | One-to-one functions, expressions and transformations parity with Polars on the native DataFrame door | the 1.9 row below | chartered at intake; the Polars leg of the cross-engine function matrix is the proof (R-2) |
| **1.10** | Trino integration | the 1.10 row below | chartered at intake; includes the federated statement the row names |
| **1.11** | Full dbt support (`dbt-repark`) | the 1.11 row below | chartered at intake |
| **1.12** | The Spark Connect server, on the server core | the 1.12 row below | chartered at intake |
| **1.13** | Multi-writer Iceberg | the 1.13 row below | chartered at intake |
| **after 1.12, not numbered** | Distributed single-query execution behind the `ExecutionBackend` seam | PROJECT.md "Distributed posture", 2026-11-08 | the sketch unit `DISTRIBUTED-SKETCH-1` chooses the substrate |
| **2.0** | The Arrow Flight SQL endpoint and the stable public API, one tag | R-1, 2026-08-29 | the 2.x section below |
| **2.1 to 2.9** | one item each | the 2.x table below | the 2.x table below |
| **3.0** | The trust promise | 2026-08-29 | the acceptance sentence of the 3.0 section below |

Where an outcome above and the scope row below it do not say the same thing, the difference is
listed under [Open rulings](#open-rulings) with a default.

---

## Pre-1.0 — close the gaps that would otherwise float

**Ruling 2026-09-03:** the owner cut v1.0.0 at the north-star gate ahead of the 0.x ladder.
v0.7 → 1.1, v0.8 → 1.2, v0.9 → 1.3, v0.10 → 1.4; former 1.1–1.9 become 1.5–1.13.
Each moved heading notes `(was v0.N)` or `(was 1.N)`.

### v0.6 — Iceberg DML remainder (Track B)

Everything a "production-grade Iceberg" claim needs that is not format-v3 work:

| Unit | Scope | Status |
|---|---|---|
| DML-A | `MERGE … WHEN NOT MATCHED BY SOURCE` (COW + MOR; reuse cardinality / store-assignment gates) | can start now |
| DML-B | `INSERT OVERWRITE … PARTITION (…)` static + dynamic, `writeTo().overwritePartitions()` | **unblocked — see below** |
| DML-C | `TRUNCATE` as a first-class statement (today: empty-overwrite substitute) | can start now |
| REF | branch / tag operations + write-audit-publish (WAP) | needs fork F-6 (branch commit target) |
| MAINT | `rewrite_data_files` `where` / `sort_order` / strategy | can start now |

**DML-B correction (2026-08-29, verified).** The intake said DML-B was blocked on fork handoff
F-5. That premise is stale: F-5 landed as fork PR #217 (`798a0c8ce`, 2026-08-23) and is an
ancestor of the engine's current pin `ce92a7bf` (`Cargo.toml:145`). The "static path" half of
the ask was void — Java routes static `PARTITION (k=v)` through `OverwriteFiles.overwriteByRowFilter`,
not `ReplacePartitions`. Build recipe is Spark's own:

- static `PARTITION (k=v, …)` → `Transaction::overwrite_files().overwrite_by_row_filter(k=v AND …)`
  plus `validate_added_files_match_overwrite_filter`
- dynamic / `overwritePartitions()` → `Transaction::replace_partitions()` with `add_file`
- engine guards "empty input dynamic overwrite" itself (Spark does this engine-side)
- acceptance pins `empty_insert_overwrite_partition_refuses_full_wipe` and
  `…_nonempty_refuses_whole_table_replace` flip against the current pin; no repin needed

Doc corrections, filed with this roadmap: the DML-B row in
[../mid-term/roadmap-intake-2026-08-23.md](../mid-term/roadmap-intake-2026-08-23.md), and the
F-5 Ask plus the closing ownership list in
[../mid-term/iceberg-rust-handoff-2026-08-23.md](../mid-term/iceberg-rust-handoff-2026-08-23.md)
(F-5 → "answered #217").

Fork housekeeping surfaced by the same report (not a 0.6 gate): fork QC #242 never reached fork
`main` — needs its own PR from `parity/unit3-partition-key-status`; stale remote
`parity/h7-p1-r114-dml-prune` is safe to delete; the R104 multi-spec interop leg is optional.

## v1.0 — Production-grade Iceberg format-v3 (the north star)

Owner ruling 2026-08-23; charter and acceptance gate in
`task/roadmap/epic-term/v1-0-iceberg-v3-northstar.md`. Deletion vectors, row lineage, the v3
types, both AWS catalogs live. The remaining 1.1–1.4 items (was v0.7–v0.10) run in parallel
with later 1.x work; they are simply what tags next.

## 1.x — parity, connectors, and the first server

### v1.1 — Full example documentation (was v0.7)

Two deliverables, not one:

1. **Backfill** — an executable worked example for every public name that exists at v1.1:
   every `F.*` function, every DataFrame method, every TA kernel, every reader/writer.
   Ships as repo artifacts and runnable notebooks.
2. **The drift gate** — CI fails when a public name has no executable example.

The gate is what keeps 1.1 from rotting: v1.7–v1.9 triple the public surface, and each of
those releases ships its own examples as part of its done gate rather than re-doing 0.7.

**Additions (proposed 2026-08-31; the ruling is this change's merge).**

- **SQL-door examples.** This file names the SQL door the primary interface, yet the backfill
  list above enumerates only the Python surface. Add an example family for the SQL door: one
  runnable example per statement family and per `CALL system.*` procedure, roster hand-curated
  from the parity registry's §2 taxonomy — introspection cannot enumerate SQL statements, so
  the roster is a checked-in list held by the same drift gate.
- **Notebooks are generated, not written.** The notebook deliverable ships as a mechanical
  conversion of the example scripts, with a lockstep check; a notebook that can drift from its
  script would re-create the rot the gate exists to prevent.
- **FNP-15/16 landed 2026-08-30 (#271), inside the v1.1 window as required**: all 62
  declared-absent `F.*` names are exported and refuse loudly with registry §9 reasons
  (archived ledger `2026-08-30-fnp-15-16-ledger.md`), so "every public name" already means
  the intended surface. The remaining facade gap against live PySpark is a different
  cohort (~70 names: json, time/numeric, collate, aes/mask, bitmap aggs, window/stack
  families — FNP-9…14 territory, several deliberately deferred); registering those is
  post-v1.1 campaign work, not this window's.
- **The class surfaces are in** (owner ruling, 2026-08-31). "Every public name" includes
  `Column`, `Window` / `WindowSpec`, `Catalog`, `types`, `Row`, `ml`, and the other class
  surfaces the EX-0 inventory measured but excluded — roughly 120 further names. The
  inventory widens in a follow-up unit after EX-0 merges and before the backfill roster
  freezes, so per-family counts include them from the start.

### v1.2 — Torture-test dataset suite (was v0.8)

Every dataset ≥ 1M rows; generators checked in, data never committed as blobs.

- Nested reading + `dynamicFlatten`: deep struct/list nesting, mixed element types, lists of
  structs, capitalized field names, null-typed lists — the measurement bed for v1.6.
- Schema-inference conflict battery: type shifts mid-file (int32 → int64 at row 500k,
  string-vs-float halves, bool-looking ints, date-looking strings, …).
- Extreme types: high-precision decimals, UUIDs, paragraph-length strings, embedded HTML.
- smartCsv expansion: header normalization, blank cells, currency/decimal widths, bool spellings.
- **Opt-in secrets flagging** — the fixture (credential-shaped column names carrying fake
  plaintext) *and* the mechanism: disabled by default, one bool conf enables read-time
  flagging/refusal. This is about **data columns**; secrets in *configuration* are v1.4.

**Additions (proposed 2026-08-31; the ruling is this change's merge).**

- **Temporal-extremes family.** None of the five existing dataset families carries a temporal
  or interval class. The FNP-7 measured edges become a reusable battery: Duration values at
  the ±i64-microsecond bound (whole-day edge 106751991), MonthDayNano mixed and zero-unit
  shapes (the BL-14 class), `DATE` ± interval promotion boundaries, epoch extremes.
- **Aggregate-overflow decimals.** `decimal(38)` sums and averages that overflow at the
  aggregate boundary (the `try_avg` class beside BL-13) — a different claim from
  extreme-types' storage-side decimals, which all fit their declared width.
- **v3-DV-at-scale family.** Many-file format-v3 tables carrying live Puffin deletion
  vectors — the bed V3-5's true result counts and the v1.0 `10^7 x 50` gate reuse; today's
  DV fixtures are dozens of rows. Constraint stated up front: live DVs are Spark-written, so
  generation needs the local live oracle — CI keeps a small pre-generated fixture and the
  ≥1M tier generates only where Spark exists.

### v1.3 — Never-OOM truth (was v0.9)

The spill-coverage spike PROJECT.md still marks "pending". Output is a spill-coverage matrix
(which operators spill, which do not, how each fails past the pool), including the W-3 window
row. Lands before v1.6 so the window perf work starts from measured facts. No product change
beyond documentation and pins.

### v1.4 — `repark.toml`: one configuration file (was v0.10)

**Re-themed 2026-09-10 (owner ruling).** The loader shipped ahead of its tag (CFG-1, #440–#455) and
CFG-2 named sources moved to 1.5, so **v1.4 is the maintenance-policy tag:** roadmap 2.1's
`[<profile>.maintenance]` + `CALL run_maintenance()` (MAINT-POLICY-1) as the file's first real consumer,
with AP-1 `plan_partitioning()` alongside. The design text below stays as the record of the loader.


Split out of v0.8 on 2026-08-29 (now v1.2). It is product surface with precedence rules, and a dependency
of v1.6 (database connections; 1.10 until 2026-09-13) and v1.12 (dbt targets; 1.11 until 2026-09-13), so the schema wants to be right early.
Modeled loosely on `.pyiceberg.yaml`, but TOML with environment profiles.

**Design decisions (agreed 2026-08-29).**

| Topic | Decision |
|---|---|
| Owner | The loader lives in **Rust** (`serde` + `toml`), per ADR-0004 everything-through-Session, so the v1.13 Spark Connect server (1.12 until 2026-09-13) and v2.0 Flight SQL get it without Python. **Pydantic v2** models are the Python-facing validation / typed accessor — the same Rust-source / Python-mirror pattern already used for `prop_key_is_secret` (`python/repark/src/repark/spark/_secrets.py`). |
| Profiles | **Every** section is profile-scoped (`[default.…]`, `[prod.…]`), including databases. Load = merge `[default]` with the section named by `REPARK_ENV`. Unscoped sections are a parse error. |
| Catalog keys | Accept the facade's existing Java-class spellings 1:1 (`impl`, `catalog-impl`, … map to `spark.sql.catalog.<name>.<key>`) for migration fidelity, **and** a native short form `type = "glue" \| "s3tables" \| "memory" \| "rest"` (REST matters for v1.14, 1.13 until 2026-09-13). |
| Secrets | `${ENV_VAR}` interpolation works everywhere. Inline secret values are allowed but redacted in every conf dump through the existing `prop_key_is_secret`. |
| Precedence | explicit builder `.config()` **>** `REPARK_ENV` profile overlay **>** `[default]`. |
| Discovery | `$REPARK_CONFIG` **>** `./repark.toml` **>** `~/.config/repark/repark.toml`. First hit wins; no merging across files. |
| Naming | Trino is a remote source from RePark's point of view: `[<profile>.database.trino.<name>]`, symmetric with postgres / sqlserver. No `[engine.*]` table. |

**Sketch.**

```toml
# repark.toml — merge [default] with the profile named by REPARK_ENV (e.g. "prod")

[default]
"repark.write.max-concurrent-files" = "32"
"datafusion.execution.target_partitions" = "8"
"datafusion.execution.batch_size" = "98304"
"spark.sql.pyspark.inferNestedDictAsStruct.enabled" = "true"

[default.catalog.local]
type = "memory"                                   # native short form …
warehouse = "./warehouse"

[prod.catalog.glue_catalog]
impl = "org.apache.iceberg.spark.SparkCatalog"    # … or the facade's Java-class spellings, 1:1
catalog-impl = "org.apache.iceberg.aws.glue.GlueCatalog"
warehouse = "s3://my-iceberg-warehouse"

[prod.catalog.s3tables]
type = "s3tables"
warehouse = "${TABLE_BUCKET_ARN}"

[prod.database.postgres.company_db]
host = "db.internal"
port = 5432
database = "company"
schema = "public"
username = "${PG_USER}"
password = "${PG_PASSWORD}"                       # redacted in any conf dump
ssl = true
sslrootcert = "/etc/ssl/certs/company-root.pem"

[prod.database.sqlserver.company_db]
server = "sql.internal"
port = 1433
database = "company"
username = "${MSSQL_USER}"
password = "${MSSQL_PASSWORD}"
encrypt = true
trust_server_certificate = true

[prod.database.trino.analytics]
host = "trino.internal"
port = 443
http_scheme = "https"
auth = "basic"
username = "${TRINO_USER}"
password = "${TRINO_PASSWORD}"
```

**Named sources (ruled 2026-08-29, R-4).** Every `[<profile>.database.<kind>.<name>]` entry
auto-registers at session start as a **named connection**; all three doors refer to it by name
so no URI or secret ever appears at a call site.

**Governing rule — one namespace, one `sql()` (owner, 2026-08-29).** The SQL door is the
primary interface. Every configured source — Iceberg catalog *or* database *or* remote engine —
appears as `<source>.<schema>.<table>` in the same namespace, and `repark.sql()` queries and
joins across them in one statement with no per-source function to remember:

```sql
SELECT o.order_id, o.amount, c.segment, t.region_name
FROM   glue_catalog.sales.orders           o      -- Iceberg (Glue)
JOIN   company_db.public.customers         c USING (customer_id)   -- Postgres
JOIN   analytics.warehouse.dim_territory   t USING (territory_id)  -- Trino
WHERE  o.order_date >= DATE '2026-01-01'
```

The engine decides what runs where: projections, filters and limits push to every source;
for Trino (an engine, not a store) whole subtrees — aggregates and joins that are entirely
inside one Trino source — push down as a single remote query. Writes use the same names:
`INSERT INTO company_db.public.orders_stage SELECT … FROM glue_catalog.sales.orders`. The
`read_database` / `write_database` functions remain as the DataFrame-door spelling of the
same registration; they are conveniences, not the contract.

| Door | Shape |
|---|---|
| Native | `repark.read_database("company_db", query=…, partition_on="id", partitions=8)`; `df.write_database("company_db", table=…, mode="append", bulk=True)` |
| SQL (**primary**) | the entry registers as a DataFusion catalog provider in the same namespace as the Iceberg catalogs: `SELECT * FROM company_db.public.orders`, cross-source joins, `INSERT INTO <source>.<schema>.<table> SELECT …`; projection / filter / limit pushdown everywhere, subtree pushdown to Trino (the DuckDB `ATTACH … AS pg` / Trino-catalog model) |
| Spark facade | `spark.read.format("jdbc")` with a real URL stays for parity; `.option("source", "company_db")` is the shortcut |
| dbt (v1.11) | a `profiles.yml` target names the repark profile + source; credentials live in one place |

Semantics to pin in the charter:

- **Lazy** — registering opens nothing; connections open on first use, are pooled per session,
  and close on session stop.
- **Names are unique per profile across kinds** — `company_db` under both `postgres` and
  `sqlserver` in the same profile refuses loud at load (the earlier draft did exactly this).
- **Secrets never cross into Python** — Rust holds them; `repark.sources()` lists name / kind /
  host with values redacted; `repark.source("company_db").ping()` for health.
- `auto_register = false` (per entry or global) keeps an entry as data only.

---

| Ver | Item | Notes and agreed scope |
|---|---|---|
| **1.5** | FNP fixes + TA fixes and optimizations **+ the Rust-backed facade + named sources** | (was 1.1) Continues the FNP campaign (FNP-15/16 next) and the golden-safe TA perf campaign. **Added 2026-09-10 (owner):** the facade-to-Rust sequence — FACADE-AUDIT-0, then FACADE-1 the Arrow C-stream boundary (pyarrow optional), FACADE-2 `Column` as a Rust expression, FACADE-3 `createDataFrame` inference, FACADE-4 type conversions, FACADE-5 the display renderer — every public name unchanged under the freeze; and **CFG-2 named sources** (`[<profile>.database.*]` parsed, validated, listed, refusing on use), the precondition for the connectors (1.10 then, 1.6 since 2026-09-13) and for the database-discovery proposal's Stage 1. The discovery / profiling / planning product itself ([database-discovery-lakehouse-planning-2026-09-09.md](database-discovery-lakehouse-planning-2026-09-09.md)) stays a 2.3 consumer, not a 1.5 item. **Added 2026-09-12 (owner):** the **deterministic silver-layer compiler** ([deterministic-silver-layer-compiler-2026-09-12.md](deterministic-silver-layer-compiler-2026-09-12.md)) — a typed `SilverPlan` compiled natively to DataFusion/Arrow over a pinned bronze Iceberg snapshot: accepted / quarantined / superseded rows in one classified table with one publication commit, latest-source-version selection that fails on ambiguous ties, exact row accounting, reproducible plan and run identities. Slices S-0…S-6 of its §17; S-0 (contract + storage feasibility, the stage/validate/conditional-commit primitive in the pinned fork) is the first unit and the ten SIL decisions of its §18 are the owner's. Source ingestion, CDC, deletes, joins and other backends stay deferred (its §3). **Charter sharpened 2026-09-12 (owner): 1.5 is the Rust switchover, isolated — "as much Rust switchover as possible; incredibly performant."** FACADE-2…5 land in order; when FACADE-5 is in, the audit's UNMEASURED roll-call ([facade-audit-2026-09-10.md](facade-audit-2026-09-10.md) §6) is chartered measure-first as FACADE-6+ — the UDF bridge modules (`udf_bridge.py`, `udf_projection.py`, `grouped_udf.py`, `functions_udf.py`), `plan_collapse.py`, `joins_columns.py`, the reader/writer modules, the SQL-UDF modules — each unit opening with an isolating measurement and landing only on a measured win under the freeze (the S2-21 reviewers hold the bar). Platform work stays in 1.6; REST in 1.8. **Re-scoped 2026-09-13 (owner):** the silver compiler's S-0 and S-1 (contract, storage feasibility, the plan contract) stay in 1.5 as the foundation; silver S-2 onward moves to the 1.8 medallion release, behind the 1.6 connectors and 1.7 PySpark parity. **Added 2026-09-14 (owner): one-to-one functions and transformations parity with PySpark 4.1.2 ships in 1.5** — every public name of `pyspark.sql.functions`, `DataFrame`, `Column`, `GroupedData`, `Window`, the readers and writers, `Row`, `types`, `Catalog` and `SparkSession` is present on the facade and answers Spark on both doors, or carries a dated declared refusal in the registry (JVM-only, RDD, Structured Streaming and Spark Connect client surfaces refuse with Spark's error class). Census at `main` `629f3d5f` against PySpark 4.1.2: 64 function names missing and about 20 stubbed, 25 `DataFrame` methods, 7 `Column`, 6 `GroupedData`, 12 reader/writer, 13 `Catalog`, 19 `SparkSession`, 13 `types`; plus the registry BACKLOG rows, the FNP-Z residues and the SQL-door divergences. The FNP campaign closes inside this release (FNP-11 temporal family, FNP-12 `typeof`, FNP-13/14, FNP-4b expression strings, FNP-6d, FNP-Z); the 1.7 row of 2026-09-13 folds in here and the later rows move up one. |
| **1.6** | **Postgres and SQL Server native connectors** + Windows / macOS / arm / Python 3.13–3.14 | **Moved up from 1.10 on 2026-09-13 (owner): the operational databases come before the rest of the medallion builds.** The unified plan's Stage 1 ([unified-database-query-cdc-silver-plan-2026-09-13.md](unified-database-query-cdc-silver-plan-2026-09-13.md) §15, §2 "Session and native connector contract", D-15): `[<profile>.database.postgres.*]` and `[<profile>.database.sqlserver.*]` sources from CFG-2 become live — Session registers them in the one federated namespace, `repark.sql()` reads and joins them with Iceberg tables, `EXPLAIN` shows the pushdown boundary per source, the crawler's discovery surface reads their catalogs without side effects, specifications are versioned and immutable. Pure Rust, no JVM: `tokio-postgres` / `sqlx`, `tiberius` (TDS); the read bar stays ConnectorX's (partitioned parallel reads into Arrow, benchmarked against ConnectorX and pandas+SQLAlchemy); writes keep the 2026-08-29 ruling (bulk path default with a per-call `bulk` / `row` flag). **Standing instruction to every orchestrator on this release (owner, 2026-09-13): reference ConnectorX and Arrow ADBC** — ConnectorX for the partitioned-read design and as the benchmark bar, Arrow ADBC for the driver-level Arrow contract (type mapping, bulk ingest, cursors), each unit's ledger citing which of the two shaped its design; and the no-code-comments ruling stands unchanged. Separate query pools from capture connections from day one, so 1.7's CDC cannot starve a query. Trino moves to 1.11. The platform cards PLATFORM-1…4 (S2-29) stay in 1.6 as ruled on 2026-09-12; PLATFORM-1 already merged in the 1.5 window. **Re-chartered 2026-10-01 (owner):** card 1.6 of the design plan now carries the crate contracts CC-1…CC-6 of [contracts-ahead-of-code-2026-10-01.md](contracts-ahead-of-code-2026-10-01.md) (core consumes connect through the existing seams, the narrow T-6 identity move with C-1, four reserved config prefixes, structured errors with dated registry rows, Postgres in the standard wheel with SQL Server measured first, the disposable-container live cells) and the ES-1 auth-method field (password at 1.6; IAM token, Kerberos / AD as declared refusals); units C-0…C-6. |
| **1.7** | **The medallion release** — Bronze ingestion, native CDC, Silver execution and publication | **New on 2026-09-13 (owner); 1.7 for a few hours that evening, then 1.8 when PySpark parity was pulled ahead of it, and 1.7 again on 2026-09-14.** The unified plan's Stages 2–5: Silver execution from contract-compliant Bronze fixtures (S-2 onward of the [silver compiler](deterministic-silver-layer-compiler-2026-09-12.md), under the SIL-1…10 rulings); durable sequential historical publication — stage both outputs, publish current, publish history, record the completed snapshot pair (the two-table verification ledger's C-001…C-013); the first native RePark CDC connector (Postgres logical replication, `pgoutput`) and the Bronze ingestion adapter with the versioned event envelope (D-03); operational qualification — Trino and Spark read both tables through the qualified catalog, retention, maintenance, backpressure, restore. SQL Server CDC and further adapters follow as Stage 7 (2.3). Depends on 1.6's connectors and shares their source identity, type maps and credentials. **Added 2026-10-01 (owner):** the charter's first D-decision is CC-9 of [contracts-ahead-of-code-2026-10-01.md](contracts-ahead-of-code-2026-10-01.md) — accepted versus durable, recovery advances on durable only, the four shutdown rules of Session-owned embedded capture, a checkpoint from one producer generation never advanced by another; `repark-cdc`'s S0 is the five-scenario failure harness (CC-6) and exists before any capture code. **Added 2026-10-01 (owner): the generic REST catalog campaign moves here from 1.8** — REST-0…REST-4 and the fork cards F-REST-NSPROPS-1, F-REST-IO-SCHEME-1, F-REST-CREDREFRESH-1 under the 2026-09-12 slate (REST-D-1…7, Lakekeeper first); Unity Catalog's Iceberg REST endpoint is the Databricks read route (CC-10). **Added 2026-10-04 (owner): the micro-batch change-data sink** — [microbatch-cdc-sink-plan-2026-10-04.md](microbatch-cdc-sink-plan-2026-10-04.md) D-1…D-8: offsets in the Silver snapshot summary and a table property (no checkpoint directory for an Iceberg sink), a batch source over the shipped incremental append scan that refuses a non-append snapshot in the window (Bronze is append-only by contract), a Session-owned driver under CC-1 with `availableNow` and processing-time triggers, idempotent replay by epoch, deterministic event and version ids in the Bronze contract with a one-time backfill for existing tables, catalog-only state with a shared catalog required, `foreachBatch` first then `SilverPlan`, and the `readStream` / `writeStream` facade that closes IPI-47 (moved here from the 2.2 row and from the v1.6.0 card ICE-STREAMING). The sink waits for 1.6 (O-9); slices MB-0…MB-5 open after the first connector units, in the one Opus orchestrator slot. **Amended 2026-10-05 (owner, O-9a):** after the micro-batch design sketch in the Opus slot, MB-1 and MB-2a run on Muse in parallel with C-1 (cap of four lanes); the release slot stays 1.7 and the packaging order is unchanged. |
| **1.8** | One-to-one **I/O parity with Polars** | (was 1.3; 1.7 then 1.8 on 2026-09-13) Excludes non-native Polars integrations (PyIceberg, Delta via `deltalake`), Hive metastore, Unity, HuggingFace. **Hive-partitioned directory reads are in** (DataFusion provides them). Absorbs two named differentiators — first-class Excel read/write and the smart-CSV / inference readers — name them explicitly in the charter. |
| **1.9** | One-to-one **functions, expressions, transformations parity with Polars** | (was 1.4; 1.8 then 1.9 on 2026-09-13) With 1.7, this is the **native lazy door maturing** far past today (`scan_*` / `sink_*`, expression API). State that scope in the charter — it is the real size of the item. **The Polars leg of the cross-engine function matrix lands here as the proof** (ruled R-2). **Added 2026-09-12 (owner):** the **generic REST catalog campaign** — REST-0…REST-4 and the fork cards F-REST-NSPROPS-1, F-REST-IO-SCHEME-1, F-REST-CREDREFRESH-1 (F-REST-SIGV4-1 deferred without a date) from [../mid-term/rest-catalogs-intake-2026-09-12.md](../mid-term/rest-catalogs-intake-2026-09-12.md) — Lakekeeper and Apache Polaris through the fork's already-complete `iceberg-catalog-rest`; target **1.8 (tentative — the owner said "may")**, moved from 1.13 where only "REST first-class" was named; 1.13 keeps multi-writer. **Ruled 2026-10-01: the REST campaign is 1.7.** |
| **1.10** | **Trino** integration + window-function performance + `dynamicFlatten` | (was 1.6; 1.10 until 2026-09-13; **Postgres and SQL Server moved up to 1.6 on 2026-09-13**, Trino stays here and inherits the window-function performance + bug-free `dynamicFlatten` item that 1.6 carried — W-0…W-2 from the 2026-08-23 intake, measured against the v1.2 nested suite and the v1.3 spill matrix) **Acceptance includes a federated statement**: one `repark.sql()` joining an Iceberg table, a Postgres table and a Trino table, with `EXPLAIN` showing the pushdown boundary per source. Pure Rust, no JVM: `tokio-postgres`/`sqlx`, `tiberius` (TDS), Trino HTTP. **Read bar** = ConnectorX's design: partitioned parallel reads on a partition column straight into Arrow; acceptance is a benchmark of the same query vs ConnectorX and pandas+SQLAlchemy, within a stated factor of ConnectorX. **Writes**: bulk path default (`COPY … BINARY`, TDS bulk insert, batched Trino `INSERT`) with a per-call `bulk` / `row` flag; row mode is the fallback for types bulk cannot carry. Reference ConnectorX and ADBC. Connections come from v1.4. |
| **1.11** | Full dbt support | (was 1.7; 1.11 until 2026-09-13) `dbt-repark` (sibling repo; M0–M2a merged, AWS gates owner-scheduled). Targets can read v1.4 profiles. |
| **1.12** | **Spark Connect server** | (was 1.8; 1.12 until 2026-09-13) Unmodified `pyspark` clients via `spark.remote(...)` — zero import changes. Built owned, not Sail. This is a gRPC daemon with sessions, cancellation and per-query resource policy, so it **fires the ADR-0005 session-decomposition trigger here, not at 2.0**: build the server core once (session manager, cancellation, resource policy), Spark Connect is protocol #1, Flight SQL at 2.0 is protocol #2 on the same core. PROJECT.md's "no daemon" becomes "no daemon *required*". |
| **1.13** | **Multi-writer Iceberg** (the REST catalog campaign left for 1.7 on 2026-10-01) | (was 1.9; 1.13 until 2026-09-13) Lift the single-writer-per-table rule (OCC retry policy, serializable isolation done right); REST alongside Glue / S3 Tables. Correctly placed *before* the 2.0 freeze — standing-rule changes go before the API promise, not after. |

---

## 2.x — the server release and the API promise

The major version is the promise. 1.0 was the **format promise** (Iceberg v3 correct end to end);
2.0 is the **API promise** (frozen native door, semver, a server any driver can reach). The 2.x
line then does three things in order: keeps tables healthy under many writers, makes *change* a
first-class thing to read and ingest, and builds the operability that 3.0's promise needs.

| Ver | Item | Notes |
|---|---|---|
| **2.0** | **Arrow Flight SQL endpoint** — the headline | Protocol #2 on the 1.12 server core (numbered 1.13 for one day on 2026-09-13). Unlocks JDBC/ODBC drivers, BI tools, non-Python clients, a standalone `repark` binary/shell. |
| **2.0** | **Stable public API + semver guarantees** | Freeze the native door, retire divergence-registry shims, publish the deprecation policy. **Shares the 2.0.0 tag with Flight SQL** (ruled R-1): the major version is the promise. |
| **2.1** | **Maintenance policy** — "set it and forget it" | Declarative `[<profile>.maintenance]` in `repark.toml`: compaction targets, snapshot retention, orphan sweeps, DV / position-delete compaction thresholds. Executed by the server on a schedule or by `CALL run_maintenance()`, always with a dry-run report. The procedures already exist (`expire_snapshots`, `rewrite_data_files`, `rewrite_manifests`, `remove_orphan_files`, `rewrite_position_delete_files`); this is the policy layer over them. **Placed first in 2.x** (owner, 2026-08-29): 1.13 multi-writer (numbered 1.14 for one day on 2026-09-13) and 2.3 CDC both generate many small commits, and tables must stay healthy before those arrive. **Added 2026-10-01 (ES-5):** compliance erasure as one procedure — delete, rewrite, expire, orphan sweep and an audit record — and **legal hold** as an Iceberg tag the policy refuses to expire. |
| **2.2** | **Incremental & change-data reads** | **Adjusted 2026-10-04 (owner):** `FROM t.changes`, `create_changelog_view` and the incremental append scans **shipped in v1.5.0** under ICE-CHANGELOG-1 (IPI-22) over the fork's scans, following the 2026-09-18 one-to-one parity direction; whether a fork-independent snapshot diff is still wanted for the migration-off-the-fork case (design-plan card 2.2's 2026-08-29 ruling) is this row's remaining question. The micro-batch `readStream` / `writeStream` **subset moved to 1.7** ([microbatch-cdc-sink-plan-2026-10-04.md](microbatch-cdc-sink-plan-2026-10-04.md)). What stays here: v3 **row lineage** (1.0) making change identification exact rather than diff-by-hash, `UPDATE_BEFORE` / `UPDATE_AFTER` pairing over `_row_id`. Pure single-node. **Not a streaming engine** — batch-over-snapshots, stated honestly in the docs. |
| **2.3** | **CDC ingestion from the connectors** — additional adapters and external feeds | **Re-scoped 2026-09-13:** the first native capture (Postgres `pgoutput`) and the Bronze contract moved to the 1.7 medallion release (numbered 1.8 for one day on 2026-09-13); 2.3 keeps SQL Server CDC tables, further adapters and optional external-feed compatibility (Stage 7 of the unified plan). Original scope: Postgres logical replication (`pgoutput`) and SQL Server CDC tables → Iceberg `MERGE` with deletion vectors, declared as a sync in `repark.toml`. Builds on the 1.6 connectors (1.10 from the 2026-09-03 renumber until 2026-09-13; was 1.6 before the 2026-09-03 renumber) + RP-2/RP-3 DV merge + 2.2 change semantics. Replaces a Debezium + Kafka + Spark stack with one process — squarely the "no JVM, one box" thesis. |
| **2.4** | **Materialized views with incremental refresh** + result cache | Second consumer of row lineage: an MV over Iceberg refreshes from the snapshot delta, not a full recompute. Because of the federated namespace (v1.4), an MV can materialize a Postgres × Iceberg join into Iceberg. Result cache keyed on `(plan, snapshot ids)`. |
| **2.5** | Fleet-parallel as a product surface | Sweep / backtest API where the catalog commit protocol is the coordinator; near-zero engine work, high value for TA / futures workloads. |
| **2.6** | ML out-of-core off Iceberg | The `repark-ml` differentiator beyond the Arrow→DMatrix handoff: training loops streaming Iceberg scans, no extraction step. |
| **2.7** | **Observability** | OpenTelemetry traces + metrics from server and engine, a query-history table, `EXPLAIN ANALYZE` with per-source timings and bytes (extends the 1.6 pushdown-boundary `EXPLAIN`; 1.10 until 2026-09-13), spill / memory telemetry from v1.3. Prerequisite for 3.0 quotas and audit — you cannot govern what you cannot measure. **Added 2026-10-01 (ES-4):** OpenLineage emission as one exporter over the `metrics` facade (CC-7), fed by the audit row's principal, sources and snapshot ids. |
| **2.8** | Cross-engine function matrix — DuckDB leg | PySpark + Polars + DuckDB oracles over one function matrix. The Polars leg ships inside v1.9 (ruled R-2, was 1.4); the DuckDB leg lives here. |
| **2.9** | **Substrait ingress + an Ibis backend** | Third protocol on the server core (after Spark Connect and Flight SQL): accept a Substrait plan so Ibis, DuckDB, Polars and other producers execute against RePark without a SQL round-trip. The Ibis backend makes RePark reachable from the largest Python dataframe-frontend ecosystem for near-zero engine work. The last protocol added before 3.0 freezes the protocol set. |

**Distributed single-query execution left this list on 2026-11-08**: it is sequenced after the
1.12 server core ([PROJECT.md](../../../PROJECT.md) "Distributed posture").

Explicitly **not** planned: any second table format **as a publication target** (read-only Delta
interop is a demand-triggered 2.x card since 2026-10-01 — [contracts-ahead-of-code-2026-10-01.md](contracts-ahead-of-code-2026-10-01.md)
CC-10; `repark-delta` is a reserved name, nothing more), a notebook / UI product (a BI tool over
Flight SQL *is* the UI), high availability or cross-region table replication (single node is the
thesis; replication is a catalog concern), and FIPS-validated cryptography (RustCrypto is not a
validated module) — the last two declared 2026-10-01 (ES-10) so they can be said plainly.

---

## 3.0 — the trust promise

The server is safe to expose to people and systems you do not fully trust. Today's server
(1.12 / 2.0) is one trusted user per process; 2.0 puts RePark in front of JDBC / ODBC / BI
clients and nothing before 3.0 secures that. 3.0 is the release where a team or a BI fleet
shares one RePark and nobody can read what they should not, exhaust memory for everyone else,
or leave no trace. Single node, single format — unchanged.

| Area | What ships |
|---|---|
| **Authentication** | mTLS and bearer / OIDC on Flight SQL and Spark Connect. `repark.toml` secrets from a provider (`${secret:aws-sm/…}`, Vault) so nothing is inline even in prod files. **Added 2026-10-01 (ES-3):** Iceberg table encryption applied, not merely stored (the registry's ENC-1); a fork item; whether storing a key RePark will not honour should refuse instead is an open product question. |
| **Authorization** | Catalog / schema / table grants; row-filter and column-mask policies applied **in the planner**, so they hold across every door and every source in the federated namespace. |
| **Isolation & quotas** | Per-session memory, spill and time budgets with cancellation — the ADR-0005 decomposition *finished*, not just triggered. |
| **Audit** | Every statement: principal, sources touched, snapshot ids read and written — into an Iceberg table queryable with `repark.sql()`. |
| **Deployment** | Signed container image, `repark serve` as the supported daemon, a published security-response policy alongside the deprecation policy. **Added 2026-10-01 (ES-9):** a CycloneDX SBOM beside the `cargo-deny` job and signed wheels beside the signed image. |

**Acceptance, in one sentence:** two principals on one server each run a federated statement;
one is refused at the column; neither can see the other's query history; the audit table shows
both.

**Iceberg format-v4** is the other candidate north star. It is spec-timed, so it is recorded as
"3.0 *or* the first major after v4 finalizes," not committed now.

---

## Decisions recorded (Q&A log)

| Date | Question | Ruling |
|---|---|---|
| 2026-09-03 | Owner cut v1.0.0 at the north-star gate ahead of the 0.x ladder | **Renumber:** v0.7 → 1.1, v0.8 → 1.2, v0.9 → 1.3, v0.10 → 1.4; former 1.1–1.9 → 1.5–1.13. v0.6 stays the shipped DML remainder. |
| 2026-08-29 | Hive-partitioned directory reads in 1.3? | Keep whichever is easiest → **in** (DataFusion). Hive metastore, Unity, HuggingFace, Delta → out. |
| 2026-08-29 | 1.3 + 1.4 imply maturing the native lazy door | Understood; stated as explicit scope. |
| 2026-08-29 | 1.6 bulk vs row writes | Feature flag, bulk vs row. The "similar to ConnectorX" bar means read + memory performance vs the SQLAlchemy path, with integrations. |
| 2026-08-29 | 1.8 fires ADR-0005 at 1.8; "no daemon required" wording | Understood, acceptable. |
| 2026-08-29 | ML out-of-core has no home | Given v2.2. PROJECT.md's differentiator line gets a "2.x" pointer. |
| 2026-08-29 | DML-B blocked on fork F-5? | Premise stale — F-5 landed (#217), engine pin already carries it. DML-B stays in 0.6. |
| 2026-08-29 | Config file: own slot, Rust-owned loader, profile scoping, key forms, secrets, precedence, discovery, `[database.trino]` naming | Agreed as written under v0.10. |
| 2026-08-29 | R-1 — API freeze placement | **Share the 2.0.0 tag** with Flight SQL. |
| 2026-08-29 | R-2 — cross-engine matrix | **Split**: Polars leg inside v1.4, DuckDB leg at v2.3. |
| 2026-08-29 | R-3 — config-file numbering | **v0.10.** Semver / PEP 440 compare numerically (`0.10.0 > 0.9.0` for pip and Cargo); two-digit minors are routine (Polars 0.10–0.20, DataFusion, tokio 0.x). Folding into 0.9 mixes themes; renumbering churns agreed tags. |
| 2026-08-29 | R-4 — named sources | **Yes**, expounded under v0.10 "Named sources". |
| 2026-08-29 | Federated SQL | **The SQL door is primary.** One namespace `<source>.<schema>.<table>` across Iceberg catalogs, databases and remote engines; `repark.sql()` queries and joins across them with no per-source function. Functions are conveniences. Recorded as the governing rule under v0.10; v1.6 acceptance carries a federated join. |
| 2026-08-29 | 2.x continuation and 3.0 | Agreed: 2.2 incremental / change-data reads and 2.3 CDC ingestion are the priority of the 2.x line; **maintenance policy moves up to 2.1** ahead of them (multi-writer and CDC generate many small commits). Fleet-parallel, ML out-of-core and the DuckDB leg shift to 2.5 / 2.6 / 2.8. MVs at 2.4, observability at 2.7, Substrait + Ibis at 2.9. **3.0 = the trust promise** (auth, policies, quotas, audit); Iceberg v4 is spec-timed, not committed. |
| 2026-09-10 | 1.5 scope | **The Rust-backed facade sequence (FACADE-AUDIT-0 → FACADE-1…5) and CFG-2 named sources join 1.5.** The database discovery, profiling and planning product is excluded from 1.5 and stays with 2.3. Cards: slate 2 (`../mid-term/cheap-tier-slate-2-2026-09-09.md`), the ruled CFG-2 card in the design plan. |
| 2026-09-12 | Silver-layer compiler in 1.5 | **The deterministic silver-layer compiler joins 1.5** as a campaign ([deterministic-silver-layer-compiler-2026-09-12.md](deterministic-silver-layer-compiler-2026-09-12.md)): S-0 opens first (contract, supported-type matrix, and proof that the pinned fork can stage, validate and conditionally commit one classified table); SIL-1…SIL-10 are open owner decisions; the original generator brief is not yet filed. |
| 2026-09-12 | Generic REST catalogs (Lakekeeper, Polaris) — where? | **All REST catalog work joins the roadmap at target 1.8 (tentative).** The intake's slate and its eight decisions stand as recommended pending the owner's word on REST-D-1…7 (Lakekeeper first fixture; vended credentials in slice one; no default delegation header; `catalog-impl` suffix rule; SigV4 out; explicit storage-scheme key; the sixth patch line needs no ruling); REST-D-8 is answered by the 1.8 placement. Not started: the current track (1.4 cut, 1.5 facade + CFG-2 + silver compiler) continues first. |
| 2026-09-12 | Windows / macOS / arm support — where? | **Slated for 1.6** (owner), with **Python 3.13 and 3.14** added the same day: cards PLATFORM-1…4 (S2-29). Not started; the current 1.4/1.5 track finishes first. |
| 2026-09-12 | 1.5 charter | **1.5 stays isolated as the Rust switchover — as much as possible, performance the goal.** FACADE-2…5 first; then the audit's unmeasured roll-call becomes FACADE-6+ measure-first (a unit lands only on a measured win); the silver compiler's core, PERF-UNPIVOT-1 step 2, PERF-CAST-1 step 2 ride the same release. OS/interpreter support stays 1.6; REST stays 1.8. Run 9 (2026-09-12 evening) executes the first slices. |
| 2026-09-13 (evening) | PySpark parity before the medallion (owner) | **One-to-one PySpark functions and transformations parity moves from 1.10 to 1.7**; the medallion release becomes 1.8, Polars I/O parity 1.9, Polars functions parity 1.10; 1.11 onward unchanged (1.10's occupant moved up, so nothing below shifts). FNP-11 timestamp/TIME, FNP-13 collation and the 2,509-pin cohort sweep now sit in 1.7. |
| 2026-09-14 (evening) | Spark parity in 1.5 (owner: "full Spark parity is in the 1.5 release, every function we need, in any shape that we need") | **One-to-one PySpark functions and transformations parity moves from 1.7 into 1.5**, chartered on the 2026-09-14 census; the medallion release is 1.7 again, Polars I/O 1.8, Polars functions 1.9, Trino 1.10, dbt 1.11, Spark Connect 1.12, multi-writer + REST 1.13. Run 15 (four Opus orchestrators over GLM, Muse, Grok and Devin workers) opens the campaign the same night. |
| 2026-09-15 (morning) | Run 15 and run 14 owner questions (owner: "Go with recommendations") | **Every recommendation stands as ruled:** RustCrypto `aes` / `aes-gcm` / `cbc` / `ecb` approved for the AES functions; `orc-rust` approved for a read-only ORC scan in 1.5, XML stays a dated refusal; port JDK 17 `FloatingDecimal` for byte-identical DOUBLE text; runtime `SET` of ANSI mode and the session time zone applies to the live session; facade `degrees` / `radians` move onto the Rust kernel; `make_timestamp` widens to Spark's signature in a freeze-update PR; the `__all__` uniqueness pin; a second build clone per orchestrator above 250 G free; merges across concurrent runs ordered through a shared queue file (the GitHub merge-queue setting is a later owner change); size baselines stay ratchet-only; no global retag wrapper, DOOR-CONVERGE-2 fixes per function with the `concat` / `reverse` / `sequence` / `split` wrong answers first as P1; FNP-13 collation design note after FNP-4B; TYPES-GEO-DDL-1 is a 1.5 Rust card on the type table; `inputFiles` keeps Spark's `[]` on Iceberg with a registry note; `format("jdbc")` URL dispatch is 1.6 connector work with a registry row now; the `CommitStateUnknownException` name stays (Q-R14). Run 16, the 12-hour day run of 2026-09-15, carries them with Muse Spark 1.3 contributor as the builder tier on every actor round (owner). |
| 2026-09-15 (evening) | Run 16 owner questions (owner: "Go with recommendations" / "Proceed with recommendations"), v1.4.2, the actor tier mix | **v1.4.2 cut from main** after DECIMAL-CACHE-1 (#632): decimal arithmetic that overflows 38 digits types like Spark and materializes through eager/cache/persist. Rulings: posexplode's second output is `col` (Q-16a-1); the second build clone opens above 200 G free (Q-16a-2); FNP-4B closes the `semanticHash` literal gap (Q-16b-1); a second build clone may share a cargo target only under a lock (Q-16b-2); LOGICAL-WIDTH-1 scheduled for the facade's smallint/tinyint/float/binary widths (Q-16b-3); IO-TEXT-PART-POOL-1 follow-up (Q-16b-4); `fancy-regex` approved as the fallback engine for Java regex features (Q-16c-1); ICU4X `icu_collator` approved for collation slice 13c (Q-16c-2). Run 17 (the night of 2026-09-15) runs Devin SWE-2 on at least two units per orchestrator and Muse contributor on the rest, with a tier comparison in each report. |
| 2026-09-16 (morning) | Run 17 owner questions (owner: "all of the recommendations are solid"), the actor tier for the day run | **Every run-17 recommendation stands as its report wrote it.** Process: the Rust-first rule gains one sentence — a decision that raises, casts, coerces or branches on a value is a kernel too, and if the SQL door cannot reach it, it is in the wrong place (Q-17a-2); every gate runs the whole facade and parity suites, a chain that runs a subset is fixed before use (Q-17a-4); a worker brief states the commit as its own imperative numbered step (Q-17b-1); mixed-tier slates split by card clarity, clearest card on Devin (Q-17b-5). Box: `target/debug` dropped after every gate that pushes (Q-17a-3); `LimitNOFILE=65536` on every launch (Q-17b-2); the lane launcher proceeds after ten minutes of box-wide cargo activity with a logged line (Q-17c-6). Product, 1.5: #625's two door-split P1s open run 18a (Q-17a-1); BL-20, the SQL door's integral literal typing, is a 1.5 card and run 18c's first unit (Q-17c-2); BL-19, `UNRESOLVED_ROUTINE` as the blanket unknown-function refusal, is the second (Q-17c-3); the Rust panic that reached the Python boundary under memory pressure is the defect card NEVER-OOM-PANIC-1 (Q-17c-7); SUBQ-CELLS-1 is a 20-minute follow-up (Q-17b-3); #629 finished by the orchestrating session and merged 33c87cbf (Q-17a-5); the stale 40 G clone removed (Q-17b-4). Deferred: sub-minute fixed offsets stay a dated DECLARED divergence in 1.5 with a 1.6 card carrying offsets as seconds east of UTC (Q-17c-1); a shared leaf crate waits for a third duplicated case (Q-17c-4); the BL-11 encoder cost is a perf card, not a blocker (Q-17c-5). **Day run 18 (2026-09-16, about 09:00 to 21:15 EDT) runs Muse Spark 1.3 contributor as the actor tier on every unit** (owner: "switch the worker agents back to muse for today"); Grok stays the reviewer tier. Morning board: `docs/artifacts/parity-run-17-morning-2026-09-16.html`. |
| 2026-10-01 | External review (a frontier agent, 2026-09-30): adopt Sail's approach — a single-node Spark Connect adapter first, shared Rust planning services for both callers, a workload-based migration scorecard, Iceberg REST moved up, one operation lifecycle (cancel, status, limits, streaming) before any server. Reviewed against `main` `db3a1f37` by a second agent; the facts hold (`interruptAll` / `interruptTag` answer `[]` by design, no REST kind in `catalog_kind.rs`, the Sail leg in the TPC-H bench, the 842-cell matrix is matrix evidence). | **Provisional, discussion open.** (1) The 2026-09-13 order stands: connectors 1.6 → medallion 1.7 → … → Spark Connect 1.12; the review restates the 2026-09-10 recommendation that the 09-13 row superseded and brings no new fact. Connect removes the API-surface half of the facade cost (missing names, operator overloads, display, inference) and none of the semantics half (name resolution, coercion, store refusals, zone formatting), which is where every S1 of the last week landed; a partial Connect endpoint cannot refuse by name the way the facade registry does. (2) **The migration scorecard is chartered now** as a measurement unit ahead of any Connect decision: four to six real PySpark batch jobs (nested data, joins, windows, decimals, timestamps; Pandas UDFs; Iceberg append / overwrite / MERGE / maintenance; cancellation and a memory cap), reporting complete-job pass, values and schemas, elapsed, peak memory and lines changed, Spark 4.1.2 as the oracle and Sail as the comparison leg over the existing compat harness and TPC-H adapter. Its pass count on an unchanged job is the argument that would re-open (1). (3) REST's slot is the open question the 09-13 row left at the 1.6 cut; the 2026-09-12 slate (REST-D-1…8, Lakekeeper first) stands and the fork already carries the REST catalog crate, so the owner rules the slot, 1.8 proposed. (4) ATTR-ID-1 lands before any Connect spike: its `resolve` is what a Connect analyzer would call. (5) If a Connect spike is wanted earlier, it is a measurement: one pinned client, `AnalyzePlan` + `ExecutePlan` over reads, projection, filter, join and aggregate, every other relation refusing with a named class, scored on the scorecard jobs. |
| 2026-10-01 | Contracts ahead of code (owner: "get it added to the plan"): the eight crate-contract items reviewed by a third agent against `daf9bbaa`, the capture shutdown contract, Delta Lake for an enterprise offering, and the other enterprise seams. | **Ruled** in [contracts-ahead-of-code-2026-10-01.md](contracts-ahead-of-code-2026-10-01.md): CC-1…CC-10 (seams, the narrow T-6, four reserved prefixes, errors with dated rows, wheel inclusion, the five-scenario harness, `metrics` facade, four denied edges, capture shutdown as the 1.7 charter's first decision, `repark-delta` reserved with a read-only 2.x card and Bronze / Silver Iceberg-only) and ES-1…ES-10 (connector auth methods, Azure / GCS prefixes, table encryption, lineage, erasure and legal hold, more connectors, an Airflow provider, Unity through Iceberg REST, SBOM and signed wheels, HA / replication / FIPS declared out). Open: the SQL Server wheel measurement, ES-3's refuse-or-store question, the CC-8 chore on the gate script. |
| 2026-10-01 | The four open questions put in plain English (owner: "Allow for test. Ship it as an option in pip. Refuse. Let's get the REST catalog moved to 1.7") | **(1) CL-6:** `#[path]` is allowed on a `#[cfg(test)]` child module and nowhere else; AGENTS.md amended; T-1 may open. **(2) CC-5:** SQL Server ships through pip as an opt-in; the C-0 measurement decides between compiled-in with a nominal extra and a sibling wheel. **(3) ES-3:** the first write to a table carrying `encryption.key-id` refuses, as Spark does without a KMS; `CREATE` keeps succeeding; ENC-1 becomes a product card. **(4) REST:** the generic REST catalog campaign moves from 1.8 to 1.7. Only the CC-8 chore stays open, and it is not the owner's. |
| 2026-10-01 | The crate layout through 1.8 (owner, after the 2026-09-30 test-placement review and the Sail-approach discussion: "I love that layout") | **Fourteen crates at 1.8, recorded in [crate-layout-1-8-2026-10-01.md](crate-layout-1-8-2026-10-01.md).** Arrivals: `repark-connect` (1.6), `repark-crawler` tier-3 tool + `repark-cdc` tier-1 service (1.7; Silver execution is `repark-core/src/silver/`, no `repark-silver`, no `repark-streaming`), `repark-io` (1.8). Split: `repark-spark` (143k lines, 61 % tests) extracts its grammar *below* as `repark-spark-dialect` and keeps its name with `router/ ddl/ dml/ inspect/ procedures/`; not `-ddl`, since DDL is one of four command families and the router must stay above. Corrections: `repark-exec` is struck from PROJECT.md, AGENTS.md and the manifest; two first-draft findings were overturned by measurement the same day (`repark-sql → repark-spark` is already dev-only, and the DAG gate already declares all 22 real edges). The five arriving crates are **pre-declared** (CL-8): tier, role and allowed edges in `scripts/check_crate_dag.py`, `planned` rows in `repo-manifest.toml`, rows in AGENTS.md's guide, no directories. The tidy window is post-v1.5.2 queue drain and pre-1.6: T-1 `tests/it/` per crate (`repark-spark` first), T-2 the rest, T-3 the edge and the table, T-4 the directories, T-5 the extraction; clerk tier, test-count gate, no verifier on pure moves. Open: the `#[path]` rule for `#[cfg(test)]` children (one line before T-1). |
| 2026-10-04 | The micro-batch change-data sink for CDC into Silver (owner: "Go with recommendations"; "Catalog only. Sink waits for 1.6. TA first. No deletes in bronze.") | **Ruled, O-1…O-10 of [microbatch-cdc-sink-plan-2026-10-04.md](microbatch-cdc-sink-plan-2026-10-04.md):** offsets live in the sink's snapshot summary and a table property, no checkpoint directory for an Iceberg sink; deterministic event and version ids enter the Bronze contract now, existing tables backfilled once; catalog-only state with a shared catalog required; the sink ships in **1.7** and waits for 1.6; Bronze is append-only and a delete snapshot in a window refuses; keyless tables refuse; the TA sketch stays ahead in the one Opus orchestrator slot; the artifact copy is filed. The `readStream` / `writeStream` subset leaves the 2.2 row and the v1.6.0 card ICE-STREAMING re-points to 1.7. |
| 2026-09-13 | The operational databases before the rest of the medallion (owner, with the [unified plan](unified-database-query-cdc-silver-plan-2026-09-13.md)) | **Postgres and SQL Server native connectors move from 1.10 to 1.6** (the plan's Stage 1: Session sources, live and federated query, the crawler's read surface, versioned specifications; Trino stays behind). **1.7 becomes the medallion release** (re-cut to 1.8 the same evening, see the row above; Stages 2–5: Silver S-2 onward, sequential historical publication, the first native CDC + Bronze ingestion, Trino/Spark qualification); silver S-0/S-1 stay in 1.5 as its foundation. Former 1.7–1.13 renumber to 1.8–1.14 (superseded the same evening by the row above); former 1.6's window-function performance + `dynamicFlatten` rides with Trino at 1.11; PLATFORM-1…4 stay in 1.6. The 2026-09-10 standing recommendation (Spark Connect first after 1.5) is superseded. **Open at the 1.6 cut:** where REST catalogs sit now that the tentative 1.8 slot is the Polars-functions release; SQL Server *capture* (2.3) versus SQL Server *query* (1.6) is the intended split. |
| 2026-09-10 | 1.4 re-theme and the order after 1.5 | **v1.4 = maintenance policy (2.1 pulled forward) + AP-1**, since the toml loader shipped early and CFG-2 moved to 1.5. Tag order: 1.2 torture suite → 1.3 Never-OOM → 1.4 maintenance policy → 1.5 facade + CFG-2 + FNP/TA. Ballista M1 lands feature-gated in whichever tag is open. **After 1.5 the standing recommendation is 1.12 Spark Connect server first, 1.10 connectors (with the discovery proposal's Stage 1) second; the ruling is due at the 1.5 cut.** |

## Open rulings

As of 2026-08-29 there were none: R-1..R-4 and the 2.x / 3.0 ordering are ruled and recorded in
the Q&A log above. The merge of this file is the ruling; the three stale "blocked on F-5" lines
named under v0.6 are corrected in the same change.

**Open as of 2026-11-09.** Each carries a default; the owner's words close it, written here.

| Id | Question | Default |
|---|---|---|
| RL-1 | **1.5.** The outcome is Spark–Iceberg parity. The 1.5 row's headline is the Rust switchover with FNP and TA, and its notes carry PySpark functions parity (2026-09-14). Is the row scope under that one outcome? | Yes: the row is scope, the outcome stands. |
| RL-2 | **1.5 has no stated exit.** What closes the line: the format-v2 label, both labels, or a date? | Not defaulted; the owner sets it. |
| RL-3 | **1.6.** The outcome names Postgres. The 1.6 row and the crate layout also carry SQL Server (an opt-in through pip, ruled 2026-10-01) and the platform wheels. Are those scope inside 1.6? | Yes: scope inside 1.6, not the outcome. |
| RL-4 | **1.8.** The outcome names the inference readers. The 1.8 row's headline is one-to-one I/O parity with Polars. Which is the one outcome? | The readers; Polars I/O parity is the scope that carries them. |
| OD-1 to OD-8 | The streaming decisions of [iceberg-streaming-open-decision-2026-10-11.md](iceberg-streaming-open-decision-2026-10-11.md), which hold the 1.7 track. | In that file. |
