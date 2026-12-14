# map — crates/

## Purpose

The Cargo workspace: the repark engine, decomposed into single-responsibility crates layered on
Apache DataFusion + iceberg-rust + Arrow. One-directional dependency DAG.

CC-2 (2026-08) audits every tracked Rust source comment in the nine delivered crates,
one crate at a time.
It preserves only the shortest required contract, invariant, directive, citation, or provenance.

CC-3 (2026-08-30) continues one level deeper on a named roster and moves test modules under
`tests/` plus `repark-sql` v3 modules under `v3/`. CC-4 (2026-08-30) applies the same one-line
rule to the 64 remaining banner files. Ledger:
[cc-3-comment-condensation-ledger.md](../task/ledgers/archive/2026-08/2026-08-30-cc-3-comment-condensation-ledger.md).

| Clause | What changed |
|---|---|
| C-001 | One commit of `git mv` plus minimal `mod` path edits; no comment edits in that commit. |
| C-002 | Every rostered comment block receives the one-line rule. |
| C-003 | `Model:` / `pins:` / `MUTATION:` counts per rostered file stay identical. |
| C-004 | Equivalence harness plus tests prove no executable change. |
| C-005 | Both size-gate homes ratchet to the exact new line counts. |
| C-006 | Maps, ledger links, and doc links stay in lockstep. |
| C-007 | One PR; `make verify` and `make preflight` exit 0. |
| C-008 | Closing Critic attestation (orchestrator). |
| C-009 | CC-4: the 64 remaining banner files receive the one-line rule; protected inventory, token equivalence, and gate ratchets hold as for C-002..C-005. |

## Contents

| Crate | Responsibility |
|---|---|
| [repark-common](repark-common/map.md) | Shared error-seed types (`Error` / `ErrorClass` / `Result`) + the dialect-neutral SQL surface registry (`surfaces`) both doors' `matrix.rs` audits against. Bottom of the DAG. |
| [repark-iceberg](repark-iceberg/map.md) | Iceberg surface (tier 1): Glue + S3 Tables catalog wiring for DataFusion (`catalog/`) + the Spark-semantics write adapter — MERGE INTO, append, overwrite, ALTER — over the owned fork (`write/`). Carries the `[patch.crates-io]` fork pin's consumers. |
| [repark-connect](repark-connect/map.md) | Database connectivity (tier 1, role `table service`, peer of repark-iceberg; card 1.6): connection settings with the reserved auth-method field and the Postgres ↔ Arrow type map since C-1 (2026-10-05). Providers, pushdown, reads and writes arrive with C-2 onward. |
| [repark-core](repark-core/map.md) | The Session-centric engine API (tier 2): `ReparkSession` over a DataFusion `SessionContext` + the `ExecutionBackend` / `SqlDialect` / `SessionExtension` seams (delivered; phase-1 PR-C). |
| [repark-functions](repark-functions/map.md) | Spark-compatible function registry (tier 3): `datafusion-spark` registration + the Spark-semantics date shim + analyzer rules. DataFusion-native — no `repark-core` dep. |
| [repark-ta](repark-ta/map.md) | Technical-analysis kernels (tier 3): bit-exact TA-Lib 0.4.0 hand-ports, golden-gated, plus the optional `datafusion` feature's window-UDF layer and the door-neutral `TaExtension`. |
| [repark-spark](repark-spark/map.md) | The Spark SQL door (tier 3): v1 `repark-sql` ported — statement router + `SparkDialect`/`SparkExtension` over the phase-1 seams. Delivered across PR-2 (spine) + PR-3a/PR-3b (DDL/DML handlers). |
| [repark-sql](repark-sql/map.md) | The **ANSI/Trino-flavoured SQL door** (tier 3): NEW code — `AnsiDialect` over the frozen seam, delegating to DataFusion and intercepting only the Iceberg catalog DDL it cannot express. No `SessionExtension` (native semantics ARE stock DataFusion), no `sqlparser` or `datafusion-spark` dep. Delivered across PR-5 (M1: guards, wrong-door sniff, CREATE TABLE family + `WITH (…)`, schema DDL) + PR-6 (ALTER/MERGE/time travel). |
| [repark-ml](repark-ml/map.md) | Native ML kernels (tier 3): hand-rolled Cholesky and streaming OLS, IRLS, and Lloyd KMeans. A capability leaf with no internal dependencies; models hold parameters only. |
| [repark-distributed](repark-distributed/map.md) | Distributed execution (tier 3, role `runtime`): the `DistributedExecutor` seam plus the local DataFusion executor, with the Ballista-backed cluster executor behind the off-by-default `cluster` feature. BALLISTA-M1-A. |
| [repark-python](repark-python/map.md) | The PyO3 `cdylib` (**tier 4 bindings**; no crate depends on it): `repark._native`, a thin adapter exposing `PyReparkSession` / `PyDataFrame` / `PyColumn`, the PySpark exception taxonomy, ML fit binders, and zero-copy Arrow C streams. It is the only crate allowed `unsafe` and the only crate outside workspace lints. |

### Engine crates

RePark's own query engine grows beside the crates above (owner, 2026-12-06; layout of record
[../docs/engine/architecture.md](../docs/engine/architecture.md)). Each of these nineteen crates holds its
contract in its `CONTRACT.md` and a `src/lib.rs` with crate attributes only, until its first unit. None of them
depends on a crate above and no crate above depends on one of them; their rings and edges are
`ENGINE_RINGS` and `ALLOWED_EDGES` in [`../scripts/check_crate_dag.py`](../scripts/check_crate_dag.py), and
`make engine-check` runs their fmt, clippy and tests.

| Crate | Ring | First unit |
|---|---|---|
| [repark-error](repark-error/map.md) | 0 foundation | F1 |
| [repark-types](repark-types/map.md) | 0 foundation | F2 |
| [repark-conf](repark-conf/map.md) | 0 foundation | F1 |
| [repark-plan-spec](repark-plan-spec/map.md) | 1 contracts | F3 |
| [repark-plan-logical](repark-plan-logical/map.md) | 1 contracts | F4 |
| [repark-function-api](repark-function-api/map.md) | 1 contracts | F5 |
| [repark-connector-api](repark-connector-api/map.md) | 1 contracts | F5 |
| [repark-parser-spark](repark-parser-spark/map.md) | 2 front ends | P1 |
| [repark-analyzer](repark-analyzer/map.md) | 3 analysis | A1 |
| [repark-semantics-spark](repark-semantics-spark/map.md) | 3 analysis | A1 |
| [repark-testkit](repark-testkit/map.md) | beside the rings | F6 |
| [repark-bridge-datafusion](repark-bridge-datafusion/map.md) | beside the rings | B1b-2a |
| [repark-fn-numeric](repark-fn-numeric/map.md) | 5 execution | FN1 |
| [repark-fn-string](repark-fn-string/map.md) | 5 execution | FN1 |
| [repark-fn-datetime](repark-fn-datetime/map.md) | 5 execution | FN1 |
| [repark-fn-nested](repark-fn-nested/map.md) | 5 execution | FN1 |
| [repark-fn-semi](repark-fn-semi/map.md) | 5 execution | FN1 |
| [repark-fn-cast](repark-fn-cast/map.md) | 5 execution | FN1 |
| [repark-fn-aggregate](repark-fn-aggregate/map.md) | 5 execution | FN1 |

DAG: `repark-core → {repark-iceberg, repark-common}`, `repark-iceberg → repark-common`,
`repark-connect → repark-common` (C-1; C-2 adds `repark-core → repark-connect` and its
policy row with the providers, R-14);
`repark-functions → repark-common` (tier 3; it also depends on the fork's `iceberg` crate; speaks `datafusion::error::Result`);
`repark-ta → repark-core` **only under the `datafusion` feature** (the `TaExtension` wrapper — the
kernel core stays dependency-light); `repark-spark → {repark-core, repark-iceberg,
repark-functions, repark-ta}` (tier-3 door; same-tier edges to repark-functions and repark-ta are
legal); `repark-sql → {repark-core, repark-iceberg, repark-common, repark-functions}` (the other
tier-3 door; `repark-functions` is F-Y10-1 C-003 integer overflow at AnsiDialect session build);
`repark-ml` is a tier-3 leaf with no internal deps at all (pure math + accumulators — the PyO3
binding is what streams rows into it); `repark-distributed → repark-core` (tier-3 runtime; Ballista
is optional behind `cluster`); `repark-python → {repark-core, repark-functions, repark-ta`
(feature `datafusion`), repark-spark, repark-ml}` — five edges, tier 4 reaching down, plus the two
**deliberate non-edges** review enforces (design §2.2): no `repark-sql` (zero ANSI surface from
Python) and no `repark-iceberg` (the binding reaches Iceberg only through `ReparkSession` and SQL
text). Its `repark-common` edge is **dev-only** (the EC-1 type-identity guard) — declared in the
policy as a `dev` edge, so it is visible and reasoned about, but exempt from the layering rule
(a test-only edge is not a layering statement).
**There is no door→door edge, ever** (design §1): the two doors share machinery only through
tiers 0–1, which is what keeps each free to have its own grammar. The one crossing —
`repark-sql → repark-spark`, the cross-door test protocol — is declared `dev`; the same edge as
`normal` is exactly what the policy forbids.

> **The dependency-policy SSOT is
> [`../scripts/check_crate_dag.py`](../scripts/check_crate_dag.py)** — it holds the tier map,
> the crate **roles**, and the **explicit allowed-edge table** (every internal edge with the
> dependency KINDS it may take: `normal` / `optional` / `dev` / `build`). Enforced by
> `make check-crate-dag`, and crate-root thinness by `make check-lib-rs`, both in the `make ci`
> chain and the pre-commit hook. The rules: every internal edge must be **declared** with its
> kind and a reason (a new same-tier edge reds until it is); no door → door edge outside `dev`;
> nothing depends on the bindings crate; `repark-common` depends on nothing internal; a
> capability crate never depends on a door; and no PRODUCT edge points at a **strictly higher**
> tier (same-tier edges are allowed). The prose above is **orientation only** — read the script
> for the truth, and when adding a crate or an edge, change the script, not this file. Each
> crate's path / layer / delivery status is additionally declared in
> [`../repo-manifest.toml`](../repo-manifest.toml), whose `layer` values `make check-manifest`
> cross-checks against this same script.

> **Internal deps are declared once, in the root `[workspace.dependencies]`**, each as
> `{ path = …, version = "0.0.0", default-features = false }`; members write
> `repark-x.workspace = true` and add only their own `features = [...]`.
> `default-features = false` is deliberate and load-bearing: **a new internal `default` feature
> will NOT reach consumers automatically** — make it opt-in at the consuming manifest. Adding it
> later would be a workspace-wide breaking change (rust-lang/cargo#11329), so it is set now
> while the internal feature surface is empty. The `version` matches `[workspace.package]` and
> is forward-compat only — the workspace is `publish = false`.

## I want to...

| ...do this | go to |
|---|---|
| Add an error variant / shared seed type | [repark-common/map.md](repark-common/map.md) |
| Catalog wiring / MERGE / append / overwrite / ALTER | [repark-iceberg/map.md](repark-iceberg/map.md) |
| Postgres / SQL Server connection settings or type maps | [repark-connect/map.md](repark-connect/map.md) |
| Add a `ReparkSession` method / session knob / reader | [repark-core/map.md](repark-core/map.md) |
| Add/fix a Spark function or date-shim UDF | [repark-functions/map.md](repark-functions/map.md) |
| Add / fix a TA indicator, or its SQL window UDF | [repark-ta/map.md](repark-ta/map.md) |
| Spark-SQL statement routing / dialect / extension | [repark-spark/map.md](repark-spark/map.md) |
| Change an ML solver / estimator kernel | [repark-ml/map.md](repark-ml/map.md) |
| Add/change a Python-visible method, class or exception | [repark-python/map.md](repark-python/map.md) |
| See where the next crates land | `../docs/design/session-api.md` |
| Work in an engine crate | its `map.md` (the contract), then [../docs/engine/build-plan.md](../docs/engine/build-plan.md) |

## Pointers

- Up: [../map.md](../map.md)
- Architecture (crate DAG + the three runtime flows): [../ARCHITECTURE.md](../ARCHITECTURE.md).
- Each crate-root `map.md` of a shipping crate carries a standardized `## Component contract` section (Owns /
  Does-not-own / inputs / outputs / lifecycle / allowed deps / failure model / extension points /
  test strategy / limitations) — the per-crate contract detail ARCHITECTURE.md indexes. An engine
  crate's `CONTRACT.md` is its contract.

## Debug

| Symptom | First check |
|---|---|
| `unsafe` lint error | Only `repark-python` may use `unsafe`; move FFI there |
| `cargo test --all-features` fails to link | Never use `--all-features`: it turns on `repark-python`'s `extension-module`, which tells PyO3 not to link libpython — see [repark-python/map.md#debug](repark-python/map.md) |
| Version-resolution conflict | Pin one DataFusion across `datafusion`/`datafusion-spark`/`iceberg*` (see DEVELOPMENT.md "Version-pin contract") |
| `crate-dag: layering inversion` | A new dep points UP a tier — see [../scripts/map.md#debug](../scripts/map.md) |

First checks: `cargo clippy --workspace --all-targets -- -D warnings`. Escalate to:
[../map.md#debug](../map.md).
