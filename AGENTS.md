# AGENTS.md — the authoritative contributor contract

# OWNER RULING (2026-08-26) — NO CODE COMMENTS FROM ANTHROPIC MODELS

**EFFECTIVE IMMEDIATELY. ALL ANTHROPIC MODELS ARE HEREBY BANNED FROM MAKING COMMENTS IN THE CODE. THIS INCLUDES, FABLE, OPUS, SONNET AND HAIKU**

**AGAIN, IF YOU ARE FABLE, OPUS, SONNET OR HAIKU, DO NOT WRITE ANY COMMENTS**<br>
**IF YOU ARE FABLE, DO NOT WRITE ANY COMMENTS**<br>
**IF YOU ARE OPUS, DO NOT WRITE ANY COMMENTS**<br>
**IF YOU ARE SONNET, DO NOT WRITE ANY COMMENTS**<br>
**IF YOU ARE HAIKU, DO NOT WRITE ANY COMMENTS**<br>

**THIS INCLUDES ANY MODEL VERSION, EXAMPLE BEING OPUS 4.8 OR OPUS 5, EITHER ONE IS BANNED, IT DOESN'T MATTER**

*Adjustment (owner, 2026-08-26, same day):* the ban is on comments **in code** — Rust, Python, shell,
TOML, YAML and every other source file. **Markdown files may carry comments and explanatory prose**;
that is where a reason or a design note now lives — the directory's `map.md`; a
`pins: <unit>/C-NNN` binding lives in `task/ledgers/<bin>/<unit>-pins.md`, read by the
ledger-grammar gate (amended by the owner 2026-10-30). Condensation is held by review,
not by a gate: the `check-comment-density` ratchet was dropped before #247 merged; the file-size
ratchets are the mechanical gates, and a new file carries no comments.

Authorship is undetectable; review holds this rule. The gate preserves bytes. Required
docstrings, Rust banners, and invariant comments remain. No sweep.

# OWNER RULING (2026-10-17) — OPUS 5.0 IS BANNED FOREVER; OPUS MEANS OPUS 5.5

**EFFECTIVE IMMEDIATELY AND PERMANENTLY. NO AGENT, LANE, EXECUTOR, VERIFIER, SKETCHER OR CLERK RUNS ON OPUS 5.0. EVERY OPUS DISPATCH IS CLAUDE OPUS 5.5 (`claude-opus-5-5`) AND NOTHING ELSE.**

*Mechanics (owner, 2026-10-17, same night):* a brief, trailer, workflow, launcher or skill that names an
Opus model names `claude-opus-5-5`; the bare alias `opus` is allowed only where the tool resolves it to
that id, and the resolution is verified from the agent transcript, never from the brief. Two gates hold
it: `make check-model-ban` fails any tracked file that names a 5.0 Opus id, and `make check-owner-ruling`
preserves this block byte-for-byte in `AGENTS.md` and `CLAUDE.md`.

This is the **single authoritative project contract** for repark, for any contributor, human or
agent; it names no tool or model. A rule changes here or on the role card that carries it; other
files point, never restate. Adapters ([CLAUDE.md](CLAUDE.md), [.agents/](.agents/map.md)) carry no
authoritative facts. Sections that left this file on 2026-12-06 are indexed in
[.agents/roles/map.md](.agents/roles/map.md).

## Read first

Before your first action read this file and your role's card, nothing else; the card names what to
load next and what you never need. An adapter adds no second roster.

- [Orchestrator](.agents/roles/orchestrator.md): the governing session.
- [Builder](.agents/roles/builder.md): a unit or work order.
- [Verifier](.agents/roles/verifier.md): a critic or reviewer.
- [Clerk](.agents/roles/clerk.md): records-only work.
- A lookup or status question: [STATUS.md](STATUS.md) only.

## Precedence

The authority chain on any conflict, highest first; this is its single home.

> **AGENTS.md** and its role cards **>** [PROJECT.md](PROJECT.md) (intent) **>**
> [STATUS.md](STATUS.md) (state) **>** engineering conventions ([DEVELOPMENT.md](DEVELOPMENT.md),
> [docs/testing.md](docs/testing.md), [docs/writing.md](docs/writing.md), the
> [working method](.agents/skills/engineering-method/SKILL.md)) **>** [SEPMO](.agents/skills/sepmo/SKILL.md),
> how work flows only: on a conflict the contract wins and the conflict becomes a question (D1).

- **Semantic precedence** (owner, 2026-11-08): a behaviour question no brief settles follows the door's reference order in [PROJECT.md](PROJECT.md#semantic-precedence); measured cells only.

## What repark is

A pure-Rust, no-JVM single-node data engine with first-class Apache Iceberg support — two SQL
doors (native ANSI/Trino-style `repark.sql()`, Spark-dialect facade), DataFusion + Arrow, and an
**owned `iceberg-rust` fork**. Product intent: [README.md](README.md) / [PROJECT.md](PROJECT.md).
Current state: [STATUS.md](STATUS.md) — do not restate it here.

## Crate map

Where a change goes; detail in [ARCHITECTURE.md](ARCHITECTURE.md) and [crates/map.md](crates/map.md).
A planned crate (a `planned` row of [repo-manifest.toml](repo-manifest.toml), held by `make
check-manifest`) is never created ahead of its first unit.

- `repark-core`: lazy-frame IR, planning, optimizer hooks, `Session`
- `repark-common`: shared error types, the SQL surface registry
- `repark-iceberg`: catalogs, Iceberg DML, maintenance; adapter over the fork
- `repark-connect`: Postgres, MSSQL
- `repark-functions`: Spark-compatible function registry
- `repark-ta`: technical-analysis kernels
- `repark-sql`: ANSI SQL front end (native door)
- `repark-spark`: Spark semantics, function shims, the parity surface
- `repark-ml`: native estimator kernels
- `repark-distributed`: the distributed-execution seam
- `repark-python`: PyO3 bindings, a thin adapter
- `python/repark`: native lazy API, `repark.sql()`; `python/repark/spark`: the PySpark facade
- `python/dbt-repark`: the dbt adapter
- Planned: `repark-io` (CSV, Excel, JSON), `repark-cdc` (1.7), `repark-crawler` (1.7),
  `repark-spark-dialect` (the Spark SQL grammar)

## Hard rules (non-negotiable)

Each line names what holds it: review, or a `make` target in `make ci` and ci.yml whose script is
the SSOT; prose never restates a ceiling. Detail: [DEVELOPMENT.md](DEVELOPMENT.md#mechanical-structure-gates).

- **iceberg-rust is forked & owned**, a separate repo, **never vendored**; DataFusion is not forked. Review, [ADR-0001](docs/adr/0001-own-iceberg-fork.md).
- **Two honest SQL doors, no blended parser.** Review, [ADR-0002](docs/adr/0002-two-sql-doors.md).
- **Server-prep:** everything through `Session`; bindings are thin adapters. Review, [ADR-0004](docs/adr/0004-server-prep-disciplines.md).
- **Tests in the same commit as code**, on the entry-point matrix. Review, [docs/testing.md](docs/testing.md).
- **Maps are architecture-scoped** ([policy](docs/maps-policy.md)); pins live in `task/ledgers/<bin>/<unit>-pins.md`. `make check-map-sync`, `make check-map-size`, `make check-ledger-grammar`.
- **Documents follow their lifecycle class** ([clerk card](.agents/roles/clerk.md#markdown-document-lifecycle)). `make check-ledgers`, `make check-docs-compaction`, `make check-docs-links`.
- **Rust house style:** one-line comments, `// === name ===` stay, `thiserror`/`anyhow`, `tracing`. `make rust-fmt-check`, `make rust-clippy`.
- **No panics in prod** (`unwrap`/`expect`), and the async bans; escape per call site with `#[expect(…, reason)]`, never a file- or crate-wide allow. `make rust-panic-ban`.
- **`unsafe_code = "forbid"`** except `crates/repark-python` (PyO3). Workspace lints.
- **Crate DAG:** an undeclared edge, a promoted kind or a forbidden shape is red; writing it down cannot legalize it. `make check-crate-dag` (`scripts/check_crate_dag.py`); `make check-manifest` mirrors it.
- **Source size** ratchets down; growth and an unrecorded shrink fail. `make check-rust-file-size`, `make check-lib-rs`; Python source file-size + facade thinness: `make check-lib-py`.
- **Python:** type hints on every signature and public attribute; Pydantic v2, never `dataclasses`/`attrs`; no nested `def`; verb-phrase names; `pathlib`, `logging`, f-strings, no bare `except`. `make py-lint`, `make check-python-conventions` (**Not** on the pre-commit hook as of PYC-5: over the sub-second budget).
- **Public docstrings**, style `D` declined. `make check-docstring-presence`.
- **parity-live:** its `make` target and its workflow agree. `make check-parity-live-dual-wire`.
- **Tier-2 CI (live AWS) never runs against unmerged code**; OIDC only, no self-hosted runners, no secrets in tier-1 workflows. Review.

## Verify before "done"

`make verify`: a change is not done until it is green and each touched directory's `map.md`, where
one exists, is current. A delegated unit runs its scoped local gate and merges on CI's required
checks. Roster: [DEVELOPMENT.md](DEVELOPMENT.md#gate-roster).

## Safety — destructive / outward-facing operations

The engine touches AWS (Glue, S3 Tables, S3). **Never drop or delete a Glue table, an S3 Tables
table, or S3 data, and never mutate IAM, without explicit user action** — if such an operation
seems needed, stop and ask. AWS writes go only through the engine's sanctioned catalog/write paths
(`repark-iceberg`). **Commit or push only when the user asks.** These approval boundaries bind every
contributor and every unit; a unit may narrow them, never relax them.

## Sail, PySail and lakeserve

- **Sail / PySail / lakeserve** — no dependency, in code or build, ever: no manifest, lockfile, vendored copy, CI job or test. A unit that touches Spark semantics first reads how Sail handles it and cites the files. Both may be run as outside comparison engines in scratch. Porting their code needs the owner's word per piece and a NOTICE entry (owner, 2026-11-08 and 2026-12-05).
