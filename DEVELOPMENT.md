# DEVELOPMENT.md — build, test, verify

The contributor how-to: local setup, the `make` targets that matter, formatting, the CI surface, and
troubleshooting. For the rules that govern a change read [AGENTS.md](AGENTS.md); for the testing
contract read [docs/testing.md](docs/testing.md) (this file does not restate it); for current state
read [STATUS.md](STATUS.md).

## Prerequisites

- **Rust** — the exact toolchain is pinned in [`rust-toolchain.toml`](rust-toolchain.toml); with
  `rustup` installed it is provisioned automatically on first `cargo` invocation (channel +
  `rustfmt` + `clippy`). Do not override the channel; bump it only in lockstep with the
  DataFusion/iceberg pin.
- **Python ≥ 3.12** — the version floor is in [`.python-version`](.python-version). The Python
  side is a [uv](https://docs.astral.sh/uv/) workspace; install `uv` and it manages the virtualenv
  and the locked dependencies (`uv.lock` is checked in and validated, never rewritten, by
  `uv lock --locked`).
- **maturin** — builds the PyO3 wheel / editable native module. It is invoked through `uvx` at a
  pinned version by the Makefile, so no separate install is required for the `make` targets.
- Linters/formatters (ruff, taplo, typos, zizmor) and the security tools (cargo-deny, cargo-audit,
  pip-audit) are all run at pinned versions by the Makefile via `uvx` / install-action — they
  never silently skip locally, and their pins match the workflow pins exactly.
- **cargo-nextest** — the Rust test runner behind `make test`, pinned as `NEXTEST_VERSION` in the
  Makefile. `make rust-test` runs `cargo install cargo-nextest --locked` at that version when the
  installed one differs; CI installs the same version with `taiki-e/install-action`.
- **Docker, only for the live database tier** — `make pg-up` starts one disposable Postgres
  from [`scripts/dev/pg/compose.yaml`](scripts/dev/pg/compose.yaml) through the stock
  `docker compose` client, bounded to two cores and two gigabytes, on a random localhost port;
  `make pg-down` removes it with its volume. Any daemon works — Desktop, Engine or rootless; set
  `DOCKER_HOST` when yours is not the default. A box that also runs agents should use rootless
  Docker under a cgroup slice so test containers share the agents' CPU and memory cap. Nothing in
  `verify` or `preflight` needs Docker; the live-database cells skip when `REPARK_PG_URL` is unset.

No JVM is needed for the normal build/test/verify loop. A Java 17 home is needed **only** for
`make parity-live` (re-deriving Spark goldens from real Spark).
The Spark door parses floating-point SQL literals (e.g. `1.5`) as DECIMAL, matching Spark (`datafusion.sql_parser.parse_float_as_decimal=true`); the ANSI door is unchanged.

## The commands that matter

`make help` lists every target. The ones you will use:

| Command | What it does |
|---|---|
| `make ci` | **The canonical fast gate.** fmt-check + clippy + panic/async bans + crate dependency policy + lib.rs thinness + Rust source file-size (`scripts/check_rust_file_size.py`) + Python source file-size and facade thinness (`scripts/check_lib_py.py`) + structural manifest + the `unsafe` register (`scripts/check_unsafe_register.py`) + `cargo check` + ruff lint/format + uv-lock check + toml + spell. The Python suites run outside `make ci`: the parity harness as `make py-test` (isolated `uv` env, no native build; it carries the CAP-1 and REG-1 mirror pins, so a ceiling ratchet or a registry-prose edit reds locally instead of on the PR), and the facade suite as `make py-test-facade`. CI runs the parity harness in its Python job and the facade suite in its smoke workflow (`smoke.yml`). Mirrors the CI `ci.yml` job. |
| `make test` | The **Rust workspace** suite — `cargo nextest run --locked --workspace` minus the engine crates (the `--exclude` list `scripts/check_crate_dag.py --engine-excludes` prints), then `scripts/run_doctests.py`, which runs `cargo test --locked --workspace --doc` with the same exclusions only when a doctest exists, because nextest does not run doctests — and that is deliberately all of it. nextest runs every test in its own process, across all cores and every test binary at once, and reports every failure in one run; its profile is [.config/nextest.toml](.config/nextest.toml), with the reasons in [.config/map.md](.config/map.md) (CI-SPEED-B, 2026-10-18). The Python suites need something the Rust runner cannot give them (see below). |
| `make engine-check` | fmt, clippy (the `rust-clippy` and `rust-panic-ban` lint sets) and nextest over the engine crates of [docs/engine/](docs/engine/map.md); `CRATE=<name>` for one, `ENGINE_SET=bridge` for the DataFusion bridge crate alone, `ENGINE_SET=without-bridge` for every other engine crate (`scripts/check_crate_dag.py --engine-packages --bridge` and `--without-bridge` print the two lists). CI runs the same three targets in two jobs with their own caches: ci.yml's `engine crates (fmt + clippy + test)` with `ENGINE_SET=without-bridge` and `engine bridge crate (fmt + clippy + test)` with `ENGINE_SET=bridge`; the required `Rust test (workspace)` check fails when either should have run and did not succeed. |
| `make verify` | `ci` + `test` — full local verification. **A change is not done until `make verify` is green** and each touched directory's `map.md`, where one exists, is current. |
| `make py-test-facade` | The **facade** suite (`python/repark/tests`) against the real native module: provisions the four declared extras (`numpy`, `pandas`, `polars`, `ml-ext`) from `uv.lock`, runs `maturin develop --profile ci` (the profile the CI wheel is built with; measured 2026-10-18 on this suite: 24 min under eight workers against 69 min for the debug build; `FACADE_PROFILE=dev` restores the debug build), then pytest under sixteen `pytest-xdist` workers (`-n $(FACADE_WORKERS)`, default 16, with `--dist loadgroup --maxschedchunk=8`; measured 2026-10-19: 6:41 against 23:53 under eight `load` workers; the worker plugin comes from the root `dev` group). Run it when you touch the facade — `make verify` does not. |
| `make py-test` | The **parity** harness (`python/repark-parity/tests`) — pyarrow + pydantic (PYC-4), no native build, no JVM. Mirrors the CI step. |
| `make py-test-parity-cap` | The CAP-1 size-gate pins file alone (`python/repark-parity/tests/test_cap_1_source_file_line_cap.py`) in the same isolated `uv` env as `make py-test` — measured 1.4 s at PREFLIGHT-PARITY-1 (2026-09-09). A gate row that drifts from its file reds here, in `preflight`, instead of on CI's Python job (#427). |
| `make py-test-facade-fast` | `make py-test-facade` with `-m "not slow"`: skips the 19 files marked `slow` (each over 30 s of suite time, together 82 % of the wall; 89 s against 739 s at 16 workers when measured 2026-10-19). Not in `preflight`; CI (`smoke.yml`) and `make py-test-facade` run everything. |
| `make py-test-dbt` | The **dbt-adapter** suite (`python/dbt-repark/tests`) — provisions `dbt-core` + `dbt-spark` at their pinned versions and runs against the native module `py-test-facade` builds. In `preflight`, not in `ci` (`ci` is native-build-free). No CI job runs it yet; see below. |
| `make preflight` | The pre-PR gate: `verify` + the facade suite (`make py-test-facade`) + the CAP-1 size-gate pins (`make py-test-parity-cap`) + the dbt-adapter suite (`make py-test-dbt`) + the security/workflow gates CI also runs. Roster: ["Gate roster"](#gate-roster) below. |
| `make format` | Autoformat Rust + Python (`cargo fmt`, `ruff format`). |
| `make lint` | Clippy `-D warnings` + ruff (autofix Python). |
| `make develop` | Build + install the native module editable into the root `.venv` (`maturin develop`), for exercising the Python facade against real compiled code. |
| `make build-wheel` | Build the release wheel with maturin. |
| `make install-hooks` | Wire the pre-commit hook (map.md lockstep warning + map.md link validity + crate dependency policy + thinness guards + rust file-size + docstring presence + structural manifest + fmt/taplo/typos). Do this once per clone. |
| `make check-map-md` | The map.md **lockstep** advisory over the pull-request diff (`BASE ?= origin/main`): an added or renamed code file whose directory's `map.md` is not touched in the same branch diff prints a `WARNING:` (a modified or deleted file does not, nor does a file under `task/wo/`), and the target exits 0 in both modes. Lockstep is review, not a gate; the map gates are `make check-map-sync` (below) and `make check-map-size`. CI runs it as ci.yml's `map.md guard` step. |
| `make check-map-sync` | The map.md **content** guard: every relative link in every tracked `map.md` resolves, and no two list rows in one map share a first link (`duplicate row` — the shape a `merge=union` resolution leaves behind). Measured n=5 median **0.08 s** over 143 maps, so it is on pre-commit. The coverage rule (every mappable file mentioned by its directory's map) is behind `--strict` and **not** armed — 24 pre-existing findings at 2026-08-22, a floor rather than an exact debt; run `python3 scripts/sync_map_md.py --check --strict` by hand. |
| `make check-map-size` | The map.md **size** ratchet: a tracked map over its line or byte ceiling fails unless it has a row in `scripts/check_map_size.py`. The row is a ceiling: growth past it fails and shrinkage passes. `--update-baselines`, the baseline update at each release tag, lowers a row or deletes it, raises one only by main's growth since the row was committed, and refuses other growth and a new violator. The ledger-bin maps and the archive-month maps are exempt lifecycle inventories. It runs in `make ci` and in ci.yml's `map.md size ratchet guard` step. |
| `make check-python-conventions` | The Python conventions guard on its own: no `def` nested inside a `def`, no `dataclasses`/`attrs` import. Re-measured at PYC-5: n=5 median **0.996 s** (max 1.011 s) over 164 files — at the sub-second hook budget line, with the max already over it, so it is **not** on pre-commit; dual-wired `make ci` + CI. |
| `make check-docstring-presence` | Public-docstring presence (`D101`/`D102`/`D103`/`D105`/`D107`) with a per-file ratchet. Style `D` is declined. Seeded 2026-08-22 at **136** findings across **39** files (tests excluded). n=5 median **0.13 s**, so it **is** on pre-commit; dual-wired `make ci` + CI. |
| `make check-example-coverage` | 1.1 (was v0.7) public-surface example drift gate. AST-enumerates ten doors — `F.*`, DataFrame, TA, reader-writer, session, Column, Window/WindowSpec, Catalog, `types` + Row, `ml` — compares `docs/examples` `COVERS` (must be used in the script) to the backlog and exceptions ratchets, executes examples when `repark._native` imports. Dual-wired ci.yml python job; wheels.yml smoke runs `--require-execute`. Seeded 2026-08-31 at 763 names / 742 backlog; widened by EX-1 the same day to **913** names, **892** backlog, **2** exceptions. In `make ci`. |
| `make check-docs-links` | The **markdown link gate** over every tracked `*.md`: each inline relative link (`[t](p)`, `[t](p#anchor)`) resolves to a tracked file relative to the linking file (a directory by anything tracked beneath it), an anchor matches the target's GitHub-style heading slug (lower-case, spaces to `-`, punctuation dropped, duplicates suffixed `-1`), and `docs:` evidence cells under `task/ledgers/**` follow the same rule with repo-root-relative paths. `http(s)` links, bare `#fragments` and anchors into non-markdown targets are out of scope. One line per broken link `path:line: <link> -> <reason>`, exit 1; the counts of files and links checked print on exit 0. Whole-tree run measured **0.82 s** (692 files, 4478 links, 2026-09-09). The measured baseline of pre-existing broken links lives in `scripts/docs_links_allowlist.txt`, one `path:link` entry per line — the line number is not part of the key, so an unrelated edit that shifts lines never reds the gate, and two identical broken links in one file collapse to one entry (D-9, 2026-09-09) — ratchet down only: an entry that matched no finding is itself a gate failure, so a fixed link takes its row away (D-8, 2026-09-09). In `make ci` beside `check-docs-compaction`, so it runs in `make preflight` through `verify` (DOCS-LINKS-1), and dual-wired into `ci.yml`'s guards job beside `check_docs_compaction` (RF-8, 2026-09-10). |

### Test-command discipline (hard)

Run the workspace suite through `make test`: `cargo nextest run --locked --workspace` without the engine crates, then
`scripts/run_doctests.py`, the doctest run when a doctest exists (CI speed packet 4). One crate is still
`cargo test -p <crate>` or `cargo nextest run -p <crate>`. **Never `--all-features`:** the
all-features flag turns on `repark-python`'s `extension-module`, which tells PyO3 not to link
libpython and breaks a standalone test binary. The Makefile, CI, and this rule all agree. See
[docs/testing.md](docs/testing.md) and ["PyO3 build notes"](#pyo3-build-notes) below. The cdylib is
validated separately via the maturin wheel + an import smoke test, not via `cargo test`.

**Where each suite runs.** `make test` (and so `make verify`) is JVM-free and native-build-free on
purpose, which is why it covers the **Rust workspace only** — not because the Python side is
unfinished. The **facade** suite needs the compiled native module, so it lives behind a build
step: locally `make py-test-facade`, and in CI the `wheels.yml` **smoke** job, which runs that same
suite against the *packaged wheel* with the four extras installed (a facade regression must not
pass CI on an import smoke alone). The **parity** harness runs in `ci.yml` (and `make py-test`).
Since PREFLIGHT-PARITY-1 (2026-09-09), `preflight` also runs the CAP-1 file alone as
`make py-test-parity-cap` (the source-size gates' behavioural pins), so a gate row that
lags its file cannot pass the pre-PR gate locally.
The **live-Spark oracle** tier needs a JVM: `make parity-live` / `parity-live.yml` only.
The **dbt-adapter** suite (`python/dbt-repark/tests`, DBT-1, 2026-09-04) needs the native module
and `dbt-core`, so it sits beside the facade suite in `preflight` as `make py-test-dbt`; **no CI
job runs it yet**, and the wiring it wants is recorded in
[task/ledgers/completed/dbt-1-adapter-ledger.md](task/ledgers/archive/2026-09/2026-09-11-dbt-1-adapter-ledger.md) §9.

**Facade suite layout.** Since FACADE-TESTS-LAYOUT-1 (2026-10-19) `python/repark/tests` is split
into thirteen subsystem directories (`iceberg/`, `writes/`, `timestamps/`, `types/`,
`functions/`, `dataframe/`, `resolution/`, `sql/`, `session/`, `io/`, `perf/`, `parity/`, `ml/`),
each with its own `map.md`; the charters and placement rules live in
[python/repark/tests/map.md](python/repark/tests/map.md) "Layout". Every per-merge runner collects
the tree recursively (`make py-test-facade` and the `smoke` shards, which list files with
`find python/repark/tests -name 'test_*.py'`; `parity-live.yml` runs only the live modules of
`scripts/parity_live_shards.tsv`), and one directory runs alone as
`pytest python/repark/tests/<dir>`. A new test goes in the directory of the subsystem it pins; a
new subsystem is a new directory with its own `map.md`.

The testing **contract** (tests land in the same commit as the code; test-per-change; the
entry-point matrix; divergence-class claims) is in [docs/testing.md](docs/testing.md) — read it
before any code change.

## Gate roster

Run the smallest test that demonstrates the change, then use the checks below.
Keep results and known gaps with the pull request. No separate work order,
role assignment or ledger is required. The [current objective](STATUS.md#now)
and [roadmap](ROADMAP.md) guide work between explicit requests.

- `make verify` covers lint, format, clippy and the **Rust** tests. It is Rust-only on purpose
  (inner-loop speed); it does **not** build the native module. See [docs/testing.md](docs/testing.md).
- `make py-test` runs the parity harness and tooling tests. Use the
  [wheel qualification suite](python/repark-parity/src/repark_parity/safety/map.md)
  to replay suspect behavior against a candidate wheel.
- `make check-history` preserves completed and archived evidence. Historical
  records in `task/` and `briefs/` describe earlier decisions and procedures.
- `make preflight` — `verify` plus the facade suite (`make py-test-facade`, which carries the
  live-mirror gate) plus the security/workflow gates CI also runs — mirrors that roster for a
  developer with a box to spare. `make ci` is the canonical fast gate.
- Tool versions are pinned identically in the Makefile and the workflows, and CI-enforced tools
  never silently skip locally (uvx provisions the pinned tool on demand).

### Mechanical structure gates

The Makefile and CI run the following checks unless noted otherwise.

- *Panic + async bans* (`clippy.toml` `disallowed-methods`): no `unwrap`/`expect` in prod
  (`with_context()?` / `.ok_or_else(…)?`). Escape = per-call-site
  `#[expect(clippy::disallowed_methods, reason = …)]` stating the lifecycle; never a
  file/crate-wide allow. One recorded module-scoped `#![expect]` exists — the binding's
  exception-taxonomy module (a per-call-site `#[expect]` cannot reach inside
  `pyo3::create_exception!`; [proof](docs/history/port-v2/p3c-binding-ledger.md) P-4/P-5).
- *Crate dependency policy* (`scripts/check_crate_dag.py`) — SSOT for the tier map, crate roles,
  the engine ring map and the allowed-edge table.
- *Engine rule gates* (`scripts/check_engine_datafusion.py`, `check_engine_match_arms.py`,
  `check_engine_state.py`, `check_engine_size.py`; engine unit F0) — rules 6, 9, 7, 4 and 12 of
  [docs/engine/architecture.md](docs/engine/architecture.md) over the engine crates; each fails on
  a seeded violation in `python/repark-parity/tests/test_engine_gates.py`. *Crate-root manifests* (`scripts/check_lib_rs.py`) — ceilings +
  EXCEPTIONS.
- *Python source file-size + facade thinness* (`scripts/check_lib_py.py`) — exact-baseline
  ceilings cover Python source under `python/` and `scripts/`; the facade-only no-stub rule
  requires a re-export-only module to open its docstring with `re-export binding`.
- *Rust file-size* (`scripts/check_rust_file_size.py`) — default ceiling + EXCEPTIONS, ratchet
  DOWN only. Both source-size gates fail on growth and on an unrecorded shrink so exception
  baselines remain exact.
- *Python conventions* (`scripts/check_python_conventions.py`) — type coverage is Ruff `ANN`;
  naming is review.
- *Structural truth* (`repo-manifest.toml` + `scripts/check_manifest.py`) — a MIRROR of the
  crate-DAG SSOT; it checks hand-written maps and never writes one.
- *Vendored Iceberg* (`scripts/check_iceberg_vendor.py`) — every file under `vendor/iceberg-rust/`
  matches its recorded SHA-256 and mode. The clippy, panic-ban, rustfmt and file-size gates do not
  cover that tree; the `unsafe_code` lint does (see "Formatting + house style").
- *`unsafe` register* (`scripts/check_unsafe_register.py`) — every `unsafe` block, function, impl
  and `#[unsafe(...)]` attribute outside test code (a crate's `src/` and `build.rs`, without the
  modules behind `cfg(test)`) has a row in the `UNSAFE.md` beside its crate's `Cargo.toml`, with the
  condition it relies on, and every row points at one. It reads RePark's crates and the vendored
  ones. Only `repark-python` holds `unsafe` code today ([its register](crates/repark-python/UNSAFE.md)).
- *parity-live dual-wire* (`scripts/check_parity_live_dual_wire.py`) — the `make` target and the
  workflow compared on load-bearing tokens, and every live facade test module in exactly one
  shard; fail-closed on a parse miss.

## PyO3 build notes

Moved from `AGENTS.md` on 2026-12-06.

- The cdylib's `extension-module` feature is **off by default**; it is enabled only when
  maturin builds the wheel.
- Therefore the test command is **`cargo test --workspace`**, never the flag that enables every
  feature — that would turn on `extension-module`, which tells PyO3 not to link libpython and
  breaks a standalone test binary. CI, the Makefile, and this rule all agree.
- PyO3's build script needs an interpreter; linking `cargo test` needs `libpython3.x.so` present.

## Version-pin contract

Moved from `AGENTS.md` on 2026-12-06.

Pin **one** DataFusion version across `datafusion` + `datafusion-spark` + `iceberg*`.
**The live `Cargo.toml` is the SSOT for every pin** — prose tables are orientation only; verify against
`Cargo.toml` before ANY family bump. The `iceberg*` family is the **owned fork**, vendored under
`vendor/iceberg-rust/` and consumed through five `path` entries in `[patch.crates-io]`. It is a
Cargo workspace of its own, excluded from RePark's, and
[PROVENANCE.md](vendor/iceberg-rust/PROVENANCE.md) names its source commit. A "bump" moves its
workspace manifest together with `datafusion` + `datafusion-spark` + `arrow*`/`parquet` +
`rust-toolchain.toml`, re-resolving with `cargo update`. `Cargo.lock` is checked in. Upstream
family bumps are **skipped** until the vendored code moves its base — record a dated take/skip
decision per release. Never merge a Dependabot PR that bundles a safe bump with a
DataFusion/arrow family major — split it.

`make check-iceberg-vendor` fails when a vendored file differs from
`vendor/iceberg-rust/MANIFEST.sha256`. A deliberate change records its reason in PROVENANCE.md and
the new hashes with `python3 scripts/check_iceberg_vendor.py --write`. The vendored crates' own
tests run in `iceberg-vendor.yml`; PROVENANCE.md has the local commands.

**Every change to the vendored code also re-verifies what we built on top of it.** The duties (and
the defects that motivate them) live on the crate that owns the code:
[crates/repark-iceberg/map.md](crates/repark-iceberg/map.md) "Known limitations".

## Resource discipline — disk and artifacts

Moved from `AGENTS.md` on 2026-12-06.

Builds, test runs, coverage, and per-unit worktrees are the largest consumers of disk here, and a
disk that fills halts a campaign mid-unit.

- **Check free space before you spend it** — before creating a worktree, and before any
  artifact-heavy command.
- **Re-check at phase boundaries** and before broad validation. If the remaining space may not
  safely carry the next command, stop and reclaim task-owned artifacts — never start the command
  hoping it fits.
- **Cleanup is scoped.** Remove the generated artifacts *this* task created, once unneeded.
  **Never delete another task's worktree, and never delete uncommitted files.**
- **Share caches instead of duplicating them** across worktrees where the tool allows it.
- **Report it at handoff:** the disk checks you ran, the cleanup you performed, and any worktree or
  artifact you deliberately kept, with the reason it is still needed.

## Formatting + house style

- **Rust:** rustfmt `max_width = 100`, edition 2024 (`rustfmt.toml`); one blank line between
  top-level items; clippy `all` + `pedantic`, `-D warnings`; `unsafe_code = "forbid"` everywhere
  except `repark-python`. The vendored Iceberg workspace forbids it too, in its own build and when
  RePark builds its crates by path; `iceberg-datafusion` forbids it in its library and denies it in
  its tests, two of which allow it. Keep existing section banners and use the per-crate maps.
- **Python:** ruff lint + format, `line-length = 100`; type hints on every signature; Pydantic v2
  for structured config; `pathlib`; `logging` not `print`; never a bare `except`.
- **TOML:** taplo format + lint. **Spelling:** typos (domain vocabulary is allow-listed in
  `.typos.toml`).

## The CI surface

Open feature and fix PRs against `staging`. After integration checks pass, open a
PR from `staging` to `main` and run the same checks again. Preserve branch history
when promoting so the next promotion contains only new work. A push to `staging`
does not publish a wheel or run live AWS tests.

CI mirrors the local gates at identical tool pins. Tier-1 (runs on every PR, no cloud creds):

- `ci.yml` — the `make ci` chain (fmt, clippy, panic/async bans, crate dependency policy,
  thinness, structural manifest, `cargo check`, ruff, uv-lock, toml, spell) plus the workspace
  tests (compiled once by `make rust-test-archive`, run in eight `make rust-test-partition`
  jobs; a change that only Rust tests read runs `make rust-test-reads` instead) and the Python
  parity step, and the engine crates' own two jobs (the DataFusion bridge
  crate alone, every other engine crate in the second), which a change under an engine crate
  runs instead of the old Rust and wheel jobs.
- `cluster-nightly.yml` — `make rust-test-cluster` (the `cluster` feature), nightly from `main`
  against `staging` and by `workflow_dispatch`. Not a pull-request check (D24).
- `timing-wheel.yml` — one release wheel for Linux x86-64
  (`maturin build --release --locked --jobs 2`, no cache), kept 14 days as the artifact
  `timing-wheel-manylinux-x86_64` with `commit.txt` (the commit built, then its parents) and
  `sha256.txt`. It runs on every push to `staging` that changes product code, on a pull request
  when the label `timing-wheel` is put on it (it then builds the pull request merged into its
  base), and by `workflow_dispatch` once the file is on `main`. It holds no secret and publishes
  nothing. It exists so that a change is timed against its base without a release build on the
  workstation: time two wheels of this workflow against each other, never one of them against a
  wheel built elsewhere, and never a wheel of the `ci` profile. Its first two runs died in the
  build with no compiler error, the first less than two minutes after four compiler processes had
  started on large crates. The job therefore compiles with two, adds swap first and prints the free
  memory every 30 seconds, so that the next failure can be read. Not a required check.
- `iceberg-vendor.yml` — the vendored Iceberg crates' own tests, only when `vendor/iceberg-rust/`
  changes. Not a required check.
- `taplo.yml`, `typos.yml`, `zizmor.yml` (workflow linter, blocking), `cargo-deny.yml`,
  `pip-audit.yml` — the format/lint/security panels `make preflight` also runs.

Tier-2 (live AWS / real Spark) **never runs against unmerged code** — nightly on `main` and manual
`workflow_dispatch` only, via OIDC role assumption, no self-hosted runners: `aws-acceptance.yml`,
`parity-live.yml`, and `wheels.yml` (release wheels). See [.github/map.md](.github/map.md).

## Promotion

`staging` goes to `main` by a pull request merged with a merge commit, so the next
promotion contains only new work. [AGENTS.md](AGENTS.md#who-decides) says who may
promote and under which conditions. Its terms mean:

- **The candidate checks.** Every row under "What was run" in the last candidate
  record, which [STATUS.md](STATUS.md#now) links, run again on the `staging` commit
  to be promoted, with the results in a new record beside it. They pass when no test
  fails and no row is worse than in the last record: no count of equal cells falls and
  no new difference from Spark appears. A row that cannot be run is named under "What
  was not checked" with the reason. Someone who did not write the record reads it
  before the promotion, and a row left out blocks the promotion unless that reader
  accepts its reason.
- **A regression from the batch.** A defect that the candidate has and the last
  promoted commit does not, whenever it is found. The record lists it under "Open
  defects".
- **The AWS acceptance set.** The runs that
  [the AWS runbook](docs/tier2-aws.md#10-the-acceptance-set-after-a-promotion) lists,
  on the new `main`.

## Troubleshooting

| Symptom | First check |
|---|---|
| `cargo test --all-features` fails to link (libpython) | Never use `--all-features`; use `cargo test --workspace`. See the discipline note above. |
| Pre-commit hook or `map.md guard` warns on map.md lockstep | The warning names a directory with an added or renamed code file whose `map.md` was not touched in the same pull request. It never blocks: ci.yml's `map.md guard` (`make check-map-md`) exits 0 in both modes. The gates are `make check-map-sync` and `make check-map-size`. `make install-hooks` if the hook is not wired. |
| `map-sync: … dead link` | A `map.md` points at a path that moved or was deleted. Repoint the link, or `python3 scripts/sync_map_md.py --fix` when the whole list row should go (mechanical only — it never writes a description). |
| `python-conventions: FAIL` | A `def` inside a `def`, or a `dataclasses`/`attrs` import. Lift the function to module or class level, or add an inline `# nested-def: <reason>` pragma if it is one of the three sanctioned cases; use a Pydantic `BaseModel` instead of a `dataclass`. The EXCEPTIONS tables in `scripts/check_python_conventions.py` ratchet **down** only. |
| `docstring-presence: FAIL` | A new undocumented public function/class/method/`__init__`/magic method, or a file that grew past its ceiling. Add a Google-style docstring, or add/raise a row in `scripts/check_docstring_presence.py` `EXCEPTIONS` with a reason (ceilings ratchet **down** only). Tests are out of scope. Style `D` is declined. |
| `crate-dag: layering inversion` | A new dependency points up a tier — see `scripts/check_crate_dag.py` (the SSOT) and [crates/map.md](crates/map.md). |
| `undeclared dependency edge` / `dependency kind not permitted` (the crate-DAG guard) | Every internal edge is declared with its kind (`normal`/`optional`/`dev`/`build`) in `scripts/check_crate_dag.py` `ALLOWED_EDGES`; add the row with a reason, or drop the dependency. |
| `manifest: FAIL` | `repo-manifest.toml` disagrees with reality — a Cargo member is undeclared, a declared doc or `make` target is gone, STATUS.md moved the milestone, or a crate map lags. `make check-manifest` names the field. |
| `unsafe` lint fires | Only `repark-python` may use `unsafe`; keep FFI there and give each block a row in [its register](crates/repark-python/UNSAFE.md). |
| `unsafe-register: FAIL` | An `unsafe` block outside test code has no row in its crate's `UNSAFE.md`, or a row names a function that holds fewer `unsafe` blocks than it has rows. Add the row with the condition the block relies on, or delete the stale one. |
| `uv lock --locked` is RED | `uv.lock` lags a `pyproject.toml` floor bump — run `uv lock` and commit the result. |
| The facade suite is green but a polars / ML path was never exercised | The `.venv` is missing an extra, and `importorskip` turns a missing extra into a silent **skip**. `make py-test-facade` provisions all four (`numpy`, `pandas`, `polars`, `ml-ext`) from `uv.lock`; a bare `uv sync` provisions only the root `dev` group. Compare the polars/ML skip *deltas* against the recorded full-extras cohort ([docs/port/census.md](docs/port/census.md) §4) — a developer `.venv` also carries the `dev` group's duckdb, which §4 requires absent, so the absolute counts will differ by those sites; the extras delta is the load-bearing number. |
| A lint passes locally but fails in CI (or vice-versa) | Tool pins drifted — Makefile pins must equal the workflow pins; bump both in one change. |
| PyO3 build can't find Python | `.cargo/config.toml` sets `PYO3_PYTHON`; confirm a `python3` with `libpython3.x` is on PATH. |

Escalate through the touched directory's `map.md` "Debug" section, then [AGENTS.md](AGENTS.md).
