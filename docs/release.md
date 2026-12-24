# Release engineering

`release.yml` is **wired and proven**: it fires on `v*` tags and publishes the wheel via trusted
publishing (OIDC), so no long-lived upload token lives in the repo or its secrets. Which versions
have shipped is [STATUS.md](../STATUS.md) "Release state" — not restated here. This page covers the registry-side contract and the standing deferrals.

Public ≠ released: the API-forever clock started at the first tagged PyPI release (2026-08-15),
not when the repo went public. Pre-1.0, the API can still move between tags.

## PyPI — trusted publishing (OIDC)

The `repark` project on PyPI publishes via [trusted
publishing](https://docs.pypi.org/trusted-publishers/): PyPI trusts short-lived OIDC tokens
minted by GitHub Actions for a specific repo + workflow, so no API token is stored anywhere.

Maintainer setup (registry-side, one-time — **done 2026-08-15**, recorded here so the wiring
stays auditable):

1. Log in to PyPI as the project owner and open the `repark` project → **Publishing**.
2. **Add a new publisher** with:
   - Publisher: **GitHub**
   - Owner: `TRO-Wolf`
   - Repository name: `repark`
   - Workflow name: `release.yml`
   - Environment: `release` (recommended — bind the publisher to a GitHub environment so
     publishing can carry required reviewers / deployment protection)
3. The `repark` project **already exists** on PyPI (the 0.0.1 name reservation — see
   [STATUS.md](../STATUS.md) "Release state"), so the publisher is added on the **existing
   project** (project → Settings → Publishing), not as a pending publisher — pending publishers
   are only for names that do not exist yet. *(Corrected 2026-08-09; the earlier wording
   described the pending-publisher flow.)*

The publishing job in `release.yml` needs `permissions: id-token: write` on the publish job only, and uses `pypa/gh-action-pypi-publish` (SHA-pinned, like every action here).

## crates.io — Trusted Publishing (DEFERRED — structurally blocked)

**Discovered 2026-08-14 at release-PR drafting:** the workspace sources the whole `iceberg*`
family from the owned fork via `[patch.crates-io]` (vendored by path). Cargo does not publish
patches: a crate uploaded to crates.io would resolve its `iceberg 0.9.1` dependency against
the REGISTRY release, which lacks the fork's write/commit surface — the published crates
would not compile the engine that repark actually is. PyPI is unaffected (the cdylib links
everything statically).

Unblock path (a later, deliberate decision — not release-blocking): publish the fork's
crates under owned names (e.g. `repark-iceberg-core`) and depend on those directly, or
upstream the fork surface. Until then, `release.yml` publishes the wheel only. The original
trusted-publishing steps below stand for whenever the unblock lands.

## Bootstrap tokens — revoke

Any upload tokens created to bootstrap the package names (one PyPI, one crates.io) are
**temporary**. Once trusted publishing is configured on both registries, revoke both tokens.
No registry token is ever stored as a GitHub Actions secret.

## Hard blockers (the first tag FAILS while any of these holds)

- **RESOLVED 2026-08-14 (#95):** `repark.sql` is no longer a module. The pyspark-alias package
  re-homed to `repark.spark` (with `repark.spark.sql` keeping same-object identity for the
  mechanical `pyspark` → `repark.spark` swap), and `repark.sql()` is the top-level ANSI-door
  callable. `python -c "import repark.sql"` fails; `release.yml` re-verifies this on every
  tag build (the import smoke fails the release if the alias package ever returns).

## Release checklist

1. Check [current blockers](../STATUS.md) and the [versioning policy](#versioning-policy).
   Obtain the owner's approval to release the exact candidate;
   [AGENTS.md](../AGENTS.md#who-decides) covers its promotion to `main`.
2. Match the workspace version, lockfile, release notes and status. Verify the
   merged tree against the reviewed revision and record candidate wheel digests.
3. A maintainer explicitly authorizes the annotated version tag. Pushing it
   triggers [release.yml](../.github/workflows/release.yml). Never move a published tag.
4. Check the workflow and registry artifacts, reconcile filenames and digests,
   and smoke-test the published package in a clean environment. Record the evidence
   and remaining limitations in [release state](../STATUS.md#release-state).

## Settled at the first tags

Each of these was an open question before 2026-08-15 and is now decided by what actually ships.
They are recorded — not re-opened — so a later change is a deliberate one.

- **abi3 — settled.** One `cp312-abi3` wheel per platform, from the `abi3-py312` PyO3 pin
  (design §4 Q6). Every shipped tag has produced exactly this.
- **Wheel matrix — settled 2026-09-12 (PLATFORM-1), one leg removed 2026-12-23.** Four
  `cp312-abi3` wheels, one per platform leg: `manylinux-x86_64` (`ubuntu-latest`),
  `manylinux-aarch64` (`ubuntu-24.04-arm`), `macos-arm64` (`macos-latest`),
  `windows-x86_64` (`windows-latest`). `release.yml`'s `build-wheel` is the four-leg
  matrix — each leg builds `--release`, re-checks tag/version consistency, installs its
  wheel into a fresh venv, imports `repark`, and runs one `ReparkSession` collect — and
  `publish-pypi` merges the four per-leg artifacts before upload. `wheels.yml`'s
  `platform-matrix` job rebuilds the three non-`ubuntu-latest` legs nightly plus on
  `workflow_dispatch` (never on `pull_request`) as the broken-leg tripwire; the leg run
  after a merge is the proof, recorded in the platform-1 ledger.
  The fifth leg, the Intel macOS wheel (`macos-x86_64` on `macos-15-intel`), was removed
  on 2026-12-23 by the release owner's decision. Its build had grown to 117 of the job's
  120 minutes in a dispatched run of the matrix on `staging` (run 51294582954), and during
  the v1.5.1 release it was cancelled twice at the limit, then 60 minutes. 1.5.13 is the
  last version with an Intel macOS wheel. No source distribution is published, so `pip`
  on an Intel Mac stays on 1.5.13.
- **Python floor — settled at ≥ 3.12**, the direct consequence of the `abi3-py312` pin.
- **Version SSOT — settled.** `[workspace.package] version` in the root `Cargo.toml`, injected
  into the wheel by maturin (`dynamic = ["version"]`), with the tag/version consistency check in
  `release.yml` as the mechanical gate. The bump rides the release PR.

## Versioning policy

Written 2026-09-02, the owner's answer to the v1.0 API review
([docs/design/v1-0-api-review-2026-09-02.md](design/v1-0-api-review-2026-09-02.md)): `R0 yes`,
every row decided at its recommendation. The **frozen-surface register** is
[docs/design/v1-0-api-freeze.json](design/v1-0-api-freeze.json) — generated by
`python3 scripts/build_api_freeze.py --write`, pinned by
`python/repark-parity/tests/test_api_freeze.py`.

| Rule | What it binds | Deprecation path | Where the frozen inventory lives |
|---|---|---|---|
| Additive-only within a major | Every frozen row: names may be added and parameters may be added with defaults, at any minor. | None needed — an addition breaks nothing. | `docs/design/v1-0-api-freeze.json`, rows with `frozen: true` |
| A breaking change to a frozen row needs a major version | Removing or renaming a frozen name, or changing a frozen callable's required parameters. | A major version **and** a one-minor deprecation shim re-exporting the old spelling, the mechanism [design/python-facade.md](design/python-facade.md) §4 Q1 already records. | the same file — the removed name must leave it in the same change |
| An unfrozen row may change at any minor with a changelog line | The five rows decided `NO` (B2, J2, K5, K7, M1) and every member named in a `YES except` decision. | None — pre-stable by decision, so a changelog line is the whole obligation. | `docs/design/v1-0-api-freeze.json`, rows with `frozen: false` and every row's `excepted` list |

## Open items

- **Wheel matrix** — the four-leg abi3 set is settled (see "Settled at the first tags");
  musllinux and further architectures stay open.
- **Cadence** — feature work cuts a minor, fixes cut a patch. The versioning rule that
  governs what may change in either is "Versioning policy" above, written 2026-09-02.
  1.0.1 was the first patch (2026-09-04).
- **Signing / attestation** — PyPI attestations already come free with trusted publishing and
  are present on the shipped wheels; whether to add Sigstore signing for the crates and GitHub
  release artifacts is still open.
