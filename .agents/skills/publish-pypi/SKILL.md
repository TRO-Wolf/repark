---
name: publish-pypi
description: >-
  Cut a versioned RePark release and publish the five wheels to PyPI. Records
  the sequence the recent tags followed: the eight-file release PR (Cargo.toml,
  Cargo.lock, STATUS.md, root map.md, release notes, qualification record,
  their map row, the gate-docs pin), the squash tree-equality check that is
  the only guard against unreviewed content reaching a tag, the annotated tag,
  the release.yml pipeline and its owner-approved deployment gate, registry
  verification, and the integrity-x pin follow-up. Use this skill when the
  user asks to cut a release, tag a version, ship a wheel, or publish to PyPI.
  Do NOT use it to decide WHETHER to release — that gate lives in STATUS.md and
  the go/no-go is the owner's. The merge, the deployment approval, and the
  go/no-go are owner actions; an agent prepares and verifies.
---

# Skill: publish-pypi — tag a release and publish the wheels

An agent-facing runbook for cutting a versioned release to PyPI. It records the **proven
sequence** (the shape the recent tags followed); it defines no policy. On any conflict,
the spine wins: [AGENTS.md](../../../AGENTS.md) (precedence, hygiene, gates),
[docs/release.md](../../../docs/release.md) (registry setup, crates.io deferral),
[.github/workflows/release.yml](../../../.github/workflows/release.yml) (the pipeline itself),
and [STATUS.md](../../../STATUS.md) (whether a release gate is even open).

**Owner actions are owner actions.** The squash-merge of the release PR, the approval of the
`release` deployment environment, and the go/no-go itself belong to the repository owner. An
agent prepares and verifies; it does not merge and it does not self-approve.

## 0. Preconditions

- The release gate in [STATUS.md](../../../STATUS.md) is satisfied and the owner has said "release".
- `main` is green and your working tree sits on a fresh `origin/main`.
- The version to cut is decided (pre-1.0 semantics; see docs/release.md "Cadence").

## 1. The release PR (precedent shape — eight files, nothing else)

v1.5.7 to v1.5.10 shipped this shape (#1410, #1480, #1488, #1501). `X-Y-Z` is the version
with dashes.

1. **`Cargo.toml`** — bump `[workspace.package] version`. This is the single version SSOT;
   maturin injects it into the wheel (pyproject `dynamic = ["version"]`). Bump nowhere else.
2. **`Cargo.lock`** — regenerate with
   `cargo update --workspace --offline`. The diff must be one `version` line per workspace
   member and nothing more: count the `[workspace] members` entries in `Cargo.toml` at
   release time (eleven at v1.5.10, so 11 lines added and 11 removed). (This is the one
   sanctioned lockfile edit; outside a release PR the lockfiles are untouchable — AGENTS.md.)
3. **`STATUS.md`** — rewrite "Release state" and "Release blockers" to the new truth; update
   the last-updated stamp.
4. **root `map.md`** — the one SSOT sentence that names the version number.
5. **The release notes** — `task/roadmap/mid-term/vX-Y-Z-release-notes-<date>.md`.
6. **The qualification record** — `task/roadmap/mid-term/vX-Y-Z-qualification-record.md`.
7. **Their map row** — the shipped-releases row of `task/roadmap/mid-term/map.md` links both.
8. **The gate-docs pin** — `python/repark-parity/tests/test_v1_gate_docs.py` asserts the
   `STATUS.md` last-updated line, so it moves with the stamp.

Then: `make preflight` locally (must exit 0), the standard two-pass content hygiene check,
and a PR whose body states the version, the payload summary, and the lock-delta line count.
All required checks must be green. The owner squash-merges.

## 2. Verify the squash, then tag

1. Confirm the squash commit's tree equals the reviewed branch head's tree:
   `git rev-parse <reviewed-sha>^{tree}` must equal the merge commit's `tree.sha`
   (`gh api repos/<owner>/<repo>/commits/<squash-sha>`). A mismatch means the merge picked up
   something unreviewed — stop and re-review.
2. Create an **annotated** tag `v<version>` on the squash commit and push it. If the tag is
   created through the GitHub API (`POST /repos/…/git/tags` + `/git/refs`) rather than a local
   `git push`, note that API-created tags **bypass local pre-push hooks** — apply the content
   hygiene check to the tag message by hand before creating it.

## 3. The pipeline (release.yml, trigger: `v*` tags)

The tag fires `release.yml`, which in order:

1. Builds five `cp312-abi3` wheels with maturin, `--release` and cache-free, one per leg of
   `build-wheel`; the legs and their runners are [docs/release.md](../../../docs/release.md)
   "Wheel matrix". The `macos-x86_64` leg is cross-built on Apple Silicon.
2. On every leg, checks tag/version consistency — the wheel filename must carry the tag's
   version.
3. On every leg, runs the import smoke in a fresh venv: `import repark.sql` must **fail**
   (the alias package must never return), the top-level `repark.sql` callable must exist,
   and one `ReparkSession` collect returns its rows. The `macos-x86_64` leg first checks its
   wheel name and that the native module is x86_64 only, then runs the smoke in an x86_64
   Python under Rosetta 2.
4. Uploads each leg's wheel as `release-wheel-<leg>`; `publish-pypi` downloads all five into
   one `dist/` and publishes them via `pypa/gh-action-pypi-publish` under the **`release`
   environment** using OIDC trusted publishing — no stored tokens anywhere. The environment
   carries a required reviewer: the run **pauses until the owner approves the deployment**
   in the GitHub UI. That pause is the designed human gate, not a failure.

crates.io publishing is structurally deferred (the `[patch.crates-io]` iceberg fork) — see
docs/release.md. The pipeline publishes the wheels only.

## 4. Verify on the registry, then close out

1. `https://pypi.org/pypi/repark/json` — the latest version equals the tag and its files are
   the five wheels, one per leg (the names v1.5.9's publish job uploaded):
   - `repark-<version>-cp312-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl`
   - `repark-<version>-cp312-abi3-manylinux_2_17_aarch64.manylinux2014_aarch64.whl`
   - `repark-<version>-cp312-abi3-macosx_11_0_arm64.whl`
   - `repark-<version>-cp312-abi3-macosx_10_12_x86_64.whl`
   - `repark-<version>-cp312-abi3-win_amd64.whl`
2. Run the [compact-context-docs](../compact-context-docs/SKILL.md) ritual so STATUS.md and every doc
   that names release state reflect the shipped tag.
3. In a follow-up PR, bump the `integrity-x` previous-release pin to the version just
   published (ruling 81, recorded in
   [python/repark/tests/parity/map.md](../../../python/repark/tests/parity/map.md)):
   `PREVIOUS_RELEASE` in `python/repark/tests/parity/_acceptance_cross_release.py`, the
   version assertion in the `integrity-x` job of `.github/workflows/aws-acceptance.yml`, and
   `python/repark/tests/parity/previous_release_requirements.txt`, recompiled with
   `uv pip compile --generate-hashes --only-binary :all:` from `repark==<version>`. At v1.5.10
   the pin still names 1.5.5: the two parity files last changed in #1166 (2026-10-23).

## Gotchas (each has bitten a real release)

- Skipping the tree-equality check (step 2.1) is the only gap through which unreviewed content
  can reach a tag. Never skip it.
- The `release` environment approval can race: if the owner approves in the UI while an agent
  is polling, the agent's approval call 422s ("no pending deployment"). Harmless — confirm the
  run finished instead of retrying.
- The lock delta drifting beyond one `version` line per workspace member means `cargo update`
  pulled dependency churn — regenerate offline, never ship extra churn in a release PR.
