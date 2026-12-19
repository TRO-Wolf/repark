# v1.5.13 qualification record

**Status:** prepared 2026-12-18 on branch `release/v1.5.13` by a `claude-opus-5-5` session. This record tags
nothing, publishes nothing and triggers no workflow.

The owner's word covers the cut: on 2026-12-18 the owner said to prepare 1.5.13 once the containment unit CONT1
(#1625) was on main. The merge of the release PR and the approval of the `release` deployment stay with the owner
(section 8).

## 1. Source revision

| Item | Value |
|---|---|
| Base | `main` `531874b3407d00b1f49f4e2121d9f3db266d95d1` (the records of 2026-12-18, #1626) |
| Measured candidate | `5f46c4e858250f2557ea3e74ac9f7f73405aa457`, the last product commit of unit CONT1, squash-merged as `06d0a29ee` (#1625) |
| Version | 1.5.13 (`[workspace.package] version` in `Cargo.toml`) |
| Previous tag | `v1.5.12` at `f740dd81de1f1b7698bbd356117a5a6d73917c4c` (PyPI 1.5.12) |
| Range | `f740dd81d..531874b34`: 3 commits |
| Change to the product | listed in the [notes](v1-5-13-release-notes-2026-12-18.md) |

The 3 commits are:
- the containment unit CONT1, #1625;
- two records changes, #1624 and #1626.

## 2. Dependency lock

| File | sha256 at the base | sha256 on the release branch | Delta |
|---|---|---|---|
| `Cargo.lock` | `9a12446d3bb3c78ac8250b2562944eeef2274f06e4fcac89891db64010984b03` | `3946798069cd5c12c548db4a7c57d629fe239f25fdffcca9f4200859e36ceba0` | 60 lines: the 30 `repark-*` workspace member `version` lines, `1.5.12` to `1.5.13` |
| `uv.lock` | `d84e3889ac6fd119a692948e7db3124e97cbe8d3a031481353fd47559ab535ea` | the same | none (also the same as at `v1.5.12`) |

The lockfile was updated with `cargo update --offline` naming each of the 30 workspace members with `-p`, because
the lane's cargo wrapper refuses the flag `--workspace`.

The base's lockfile is the same file as `v1.5.12`'s: no package is added, removed or moved to another version.

## 3. Product tree

- No crate of the own query engine changed after v1.5.12. The setting `spark.repark.engine.shadow` defaults to
  `off`. With the shadow on or off, a user's answer comes from today's route.
- `python/repark/src` on the release branch is tree `002dfbf4a623ec2336d289cf929b9dd29ab3c6f4`, the same as at the
  candidate. `crates` is tree `f89ad54f720dc53289e8968ce1f2a13a9e9ca5ef`; it differs from the candidate's
  (`b3c6c77e9d0d2216b2f63b26b5084fa7de557ba0`) only in eight `map.md` files, so the product code is the code
  measured.

## 4. CI

The whole test suite ran on the candidate package in the unit's last build session (section 5), and CI ran on
#1625 before its merge. Required checks on `531874b34` are on GitHub; this record did not read them. The release
PR's own run is in its checks.

## 5. Measured numbers

Package: release-fast, built from `5f46c4e858250f2557ea3e74ac9f7f73405aa457`, native library sha256
`2cf19e3b1be78765e5b8774a167eef425747a81783eb10912867871b19d1c36f`. Its dist-info reads 1.5.12, because the
version bump was not on the unit branch when it was built. The facade suite ran in the unit's last build session;
the other three were measured 2026-12-18, 19:23Z to 19:28Z, by a fresh `claude-opus-5-5` session at effort high,
measurement only.

| Measurement | v1.5.13 candidate | v1.5.12 | Cells moved |
|---|---|---|---|
| Facade suite | 52,445 cases: 51,443 passed, 827 skipped, 171 xfailed, 4 failed, all 4 allow-listed; verdict PASS | 51,931 cases, the same 4 | not a cell measure |
| Workload replay | 2,022 of 2,510 cells equal to Spark | 2,022 of 2,510 | 0; every class count the same |
| Spark-door scoreboard | 9,408 of 16,645 comparable cells equal (56.5 %); two full replays, 0 flaky cells | 9,408 | 0 onto, 0 off, 0 changed but still unlike |
| Iceberg parity matrix | EQUAL 704, DIFFERENT 1, REFUSED-REGISTERED 5, SPARK-CANNOT 132 of 842 | the same; also the same as the committed matrix of 2026-12-10 | 0 moved, 0 left EQUAL |

Notes on the measurements:
- The scoreboard controls passed: 15 paired controls, 6 classifier mutations and 3 expected classes moved. Every
  one of the 33,613 answers carries the candidate's native hash.
- The scoreboard reaches one CONT1 card: `sql.not-in-subquery.0` and `sql.not-in-subquery.1` now raise
  NOT-IN-SUBQUERY-DISJUNCT-1's refusal. Both were already REFUSED-WHERE-SPARK-ANSWERS on v1.5.12 and still are.
  No workload-replay or matrix answer names a CONT1 card.
- The three standing corpora hold almost none of the seven shapes. The measure of what changed is the unit's own
  suite of 242 statements, measured against Spark under both ANSI settings on copy-on-write and merge-on-read
  tables: 106 unlike Spark on v1.5.12's product, none on the candidate. The unit also had an independent review.

## 6. Cells that left EQUAL

None. The workload replay, the scoreboard and the matrix (against v1.5.12 and against the committed matrix) moved
no cell off EQUAL. No cell needed a rerun against the v1.5.12 package.

By cause: refusal of CONT1 0; another product change 0; noise 0.

## 7. Residues and what was not measured

- Six S0 cards for the next containment unit CONT2 and the known limits listed in the notes are not fixed in this
  release.
- Not measured:
  - no AWS run;
  - no Spark Connect;
  - the released wheel itself, which the release workflow builds from the release commit.
- The facade suite, the replay, the scoreboard and the matrix ran on a release-fast package built from the
  measured candidate.

## 8. Release steps

1. The release PR's required checks green.
2. **Owner:** squash-merge the release PR.
3. **Orchestrator:** check tree equality. `git rev-parse release/v1.5.13^{tree}` must equal
   `gh api repos/TRO-Wolf/repark/commits/<squash-sha> --jq .commit.tree.sha`.
4. **Orchestrator:** `git tag -a v1.5.13 -m "RePark v1.5.13" <squash-sha>`, then push the tag.
5. **Owner:** approve the `release` deployment when `release.yml` pauses.
6. Registry check: `https://pypi.org/pypi/repark/json` reports 1.5.13 and a
   `repark-1.5.13-cp312-abi3-manylinux...` wheel.
7. Close-out: `STATUS.md` shows the shipped tag.

Up: [map.md](map.md).
