# v1.5.12 qualification record

**Status:** prepared 2026-12-18 on branch `release/v1.5.12` by a `claude-opus-5-5` session. This record tags
nothing, publishes nothing and triggers no workflow.

The owner's word covers the cut: on 2026-12-18 the owner answered "Yes to all" to the orchestrator's
recommendations, one of which was to release 1.5.12 from main once #1620 was merged, without waiting for the
containment unit CONT1. The merge of the release PR and the approval of the `release` deployment stay with the
owner (section 8).

## 1. Source revision

| Item | Value |
|---|---|
| Base | `main` `5bfbe217cb500058a5490676e9824f680b89eafe` (the records of 2026-12-18, #1621) |
| Measured candidate | `main` `f00825b6308b966d3c63f5d3f14b9c7c0eec5be5` (#1620); #1621 changes only files under `task/` |
| Version | 1.5.12 (`[workspace.package] version` in `Cargo.toml`) |
| Previous tag | `v1.5.11` at `369d45a39ba5758c04307e2591b1320d048827b1` (PyPI 1.5.11) |
| Range | `369d45a39..5bfbe217c`: 34 commits |
| Change to the product | listed in the [notes](v1-5-12-release-notes-2026-12-18.md) |

The 34 commits are:
- three safety units: #1618, #1619 and #1620;
- three other fixes: #1449, #1447 and #1593;
- 18 units of the own query engine;
- two CI changes, two AWS test changes and six records changes.

## 2. Dependency lock

| File | sha256 at the base | sha256 on the release branch | Delta |
|---|---|---|---|
| `Cargo.lock` | `83437c738c2f0c643baac69eb210bdf28f3e544dad6a68bc45f34e5281ade30f` | `9a12446d3bb3c78ac8250b2562944eeef2274f06e4fcac89891db64010984b03` | 60 lines: the 30 `repark-*` workspace member `version` lines, `1.5.11` to `1.5.12` |
| `uv.lock` | `d84e3889ac6fd119a692948e7db3124e97cbe8d3a031481353fd47559ab535ea` | the same | none (also the same as at `v1.5.11`) |

The lockfile was updated with `cargo update --offline` naming each of the 30 workspace members with `-p`, because
the lane's cargo wrapper refuses the flag `--workspace`.

Against `v1.5.11`'s lockfile (`06760d85...`), two things change:
- #1593 moves the owned iceberg-rust fork's git revision from `4388b8b9` to `bc7f07c8` for its six packages, all
  still at version 0.9.1.
- The workspace's own entries gain dependency edges: `datafusion` under `repark-bridge-datafusion`, and 16 engine
  crates under `repark-spark`.

No third-party package is added, removed or moved to another version.

## 3. Product tree

- The wheel builds 27 workspace crates (`cargo tree -p repark-python`), against nine in v1.5.11. The 18 new ones
  are the own query engine's crates, which `repark-spark` reaches for the shadow (#1594, #1602).
- The setting `spark.repark.engine.shadow` defaults to `off`. With the shadow on or off, a user's answer comes from
  today's route.
- The tree ids on the release branch are `crates` `db788dde93a930406f9201f51aa9b1a45f25f3d2` and
  `python/repark/src` `002dfbf4a623ec2336d289cf929b9dd29ab3c6f4`. They are the same as at `f00825b63`, from which
  the measured package was built.

## 4. CI

Required checks on `f00825b63` and on `5bfbe217c` are on GitHub; this record did not read them. The release PR's
own run is in its checks.

## 5. Measured numbers

Package: release-fast, built from `f00825b6308b966d3c63f5d3f14b9c7c0eec5be5`, native library sha256
`4ec7b99ff30dbd33144d457ec6baa7ab713976a8a717c3f6c7d835860c0b0dcd`. Its dist-info reads 1.5.11, because the
version bump was not on main when it was built. Measured 2026-12-18, 10:15Z to 10:38Z, by a fresh
`claude-opus-5-5` session at effort high, measurement only.

| Measurement | v1.5.12 candidate | Earlier | Cells moved |
|---|---|---|---|
| Facade suite | 51,931 cases: 50,929 passed, 827 skipped, 171 xfailed, 4 failed, all 4 allow-listed | last whole run on main: 51,924 cases, the same 4; v1.5.11: 51,326 | not a cell measure |
| Workload replay | 2,022 of 2,510 cells equal to Spark | v1.5.11: 2,022 of 2,510 | 0; every class count the same |
| Spark-door scoreboard | 9,408 of 16,645 comparable cells equal (56.5 %); two full replays, 0 flaky cells | main `fa9be10e`, 2026-12-13: 9,408; v1.5.11: 9,238 | against 2026-12-13: 0 onto, 0 off; against v1.5.11: 170 onto, 0 off |
| Iceberg parity matrix | EQUAL 704, DIFFERENT 1, REFUSED-REGISTERED 5, SPARK-CANNOT 132 of 842 | main `a93d0bedc`, 2026-12-10: the same | 0 moved, 0 left EQUAL |

Notes on the measurements:
- The flaky facade case `test_stack_is_linear_in_columns` (card STACK-LINEAR-FLAKE-1) passed.
- The scoreboard controls passed: 15 paired controls, 6 classifier mutations and 3 expected classes moved.
- The 170 scoreboard cells that moved onto Spark against v1.5.11 had these classes on v1.5.11: WRONG-VALUE 144,
  REFUSED-WHERE-SPARK-ANSWERS 17, WRONG-TYPE 9. By lane: `dates` 160, `rewrites-prior` 5, `refute-time` 3,
  `card-writes` 2. All 170 were already on Spark in the 2026-12-13 scoreboard.

## 6. Cells that left EQUAL

None. The workload replay, the scoreboard (against both bases) and the matrix moved no cell off EQUAL. No cell
needed a rerun against the v1.5.11 package.

By cause: refusal of #1618 0; refusal of #1619 0; refusal of #1620 0; another product change 0; noise 0.
Whether the corpora hold the shapes the three units refuse was not checked.

## 7. Residues and what was not measured

- The seven S0 cards in CONT1 and the known limits listed in the notes are not fixed in this release.
- Not measured:
  - no AWS run;
  - no Spark Connect;
  - the released wheel itself, which the release workflow builds from the release commit.
- The facade suite, the replay, the scoreboard and the matrix ran on a release-fast package built from the
  measured candidate.

## 8. Release steps

1. The release PR's required checks green.
2. **Owner:** squash-merge the release PR.
3. **Orchestrator:** check tree equality. `git rev-parse release/v1.5.12^{tree}` must equal
   `gh api repos/TRO-Wolf/repark/commits/<squash-sha> --jq .commit.tree.sha`.
4. **Orchestrator:** `git tag -a v1.5.12 -m "RePark v1.5.12" <squash-sha>`, then push the tag.
5. **Owner:** approve the `release` deployment when `release.yml` pauses.
6. Registry check: `https://pypi.org/pypi/repark/json` reports 1.5.12 and a
   `repark-1.5.12-cp312-abi3-manylinux...` wheel.
7. Close-out: `STATUS.md` shows the shipped tag.

Up: [map.md](map.md).
