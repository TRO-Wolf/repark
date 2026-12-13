# v1.5.10 qualification record

**Status:** prepared 2026-12-07 on branch `release/v1.5.10` by the orchestrator (`claude-fable-5-2`). This record
tags nothing, publishes nothing and triggers no workflow. The owner's words cover the cut: the orchestrator
recommended on 2026-12-06 to cut v1.5.10 so the refusal of #1498 reaches users, and the owner answered on
2026-12-07, "Go with recommendations on all". The squash-merge and the tag are orchestrator actions under those
words, as they were for v1.5.9; the `release` deployment approval is an owner action (section 7).

## 1. Source revision

| Item | Value |
|---|---|
| Base | `origin/main` `51791233d4babfb509155c626a28576a7873e0c8` (CI speed program, packet 2, #1500) |
| Version | 1.5.10 (`[workspace.package] version` in `Cargo.toml`) |
| Previous tag | `v1.5.9` at `6379d8b97fef1a25103f0d64985d8581dfdaa7fa` (PyPI 1.5.9) |
| Range | `6379d8b97..51791233d`: 12 commits: 1 fix, 3 test or layout, 7 docs, 1 CI |
| Unit | DML-SUBQUERY-ALIAS-SHADOW-1 (#1498, `d68d55ffc`) |

## 2. Dependency lock

| File | sha256 at the base | sha256 on the release branch | Delta |
|---|---|---|---|
| `Cargo.lock` | `c77b7769c2e34e16c18fd4c637717c66c2764ec352a811a60ce1c4c76c8e68d6` | `058055d5d3464eb3737a4abfb69697f908583ad3a919c9bebb56fed19c7ec0e5` | 22 lines: the 11 `repark-*` workspace member `version` lines, `1.5.9` to `1.5.10` (`cargo update --workspace --offline`) |
| `uv.lock` | `d84e3889ac6fd119a692948e7db3124e97cbe8d3a031481353fd47559ab535ea` | the same | none |

## 3. Product tree

The release changes no file under `crates/` or `python/repark/src`. Their tree ids on the release branch are
`602de9edef8130ea605bc480466b47f17ba653fb` and `1724bd9b102ba1c15a0b9ec418fce9d80dace809`, the trees of #1498's
verified head. Every measurement in section 5 was made on a package with those trees.

## 4. CI

Required checks on #1498's merged head `5df0b3e0c` and on #1500's merged head `88d74ba4e`: all pass. The release
PR's own run is in its checks.

## 5. Verifier verdicts and measured numbers

| Round | Verifier | Verdict | What it measured |
|---|---|---|---|
| First, head `e92412eb5` | fresh `claude-opus-5-5`, effort high | FAIL on two findings | 377 cells. A1: a struct or map column of the subquery's relation named like the target still captured the rewritten name. A2: a declined `SET` value reached DataFusion's own `UPDATE` planner. Delta 1 closed both |
| Second, head `5df0b3e0c` | second fresh `claude-opus-5-5`, effort high | FAIL on two findings; merged on the owner's word of 2026-12-06, "Go with Recommendation" | 216 cells of its own and the first verifier's 377 again: 108 cells wrong on main are refused, no cell moved toward a wrong answer. B1: a nested column of the target is still captured, the same on main (carded, section 6). C1: one copy-on-write `DELETE` shape read 1.19 to 1.22 times main's cost against a 1.15 bar, on a path whose code the change does not touch; the verifier traced it to build layout |

- The builder's 680 cells, main to head: wrong rows 38 to 6, answers where Spark refuses with a table change 27 to
  10, equal 160 to 144, refused where Spark answers 368 to 416. The 6 and the 10 that remain are the two carded
  families of section 6, the same on main.
- Facade suite on the product: 51,293 cases, the 4 allow-listed failures only.
- Workload replay on the product, run 2026-12-07: 2,510 cells, 2,022 equal to Spark, 0 moved against v1.5.9's
  replay.
- Spark-door scoreboard: not run again for this release. The change adds refusals on `DELETE` and `UPDATE` with a
  subquery and touches no other statement.

## 6. Residues and open items carried into 1.5.10

- DML-NESTED-TARGET-PATH-CAPTURE-1 (S1, not label-blocking; owner, 2026-12-07): the struct-path and map-subscript
  capture forms. The card takes the rating in the close-out.
- DML-CORRELATED-NOT-IN-NULL-KEY-1 (S1) and DML-ALIASED-TARGET-FULL-NAME-1 (S2), the same in v1.5.9.
- The cells given back, listed in the DML-SUBQUERY-ALIAS-SHADOW-1 card.
- Known correctness issues carried (STATUS.md), as the v1.5.9 notes list them.
- No AWS run is part of this cut. G5 and G6 on this commit need the owner's word.

## 7. Release steps

1. The release PR's required checks green.
2. **Orchestrator:** squash-merge the release PR under the owner's word of 2026-12-07.
3. **Orchestrator:** tree equality: `git rev-parse release/v1.5.10^{tree}` must equal
   `gh api repos/TRO-Wolf/repark/commits/<squash-sha> --jq .commit.tree.sha`.
4. **Orchestrator:** `git tag -a v1.5.10 -m "RePark v1.5.10" <squash-sha>`, then push the tag.
5. **Owner:** approve the `release` deployment when `release.yml` pauses.
6. Registry check: `https://pypi.org/pypi/repark/json` reports 1.5.10 and a
   `repark-1.5.10-cp312-abi3-manylinux...` wheel.
7. Close-out: `STATUS.md` shows the shipped tag; the nested-path card takes its rating.
