# v1.5.9 qualification record (Master Plan Step 1.4)

**Status:** prepared 2026-12-06 on branch `release/v1.5.9` by the orchestrator (`claude-fable-5-2`). This record tags
nothing, publishes nothing and triggers no workflow. The owner's words cover the cut: "yes to v1.5.9" (2026-12-03),
"both fixes or no cut" (2026-12-04) and, on 2026-12-06, "merge the pair; yes to 2 through 7", where item 2 was the
release PR, the tag and the two AWS runs. The squash-merge and the tag are orchestrator actions under those words; the
`release` deployment approval is an owner action (section 7).

## 1. Source revision

| Item | Value |
|---|---|
| Base | `origin/main` `25b2a3940d5aae59116b15e54eacfbf3fa34f833` (the two rated cards, PR #1487) |
| Version | 1.5.9 (`[workspace.package] version` in `Cargo.toml`) |
| Previous tag | `v1.5.8` at `602eb6f712e5e4932c1410b2bf0aa8a8c8b1cebd` (PyPI 1.5.8) |
| Range | `602eb6f71..25b2a3940`: 5 commits: 2 fixes, 2 docs, 1 test |
| Units | COW-UPDATE-UNMATCHED-1 (#1485, `ee270be17`); STORE-STRING-ASSIGN-1's `UPDATE` part, G9-003 (#1486, `e82992923`) |

## 2. Dependency lock

| File | sha256 at the base | sha256 on the release branch | Delta |
|---|---|---|---|
| `Cargo.lock` | `26ae71068280ade5223219f0f13b35a510b40d471b1481e6ae7ea89f13eb7924` | `c77b7769c2e34e16c18fd4c637717c66c2764ec352a811a60ce1c4c76c8e68d6` | 22 lines: the 11 `repark-*` workspace member `version` lines, `1.5.8` to `1.5.9` (`cargo update --workspace --offline`) |
| `uv.lock` | `d84e3889ac6fd119a692948e7db3124e97cbe8d3a031481353fd47559ab535ea` | the same | none |

## 3. Product tree

The release changes no file under `crates/` or `python/repark/src`. Their tree ids on the release branch are
`1a0f8e7c22d7d2ef3e80f81701b16fa27f13301c` and `1724bd9b102ba1c15a0b9ec418fce9d80dace809`, the trees of #1486's
verified product `94ecce308` plus its test-only commits. Every measurement in section 5 was made on that product.

## 4. CI

Required checks on #1485's head `4337ddbec` and on #1486's merged head `27188f644`: 24 pass, 2 skipped, 0 fail on
each. The release PR's own run is in its checks.

## 5. Verifier verdicts and measured numbers

| Unit | Verifier | Verdict | What it measured |
|---|---|---|---|
| COW-UPDATE-UNMATCHED-1 (#1485) | fresh `claude-opus-5-5`, effort high | PASS, 0 findings that fail the PR | 393 grid cells: 58 changed-row cells and 12 same-seat refusals onto Spark, 0 off; DML grids, insert corpora, scoreboard and workload replay 0 off; cost at most 1.00 against main |
| G9-003 (#1486), round 3 | third fresh `claude-opus-5-5`, effort high | FAIL on one finding; merged on the owner's word of 2026-12-06 | Every bar held: 351 owner cells (30 moved cells back to refusal, `TIME` into `STRING` stored, 0 `INSERT` or `MERGE` cells moved), every earlier corpus 0 off, facade 51,271 cases with the 4 allow-listed failures only, cost at most 1.003 on the steady run, 8 of 8 mutants killed. The finding: six cells with an interval-typed source into `STRING` (no matching row, or a `NULL` value) are refused where Spark answers. All six move toward refusal and store nothing; they are card lines under rule 3 of 2026-12-01 |

- Workload replay on that product: 0 of 2,510 cells moved against main; 2,022 cells equal to Spark.
- Spark-door scoreboard: 16,645 comparable cells, 9,238 equal; 0 moved on, 0 moved off, 0 flaky against #1485.
- The G9 audit's three S1 findings (G9-001, G9-002, G9-003) are the two units above.

## 6. Residues and open items carried into 1.5.9

- The card lines of the notes' section "Refusals that are new and are not Spark's".
- DATE-MINUS-DATE-TYPE-1 and INSERT-ARRAY-INTO-STRING-1 (S1, not label-blocking; owner, 2026-12-06).
- Known correctness issues carried (STATUS.md), as the v1.5.8 notes list them.
- G5 and G6 run on the release commit under the owner's word of 2026-12-06; G8 and G10 follow.

## 7. Release steps

1. The release PR's required checks green.
2. **Orchestrator:** squash-merge the release PR under the owner's word of 2026-12-06.
3. **Orchestrator:** tree equality: `git rev-parse release/v1.5.9^{tree}` must equal
   `gh api repos/TRO-Wolf/repark/commits/<squash-sha> --jq .commit.tree.sha`.
4. **Orchestrator:** `git tag -a v1.5.9 -m "RePark v1.5.9" <squash-sha>`, then push the tag.
5. **Owner:** approve the `release` deployment when `release.yml` pauses. Done by the owner on 2026-12-06.
6. Registry check: `https://pypi.org/pypi/repark/json` reports 1.5.9 and a `repark-1.5.9-cp312-abi3-manylinux...` wheel. Checked 2026-12-06 at 20:48Z: 1.5.9 with five wheels; tag `v1.5.9` at `6379d8b97fef1a25103f0d64985d8581dfdaa7fa`.
7. Close-out: `STATUS.md` shows the shipped tag; G5 and G6 on the release commit, one run at a time; the workload
   replay and the scoreboard on a package built from the release commit.
