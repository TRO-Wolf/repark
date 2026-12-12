# v1.5.11 qualification record

**Status:** prepared 2026-12-12 on branch `release/v1.5.11` by the orchestrator (`claude-opus-5-5`). This record
tags nothing, publishes nothing and triggers no workflow. The owner's words cover the cut: the orchestrator
recommended on 2026-12-12 to cut v1.5.11 so the `serde_json` advisory fixes reach users, and the owner answered the
same day, "Go with recommendations". The recommendation left the merge of the release PR and the approval of the
`release` deployment to the owner (section 7).

## 1. Source revision

| Item | Value |
|---|---|
| Base | `origin/main` `285a60d6f93a1f135c5bcfa86fc4ca75da862061` (the records of 2026-12-12, #1586) |
| Version | 1.5.11 (`[workspace.package] version` in `Cargo.toml`) |
| Previous tag | `v1.5.10` at `a1252dd861ee97f176fd61dc13299f7206176847` (PyPI 1.5.10) |
| Range | `a1252dd86..285a60d6f`: 76 commits: 4 dependency updates, 55 for the own query engine, 7 CI, 4 test, 2 parity tooling, 4 records |
| Change to the product | the dependency patch versions of section 2; nothing else |

## 2. Dependency lock

| File | sha256 at the base | sha256 on the release branch | Delta |
|---|---|---|---|
| `Cargo.lock` | `694b3609ac07b3c8aa54707f02e6ee7a23a6716930796afe4ca384fffc353a81` | `06760d85c827f1caeb6a1a56142c809167fc1bb450c1d1443cd13dc3a03040eb` | 60 lines: the 30 `repark-*` workspace member `version` lines, `1.5.10` to `1.5.11` (`cargo update --workspace --offline`) |
| `uv.lock` | `d84e3889ac6fd119a692948e7db3124e97cbe8d3a031481353fd47559ab535ea` | the same | none (also the same as at `v1.5.10`) |

Against `v1.5.10`'s lockfile (`058055d5...`), the third-party changes are patch versions only: `serde_json`
1.0.154 to 1.0.157 (#1515, RUSTSEC-2026-0649 and RUSTSEC-2026-0650); `serde`, `serde_core` and `serde_derive`
1.0.229 to 1.0.230 (#1535); `rustls` 0.23.46 to 0.23.47, `regex` 1.13.1 to 1.13.2 with `regex-automata` 0.4.19
and `regex-syntax` 0.8.12, `bytes` 1.12.1 to 1.12.2, `uuid` 1.29.0 to 1.29.3, `flate2` 1.1.10 to 1.1.11 (#1579).
The 19 workspace crates of the own query engine are new lockfile entries; no third-party package is added or
removed.

## 3. Product tree

- The wheel builds nine workspace crates (`cargo tree -p repark-python`): `repark-common`, `repark-connect`,
  `repark-core`, `repark-functions`, `repark-iceberg`, `repark-ml`, `repark-python`, `repark-spark`,
  `repark-ta`. None of the own query engine's crates is among them.
- Since `v1.5.10`, the only change under those crates' `src` directories is inside the test module of
  `repark-core/src/text_partition_fallback.rs` (#1513). `python/repark/src` is the tree of `v1.5.10`:
  `1724bd9b102ba1c15a0b9ec418fce9d80dace809`.
- The tree ids on the release branch are `crates` `a9d6b17b09d4a4d358acf22204da509ce258d9bc` and
  `python/repark/src` `1724bd9b102ba1c15a0b9ec418fce9d80dace809`, the same as at `d99bd5696`, from which the
  measured package was built (#1586 changed neither).

## 4. CI

Required checks on #1515 and #1579, which ran every job because they change the lockfile: all pass. Required checks
on `d99bd5696` and `285a60d6f`: all pass. The release PR's own run is in its checks.

## 5. Measured numbers

Package: release-fast, built from `d99bd5696552e882dabc655d285097730ad67ab5`, native library sha256
`91e601edffeb9aca2e82685a081674d384f333df79c632a5de99cd4b686e4f5e`. Measured 2026-12-12 03:21Z to 03:39Z by a
fresh `claude-opus-5-5` session at effort high, measurement only.

| Measurement | v1.5.11 candidate | Earlier | Cells moved |
|---|---|---|---|
| Facade suite | 51,326 cases; the 4 allow-listed failures only | v1.5.10: 51,293 cases, the same 4 | not a cell measure; the 33 new cases are tests added since the tag |
| Workload replay | 2,022 of 2,510 cells equal to Spark | v1.5.10: 2,022 of 2,510 | 0, every class count the same |
| Spark-door scoreboard | 9,238 of 16,645 comparable cells equal (55.5 %); two full replays, 0 flaky cells | main `a93d0bedc`, 2026-12-10: 9,238 | 0 onto Spark, 0 off Spark |
| Iceberg parity matrix | EQUAL 704, DIFFERENT 1, REFUSED-REGISTERED 5, SPARK-CANNOT 132 of 842 | main `a93d0bedc`, 2026-12-10: the same | 0 moved, 0 left EQUAL |

No cell left EQUAL in any measurement, so no cell needed a rerun against the v1.5.10 package.

## 6. Residues and open items carried into 1.5.11

- Every known correctness issue and card of the v1.5.10 notes, unchanged.
- REF-RETENTION-DROPPED-ON-APPEND-1 (S2, its fix funded), STALE-HADOOP-APPEND-NO-REBASE-1 (S2) and
  SHOW-TBLPROPERTIES-DERIVED-ROWS-1 (S3), rated by the owner on 2026-12-12, are not fixed in this release.
- Whether a RePark path can reach either `serde_json` advisory was not measured.
- AWS: the label gates G5 and G6 run on the release commit on `main` after the merge (owner, 2026-12-12); they
  are not part of this record. G8 has not run live.

## 7. Release steps

1. The release PR's required checks green.
2. **Owner:** squash-merge the release PR.
3. **Orchestrator:** tree equality: `git rev-parse release/v1.5.11^{tree}` must equal
   `gh api repos/TRO-Wolf/repark/commits/<squash-sha> --jq .commit.tree.sha`.
4. **Orchestrator:** `git tag -a v1.5.11 -m "RePark v1.5.11" <squash-sha>`, then push the tag.
5. **Owner:** approve the `release` deployment when `release.yml` pauses.
6. Registry check: `https://pypi.org/pypi/repark/json` reports 1.5.11 and a
   `repark-1.5.11-cp312-abi3-manylinux...` wheel.
7. **Orchestrator, for the label, not the release:** dispatch G5 and G6 on `main` at the release commit, one at a
   time, and hold other merges until they finish.
8. Close-out: `STATUS.md` shows the shipped tag and the G5 and G6 results.

Up: [map.md](map.md).
