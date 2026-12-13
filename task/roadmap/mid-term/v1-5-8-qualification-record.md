# v1.5.8 qualification record (Master Plan Step 1.4)

**Status:** prepared 2026-12-03 on branch `release/v1.5.8` by the release-prep clerk (`claude-haiku-5-5`). This record tags nothing, publishes nothing and triggers no workflow. The owner's go of 2026-12-03 covers the cut ("Yes on 1 and 3."; the standing ruling is `task/wo/ice-v2-flat-aws-label-1/design/rulings-2026-12-01.md`, section B, item 7). The squash-merge and the tag are orchestrator actions under that go; the `release` deployment approval is an owner action (section 8). **Shipped 2026-12-03:** the release PR squash-merged as #1480 at `602eb6f71`, its tree equal to the reviewed head `0881e8709`'s; annotated tag `v1.5.8` (tag object `e1bfa43c`); `release.yml` run 47096340515 built five wheels; the orchestrator approved the `release` deployment on the owner's words of 2026-12-03, "Yes to 1 through 4, go ahead" (item 1); PyPI reports 1.5.8 with the `cp312-abi3` wheels for manylinux x86_64 and aarch64, macOS x86_64 and arm64, and Windows x86_64.

## 1. Source revision

| Item | Value |
|---|---|
| Base | `origin/main` `13a92649f274b309808a14e1155234cfa834fc6e` (DML-STRUCT-FIELD-1, PR #1478) |
| Release-prep branch | `release/v1.5.8` on the base: `f98d9ef73e4747689d247bbaeae913523b8ffbd2` (version and lock, by the orchestrator), then one commit with the notes, this record, `STATUS.md` and the mid-term map |
| Version | 1.5.8 (`[workspace.package] version` in `Cargo.toml`) |
| Previous tag | `v1.5.7` at `450a0dfe9860c239e31ac4cd1cdd2827d8175b79` (PyPI 1.5.7) |
| Range | `450a0dfe9..13a92649f`: 60 non-merge commits: 32 fixes, 2 features (one a harness with no product change), 2 chores (lock only), 21 docs, 1 test, 2 CI |
| Units named in this record | ICE-HELD-FRAME-SNAPSHOT-1 unit 1b (#1471, `707a83f60`); STORE-STRING-ASSIGN-1 with VALUES-POSITION-CAST-1 (#1458, `5bc8993b9`) and its part 2 (#1473, `910999b2f`); DML-COMMON-EXPR-1 (#1477, `5b176b787`); DML-STRUCT-FIELD-1 (#1478, `13a92649f`) |

## 2. Dependency lock

| File | sha256 at base `13a92649f` | sha256 on the release branch | Delta |
|---|---|---|---|
| `Cargo.lock` | `0500e810a393b470409fbcc1ba83a8c1acce3e4ce8f4ef77739fc86dd21ae4ef` | `26ae71068280ade5223219f0f13b35a510b40d471b1481e6ae7ea89f13eb7924` | 22 lines: the 11 `repark-*` workspace member `version` lines, `1.5.7` to `1.5.8` (11 removed, 11 added); nothing else (`cargo update --workspace --offline`, in the orchestrator's commit `f98d9ef73`; checked with `git diff 13a92649f HEAD -- Cargo.lock`) |
| `uv.lock` | `d84e3889ac6fd119a692948e7db3124e97cbe8d3a031481353fd47559ab535ea` | `d84e3889ac6fd119a692948e7db3124e97cbe8d3a031481353fd47559ab535ea` | none |

## 3. Platform and profile

- Host: Linux 6.8.0-151-generic, x86_64, as v1.5.7.
- The clerk's commit changes Markdown only, and its `run-gates fast` run treated it as docs-only: the cargo gates that build are marked N/A, `rust-fmt-check` runs, and no package is built there. The orchestrator's commits change `Cargo.toml`, `Cargo.lock`, the root `map.md` and the `STATUS.md` date pin in `python/repark-parity/tests/test_v1_gate_docs.py`.
- One change from v1.5.7: the Rust gates are not run in this lane. The orchestrator's final gate run, after this commit, builds a `release-fast` package and runs the per-crate Rust gates (`cargo test -p`, the package build, the facade pre-hand-back). The release wheels are built by `release.yml` at the tag.

## 4. CI on the merged-main commit

`gh run list --branch main --limit 12`, read only; the rows for `13a92649f`:

| Workflow | Run id | Conclusion |
|---|---|---|
| CI | 47067673173 | success |
| smoke | 47067669477 | success |
| Cache warm | 47067675354 | success |
| typos | 47067669489 | success |
| wheels | 47067670418 | skipped |
| aws-acceptance | 47070374455 | success |

Not on `13a92649f`: the `parity-live` run 47058675022 on `d760da0d5` (#1479) had no conclusion when read.

## 5. Verifier verdicts

One line per fix unit in the range, with the verdict its squash body states. Where the squash body states no verdict, the line says so. Nothing here is re-run.

- **PR #1411**, `d53435a34`, PARQUET-INT96-AS-NTZ-1: no verdict in the squash body.
- **PR #1413**, `e80e6bc8c`, STRING-CAST-LENIENT-1 (INT slice): no verdict in the squash body.
- **PR #1415**, `ed637ffb7`, SQL-EXPLODE-1 and EXTRACT-FIELD-ALIASES-1: "final Neon re-check PASS on 16030a3fc"; main merged at `47251fd17` and re-measured (pins, swarm matrix of 480 cells identical to delta 3, Rust tests, full facade with only main's 4 known failures).
- **PR #1416**, `fa7d75e44`, SQL-SETOP-ALL-MULTISET-1: no verdict in the squash body.
- **PR #1417**, `01c15ffa2`, ANSI-OFF-NARROWING-OVERFLOW-1: no verdict word; the body records the owner's ruling (fix D1-A1, re-measure and merge), a re-measure against the recorded Spark 4.1.2 answers, and the facade at main's 4 known failures.
- **PR #1420**, `af9ff7251`, DATE-PART-SESSION-ZONE-1: "the final Neon re-check PASSED on 7e95b8c0b"; 534 of 571 F.expr-literal cells and 52 of 52 literal probe cells equal Spark; no regressions.
- **PR #1423**, `1fd3ee74c`, SCALAR-SUBQUERY-EMPTY-NULL-1: "The final Neon re-check PASSED with no findings"; 57 of 57 wrong-answer cells fixed per ANSI mode.
- **PR #1427**, `514281bd4`, FILTER-STRING-ESCAPED-QUOTE-1: no verdict word in the squash body ("Delta 1 closed the verifier's regressions").
- **PR #1429**, `14d2404a6`, TRY-CAST-NONNULL-FIELD-1: no verdict word in the squash body ("Delta 1 closed the crash under parquet.pushdown_filters = true").
- **PR #1430**, `9d566e217`, PARQUET-PARTITION-DISCOVERY-1 (feature): "the narrow F-1 re-check passed", after the final Opus 5.5 (high) re-check found F-1 in the path writer, fixed by #1438.
- **PR #1434**, `30288badc`, SPARK-DOOR-OVER-ACCEPT-SYNTAX-1: "Opus 5.5 (high) final re-check: PASS".
- **PR #1435**, `c69af55bd`, MAKE-DT-INTERVAL-OVERFLOW-1: "Three review rounds, final narrow re-check PASS (0 class a/b)".
- **PR #1437**, `fd5c3fcb9`, FILE-EXTENSION-FILTER-1: "Opus 5.5 high verifier over three rounds (final narrow re-check PASS on 3556c9127)".
- **PR #1438**, `1c66c8612`, PARTITIONBY-NULL-WRITE-1: "Opus 5.5 (high) verifier: PASS".
- **PR #1440**, `f2358dbb2`, INSERT-OVERWRITE-CONST-CAST-1: no PASS word; "re-check 2 found 0 false refusals in 3,736 cells and one family where head writes as main, carded by the owner's word".
- **PR #1441**, `0c3f41cb9`, CSV-JSON-PARTITION-DISCOVERY-1: "the delta 2 re-check passed with 0 cells moved off Spark in 7,695 replayed and new cells".
- **PR #1445**, `9df269acb`, TIMESTAMP-LTZ-EXPLICIT-CAST-1: "The verifier, Opus 5.5 at high effort, passed it at c8f776a7a".
- **PR #1448**, `1cd3bbb4c`, DATETIME-PATTERN-PARSE-1: the last-round verifier and the narrow re-check, Opus 5.5 at high effort, "found no class (a) or (b) finding".
- **PR #1451**, `3f5cab6b2`, GROUPBY-CONST-EMPTY-1: "The verifier, Opus 5.5 at high effort, passed it at d674951e3".
- **PR #1455**, `32398a98b`, GSET-EMPTY-1: "The fresh verifier, Opus 5.5 at high effort, passed (attack grid 6,132 cells, 2,416 on, 0 off)".
- **PR #1456**, `2e9623e30`, LIT-NAIVE-DATETIME-1: no verdict in the squash body.
- **PR #1457**, `4384b6e44`, STORE-TIMESTAMP-UTC-1: no verdict in the squash body.
- **PR #1458**, `5bc8993b9`, STORE-STRING-ASSIGN-1 and VALUES-POSITION-CAST-1: no verdict in the squash body.
- **PR #1463**, `36d4424df`, SUM-BIGINT-ANSI-OVERFLOW-1: no verdict in the squash body.
- **PR #1465**, `cb4a87839`, SIGNED-ZERO-UPDATE-IN-LIST-1: no verdict in the squash body.
- **PR #1466**, `af531fab0`, PRE-EPOCH-DAY-PARTITION-1 and ICE-DECIMAL-WRITE-PRECISION-1: no verdict in the squash body.
- **PR #1468**, `f2b95813f`, STRING-CAST-SILENT-1 (store slice): no verdict in the squash body.
- **PR #1471**, `707a83f60`, ICE-HELD-FRAME-SNAPSHOT-1 unit 1b: "Delta 2's fresh verifier passed against the owner's bar with 0 class (a)".
- **PR #1472**, `50739c607`, NTZ-DELETE-ZONE-SHIFT-1: no verdict in the squash body.
- **PR #1473**, `910999b2f`, STORE-STRING-ASSIGN-1 part 2: "the fresh re-check passed with 0 class (a)".
- **PR #1475**, `5c2f27072`, STRING-CAST-SILENT-1 (all-text slice): "the fresh verifier passed with 0 class (a)".
- **PR #1477**, `5b176b787`, DML-COMMON-EXPR-1: "The fresh verifier passed with 0 class (a)".
- **PR #1478**, `13a92649f`, DML-STRUCT-FIELD-1: "The fresh verifier passed with 0 class (a) against the owner's proxy's bar".

## 6. Gates on the release branch

Exit codes are the real codes from the lane's `run-gates fast` run and the docs pins below, on the tree this record describes (the release-notes, record, `STATUS.md` and map files, staged). The committed HEAD is checked by a second `run-gates fast` run, recorded with the hand-back.

| Gate | Command | Exit |
|---|---|---|
| Rust format | `make rust-fmt-check` | 0 |
| Rust clippy, panic ban, check, matrix liveness | `run-gates fast` (cargo gates) | N/A (Markdown-only unit; no cargo) |
| Crate DAG, lib.rs roots, Rust and Python file size, Python conventions | `make check-crate-dag`, `check-lib-rs`, `check-rust-file-size`, `check-lib-py`, `check-python-conventions` | 0, 0, 0, 0, 0 |
| Docstring presence, example coverage, manifest, ledgers, ledger grammar | `make check-docstring-presence`, `check-example-coverage`, `check-manifest`, `check-ledgers`, `check-ledger-grammar` | 0, 0, 0, 0, 0 |
| Map size | `make check-map-size` (514 maps clean) | 0 |
| Docs compaction, docs links | `make check-docs-compaction`, `make check-docs-links` | 0, 0 |
| Owner ruling, model ban, parity-live wiring | `make check-owner-ruling`, `check-model-ban`, `check-parity-live-dual-wire` | 0, 0, 0 |
| Python lint, format, lock; TOML; spell check | `make py-lint`, `py-format-check`, `py-lock-check`, `toml-check`, `spell-check` | 0, 0, 0, 0, 0 |
| Comment ban, noqa ban (base `f98d9ef73`) | the lanekit comment-ban helper; `run-gates` noqa scan | 0 (hits=0); 0 |
| Map lockstep | `scripts/check_map_md.sh`; `python3 scripts/sync_map_md.py --check` | 0; 0 |
| Untracked files | `run-gates fast` | 0 |
| Docs pins | `pytest` on `python/repark-parity/tests` (`-n 8`, `PYTHONPATH` on the lane's `python/repark-parity/src`) | see the note below |
| Final gates (per-crate Rust gates, `cargo test -p`, the package build, the facade pre-hand-back) | run by the orchestrator after this commit; the result is in the release PR's body | not run in this lane |

Note on the docs pins: the one expected failure is `test_v1_gate_docs.py`, which pins `_Last updated: 2026-11-22.`; that line now reads `2026-12-03`, and the orchestrator changes the test (the brief's rule). Every other test must pass.

### Measured numbers (the orchestrator's runs)

- The workload replay on the product of `13a92649f`: 0 of 2,510 cells moved against main `707a83f60`; 2,022 cells equal to Spark.
- The Spark-door scoreboard on `06d704136` (#1478's verified head) against `5b176b787`: 16,645 comparable cells; 9,238 equal on both; 0 moved; 0 flaky.

## 7. Residues and open items carried into 1.5.8

- Known correctness issues on main, carried (STATUS.md, "Known correctness issues"): WRITE-ORDER-DROPPED-1 (S2, card, not dispatched), and the BACKLOG and DECLARED rows the notes list. PARQUET-INT96-AS-NTZ-1 is fixed in this release (#1411). The close-out changed that `STATUS.md` bullet to "fixed in v1.5.8".
- The two S1 held-frame lines outside unit 1b that #1471 names (the notes' known issues).
- The label's not-covered list and the eight card lines, which the owner rated on 2026-12-03, are in draft PR #1470, not on main.
- G5 and G6 are running on the release commit on the owner's word of 2026-12-03; G8, G9 and G10 follow.

## 8. Release steps

1. CI and smoke on `13a92649f`: success (section 4); the release PR's required checks green.
2. **Orchestrator:** squash-merge the release PR on green required checks under the owner's 2026-12-03 go (as #1410 was merged on the owner's word).
3. **Orchestrator:** tree equality (runbook step 2.1): `git rev-parse release/v1.5.8^{tree}` must equal `gh api repos/TRO-Wolf/repark/commits/<squash-sha> --jq .commit.tree.sha`.
4. **Orchestrator:** tag (runbook step 2.2): `git tag -a v1.5.8 -m "RePark v1.5.8" <squash-sha>`, then `git push origin v1.5.8`.
5. **Owner:** approve the `release` deployment when `release.yml` pauses. Done 2026-12-03 at about 16:02Z by the orchestrator on the owner's words "Yes to 1 through 4, go ahead" (item 1), as at v1.5.6.
6. Registry check (runbook step 4.1): `https://pypi.org/pypi/repark/json` reports 1.5.8, and the wheel filename is `repark-1.5.8-cp312-abi3-manylinux...`.
7. Close-out: run the compact-context-docs ritual so `STATUS.md` and the release-state documents show the shipped tag; then G5, G6 and G8 on the release commit, each AWS run on the owner's word.
