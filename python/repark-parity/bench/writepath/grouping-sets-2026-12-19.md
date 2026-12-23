# GROUPING SETS reproduction · December 19, 2026

Two forms silently persisted wrong rows on the released wheel and the build
containing CONT2. **Avoid these forms as write sources on both builds.** This is
a small local reproduction of two [S0 reports](../../../../task/roadmap/mid-term/cards-2026-12-18/map.md).
It gives no estimate of prevalence in production.

## Results

Each entry below counts **equal comparisons / attempted comparisons per wheel**.
Each column includes ANSI on and off. Spark read both engines' committed tables.
Both runs completed and emitted byte-identical [raw results](grouping-sets-2026-12-19.jsonl).

| Query shape | SELECT | INSERT | CREATE TABLE AS SELECT |
|---|---|---|---|
| Control with `(k), (v)` | 2/2 | 2/2 | 2/2 |
| Equivalent keys, `(nvl(k, 0)), (v), (coalesce(k, 0))` | 0/2 | 0/2 | 0/2 |
| Alias beside original, `k AS a` and `(k), (v), (a)` | 0/2 | 0/2 | 0/2 |

Row counts alone miss these failures. With equivalent keys both engines returned
eleven rows. Spark returned `(1, NULL, 2)` twice and RePark returned it once.
With the alias, Spark's row `(1, NULL, 6, 2)` had a different grouping ID from
RePark's `(1, NULL, 1, 2)`. The differences survived both writes.

## Exact inputs

| Build | Revision | Wheel SHA-256 |
|---|---|---|
| [PyPI 1.5.13](https://pypi.org/project/repark/1.5.13/#files), cp312 abi3 manylinux_2_17 x86_64 | `1a56a85b7c06bfc6665135f16b014c0718c80ecf` | `41c6b860696a8d7cef0fae93188b29f9e12fb3d044f45c68430d5b6972c841e9` |
| [CI wheel](https://github.com/TRO-Wolf/repark/actions/runs/50486957653), artifact 17309873822, cp312 abi3 manylinux_2_39 x86_64 | `092d263573ee462488d34df9899332aa604435cc` | `e1e107ec6f8164c0e022d17e7cc08ec0c952b2c0c36e77282de6ba373cec84b6` |

Both builds identify as 1.5.13. The branch base `5342d268c` differs from the
CI revision only in workflow files. CI artifacts expire. For a fresh build record
the new hash and source revision alongside the output.

## Reproduce

Use a fresh Python 3.12 environment per wheel, Java 17 and the Spark 4.1 Scala
2.13 Iceberg runtime jar. Set `WHEEL` and `SPARK_ICEBERG_JAR` to absolute paths.
Run from the repository root with no existing Spark session.

```sh
export SPARK_ICEBERG_JAR=/path/to/iceberg-spark-runtime-4.1_2.13-1.11.0.jar
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$(command -v python)"
sha256sum "$WHEEL"
python -m pip install "$WHEEL" pyspark==4.1.2 pyarrow==25.0.0
result=$(mktemp)
python python/repark-parity/bench/writepath/probe_grouping_sets.py > "$result"
```

[The probe](probe_grouping_sets.py) uses UTC and two private local Hadoop
warehouses. It checks the five source rows agree before comparing unordered
row bags with NULLs and duplicates preserved. Exit 0 accepts matching rows or
a verified named refusal for the affected family. Exit 1 indicates a difference
and 2 an incomplete comparison or failed safety check. Inspect the verdicts
separately. The original 18 comparisons above omit the new `shadow` case.
The current probe emits 24 JSON lines. Exclude `shadow` when comparing with
the archived wheel runs.

## Local candidate

December 19, `lane-bravo` on `5342d268c`, with the local changes in this tree.
The owner approved **temporary refusal** on December 19. The changes await
review and release. Existing data and published wheels are unchanged.

The shared planner compares grouping expressions after substituting positions.
For each SELECT it checks for a collision between different spellings of a
possible Spark key, or an alias and another expression referring to its source.
It preserves exact repetitions and keeps ordinary GROUP BY outside the check.
The Spark CTAS path also checks its extracted SELECT before creating a table.
The outer DDL alone missed all four CTAS writes in the replay.

- `GROUPING-SET-EQUAL-KEYS-1` covers the measured function synonyms, reordered
  operands, reversed comparisons, negations and IN lists. This is a finite set
  of comparisons. Other expressions may still differ from Spark.
- `GROUPING-SET-ALIAS-KEY-1` covers a bare projection alias beside its source
  or another alias of that source. For a possible collision the planner checks
  the input schema. A unique matching field on a single named relation takes
  precedence over the projection alias. The planner qualifies that key with
  the relation name or alias and repeats the safety checks before execution.
  Unresolved collisions, joins, derived inputs and statements with CTEs can
  still be refused. Review generated queries before rollout.

The [24-case output](grouping-sets-candidate-2026-12-19.jsonl) records twelve
matches and twelve named refusals across both ANSI settings. Spark read the
control and alias-shadowing writes and found no rows or new snapshot after
any rejected INSERT. Both catalogs reported absent targets after rejected CTAS.
[Regression tests](../../../repark/tests/writes/test_standard_grouping_keys.py)
also verify seeded files byte for byte, overwrite, replacement, MERGE, DataFrame
ROLLUP and CUBE, grouping bits, exact repeats and distinct expressions.

### What changed in the 341 statements

The [per-case comparison](grouping-sets-replay-2026-12-19.tsv) covers the
original #1630 suite in order. Baseline verdicts reproduced exactly. Spark
4.1.2 with Iceberg 1.11.0 independently read the 117 write targets per build.
The last column summarizes the 21 formerly wrong writes only. The two metadata
columns give the Hadoop version hint and metadata file count separated by `|`.
`None` means no metadata directory. A dash means the check does not apply.

| Result | Base | Candidate |
|---|---:|---:|
| Equal | 137 | 137 |
| Wrong read | 67 | 0 |
| Wrong write | 21 | 0 |
| Only RePark refused | 60 | 148 |
| Both refused | 52 | 52 |
| Refusal left an empty metadata directory | 2 | 2 |
| Setup failed | 2 | 2 |

All 68 equivalent-key and 20 alias failures now stop before execution.
Seventeen existing targets retained only their seed row and the same metadata
version. Four CTAS targets remained absent. Coverage includes copy-on-write
and merge-on-read, INSERT, overwrite, CTAS, MERGE, `writeTo`, a native INSERT,
views, nested queries, expression APIs, ROLLUP and CUBE. No Hive or mixed-list
control changed verdict.

**All 137 originally correct queries still match Spark.** The initial safeguard
also refused `f2-shadow`. With real columns `k` and `v`, `SELECT v AS k,
grouping_id(), count(*) FROM u GROUP BY GROUPING SETS ((k), (v))` now returns
all seven expected rows, including duplicates and grouping bits. That query
was the only change in verdict from the initial safeguard. With case-sensitive
matching enabled, an alias `K` does not match the input `k`. In that variant
Spark returns rows and RePark still raises `GROUPING-SET-ALIAS-KEY-1`.

Two unrelated scalar-subquery errors (`f4-w-ctas-p2n`, `f4-w-save-p2n`) left
empty metadata directories on both builds. Spark saw neither table. A temporary
view shadowed `t` during two setups. In fresh sessions `f6-r-df-filter` refused
and `x-alias-shadow` matched Spark. These isolated checks do not change the
ordered totals. The 341 cases give no estimate of production prevalence.

### Reproduction scope

Both local modules were built with `cargo build --locked -p repark-python
--features extension-module`, using Python 3.12, dev profile without debug
symbols and separate package directories. The environment's installed
distribution metadata reported 1.5.5. Module identity here follows the local
build paths and binaries, never the distribution label. A fresh Spark run reproduced the
saved answers byte for byte. Both comparisons also used fresh Spark reads of
RePark targets. The 24-case probe runs both engines from scratch. The original suite and runner are external
to this checkout. Use these SHA-256 values to identify the inputs.

| Input | SHA-256 |
|---|---|
| Original `spark.cases.json` | `3bdee1880a29d8ebef907484ca8367fe0b2b78decfaad096d9ede17c5f09563a` |
| Saved and regenerated `spark.jsonl` | `37718c9c55a138540b99eda6fe0dc0a574b1fd1290e4103db32df38df2c2738b` |
| Local candidate `_native.abi3.so` | `e1392134582362990b12ef145f7eeddec3e404bb9cf9895471a3c5fc107275a0` |

Comparison reference only, Sail `d219a985` preserves grouping sets in
`crates/sail-sql-analyzer/src/expression.rs` (`from_ast_grouping_expression`).
Its `crates/sail-plan/src/resolver/expression/grouping.rs`
(`resolve_expression_grouping_sets`) resolves names before DataFusion
deduplication. Spark supplied all expected answers.

## Exposure and recovery

The incident cards report read failures on 1.5.12. Both 1.5.13 builds above
persisted bad rows. Earlier exposure is unknown. The tracked dbt macros and
[cutover inventory](../../../../docs/cutover/inventory.md) do not establish
exposure. Review resolved SQL, DataFrame expressions and view definitions for
the affected operations. No production history or AWS data was inspected.

1. Pause the affected write and retain the input snapshots, target history,
   settings and exact statement. Include downstream tables fed by a bad read.
2. Replay against the original input snapshots with Spark. For an append or
   MERGE, start from a copy of the last verified target state. Compare both
   multiset differences, schema and grouping bits. Counts alone are insufficient.
3. Rebuild into a separate table. Verify it independently before any approved
   cutover. If source snapshots or intervening writes are missing, record the
   result as uncertain. Do not roll back blindly over later valid writes.
4. If reverting this candidate, keep affected jobs paused or on verified Spark.
   Returning to either measured build reintroduces the silent failure.

In a disposable recovery run Spark rebuilt all four baseline CTAS results
into sibling tables from their original inputs, preserving the original
snapshot IDs. All rebuilt row bags and column names and types matched Spark.
Each original and rebuilt table had 11 rows. The two equivalent-key originals
each had four surplus and four missing rows. The alias originals each had
eleven surplus and eleven missing rows. Production rollback, concurrent writes
and AWS recovery remain untested.
