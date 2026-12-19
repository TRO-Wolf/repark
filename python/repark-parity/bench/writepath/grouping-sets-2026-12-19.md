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
row bags with NULLs and duplicates preserved. Exit 0 means all rows match,
1 means a completed comparison differed, and 2 means the run was incomplete.
Expect 18 JSON lines and exit 1 on each baseline.

This probe measures values only. It cannot certify schema, a refusal, failure
atomicity or AWS behavior. A fix must also test schema and grouping bits, preserve
all controls, exercise other reachable writes and independently check unchanged
snapshots and absent targets after any refusal. See [current work](../../../../STATUS.md#now).
