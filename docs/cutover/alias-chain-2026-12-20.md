# A second alias can hide a grouping column

The published Linux 1.5.13 wheel and the December 20 integration build
both returned and stored incorrect results on a five-row local fixture.
Hold affected writes on the verified Spark path. Keep the historical
snapshots for review. The original 445 cases did not include this form.

```sql
SELECT k AS a, max(k) AS k
FROM u
GROUP BY GROUPING SETS ((k), (a))
```

The input has a physical column named `k`. The second select item also
names its output `k`. Treating the latter as the only possible binding
hid the collision with `a`. For the input keys 1, 1, NULL, 2, 3, Spark
returns eight rows. For each non-null key there is one pair `(key, key)`
and one pair `(NULL, key)`. The two null-key groups each yield `(NULL, NULL)`.
The affected wheels repeat `(key, key)` in place of `(NULL, key)`. Row counts,
schemas and the number of commits agree even when the values differ.

## Reproduction and scope

| Artifact | SHA-256 |
|---|---|
| Published `1a56a85b7` | `41c6b860696a8d7cef0fae93188b29f9e12fb3d044f45c68430d5b6972c841e9` |
| [Staging `26433b346`](https://github.com/TRO-Wolf/repark/actions/runs/50718293951) | `b3c2abb6235f15c97add40d81622fd6d77c2584c8f6dffb0494c39bab241a9e7` |
| Local containment build, same base | `73376439bde55a4f8bffc34fa802621f8c57f45ab819a912088ac1399e69e4aa` |

The [additional 48 cases](alias-chain-2026-12-20.jsonl) cover the pair in
both orders, a third key, and a control that groups only on physical columns.
Each runs with ANSI on and off through SELECT, INSERT, INSERT OVERWRITE,
CTAS, MERGE and DataFrame `writeTo` append. Spark 4.1.2 with Iceberg 1.11.0
read both sides from separate disposable Hadoop warehouses in UTC.

| Outcome | Published | Staging | Local containment |
|---|---:|---:|---:|
| Incorrect reads | 6 | 6 | 0 |
| Incorrect stored rows | 30 | 30 | 0 |
| Matched controls | 12 | 12 | 12 |
| Named refusals | 0 | 0 | 36 |

The two affected wheels agreed in all 48 cases. The `staging` field records
the unsafe behavior for regression tests. The `spark` field is the expected
result. The `policy` field permits the existing `GROUPING-SET-ALIAS-KEY-1`
safeguard only on the 36 affected forms. The stored table, files and snapshots
must remain unchanged on refusal. CTAS must leave no table. A correct answer
counts as an improvement. Keep the general solution and independent review open.

After [safety setup](../../python/repark-parity/src/repark_parity/safety/map.md),
run the family or the full live suite on the same wheel.

```sh
make qualify-safety FAMILY=chain REUSE=0
make qualify-safety MODE=live REUSE=0
```

## Historical checks

Trace resolved grouping keys through views, generated SQL and DataFrame writes.
Look for projections whose output name masks a physical key while a second
key refers to that input through a select alias. Keep unresolved bindings
unknown. Compare complete row multisets from the original input snapshots
against an independent Spark rebuild at a separate destination. Check
multiplicity, grouping bits, null positions, schema and downstream joins.
Hold affected readers and preserve original metadata until the operator has
reviewed the rebuild and rollback route. No live catalog or historical
deployment is established by these local results.
