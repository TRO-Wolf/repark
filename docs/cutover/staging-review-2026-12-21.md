# Staging write review, December 21, 2026

**Keep affected writes on verified Spark.** The hosted smoke wheel for
[PR #1644](https://github.com/TRO-Wolf/repark/pull/1644) stored wrong grouping
IDs in two new examples. This local check uses synthetic data. It does not
establish historical exposure, certify a release or change a production label.

## Reproductions

The [72 cases](staging-review-2026-12-21.jsonl) contain the original SQL,
setup, observed staging results and Spark answers. Each expression ran with
ANSI both enabled and disabled for SELECT, INSERT, INSERT OVERWRITE, CTAS,
MERGE and DataFrameWriterV2 append. The 20 grouping writes and 30 XOR writes
that stored wrong rows are test executions. They say nothing about the number
of deployed tables.

| Wheel | SHA-256 |
|---|---|
| [Parent at 5dc7cbc50](https://github.com/TRO-Wolf/repark/actions/runs/50807439374) | `b2086a763908b5caabb2dfb809d8821c2289418ad1dcaef512bc12d9a45c46e2` |
| [Staging at 8f8955817](https://github.com/TRO-Wolf/repark/actions/runs/50812082961) | `a7328c7084693a9862212a9899af01caf4bd8de22d46bb7a1342e86629227e47` |
| Local development wheel used for independent review | `6e587def8451d976d5452b491af6647d071052633a4144cdc6f9903dd5efd5be` |
| Local CI-profile wheel based on 8f8955817 with these fixes | `af80f40e858308463bfb3ba6d7a5a457a1f75d1f5cb242c9c684f7c56ae2f3c1` |

For each grouping list below the query projects `grouping_id()` and
`count(*)` from `u(k INT, v INT)` containing `(1,10), (2,20), (NULL,10)`.
Both engines returned the same number of rows and a count of one in every row.

| GROUPING SETS | Spark 4.1.2 IDs | Staging IDs |
|---|---|---|
| `((NOT(k <> 1)), (k = 1))` | Three 1s and three 2s | Six 0s |
| `((k + v + 1), (v + k + 1), (1 + v + k))` | Nine 0s | Six 1s and three 2s |

The parent refused both shapes. RePark again refuses them before execution
with `GROUPING-SET-EQUAL-KEYS-1`. Boolean equality alone cannot prove that
Spark assigns the same grouping bit. Before replacing equivalent expressions,
the resolver checks the complete set for collisions between different
expression trees. The regression tests also accept a future exact Spark match.

With `spark.sql.groupByAliases=false`, a separate overwrite using
`SELECT k AS a, grouping_id() AS g FROM u GROUP BY GROUPING SETS ((a), ())`
previously replaced a seed row. Spark and the local build now reject it.
Spark read back `(99,99)` and one snapshot from both local targets.
Independent review of the first patch found that a wrapped alias such as
`a + 1` could still replace the target. The guard now inspects names within
each key. It checks ambiguous table qualifiers and joined inputs by planning
the references without the SELECT aliases. An unresolved name, an ambiguous
self-join or a field name mistaken for a standalone column stops the write.
The tests exercise ordinary groups, grouping sets, rollups and cubes.

The self-join check covers quoting, case differences, parentheses and unary
plus. With case sensitivity on and grouping aliases off, `k AS K` cannot
supply a missing input named `K`. The independent reviewer tried 126 invalid
overwrites on the development build. Spark 4.1.2 read the original seed
and a single snapshot from each of six tables. The CI-profile build passed
all 90 focused grouping and XOR tests. Across the 50 disabled-alias
fixtures the only outcome change from staging was
`a3c.s1.keys1240` (`SELECT a AS x FROM p GROUP BY x`). RePark now rejects
it as Spark does. This binding check falls outside the 3,613 row comparisons.

DataFusion 54.1 can cancel repeated XOR operands even when they are null.
After type coercion the session uses Arrow's integer XOR through an internal
function, preserving nulls without disabling other simplifications.
`k ^ k`, `k ^ 1 ^ k`, `k ^ v ^ k` and the control `k ^ v` must match Spark.
Grouping and DataFrame tests cover the same null behavior. Independent
review also caught a mixed-width filter error on temporary views. The
function uses DataFusion's bitwise coercion rules when replanning a view.
Tests use a BIGINT column, a 32-bit literal, a null and a value above 2³².

## Shadow comparisons

The integrated grid captures 3,613 comparisons across 23,289 questions.
Of the 66 comparisons added by the scalar-subquery change, 61 match.
For the other five, the shadow result matches Spark in value and type.
The serving path returns the same values with the following type differences.

| Fixture IDs | Expression | Serving type | Spark and shadow type | Value |
|---|---|---|---|---|
| `sq.s1.scalar237`, `sq.s1.scalar261` | `-(SELECT NULL)` | void | double | NULL |
| `sq.s1.scalar250` | `abs((SELECT NULL))` | int | double | NULL |
| `sq.k97` | scalar INT values ordered descending with LIMIT 1 | bigint | int | 1 |
| `sq.k147` | same values ordered ascending | bigint | int | NULL |

The [grid baseline](../engine/rows-baseline.tsv) retains 2,918 equal results,
148 differences including 135 type differences, and 547 unjudged results
including three shadow panics. The five IDs remain differences. The facade
baseline is unchanged. Every captured ID and its multiplicity must be present.
The checker also compares each difference or unjudged result by ID and
reason. Swapping a panic with a run error now fails even when the counts
stay constant. An update cannot silently drop comparisons. Extra comparisons
require explicit review and recording.

The smoke workflow runs the grid against the imported wheel on integration
pushes and PRs to main. To repeat with that wheel installed in an isolated
Python environment, run from the repository root.

```sh
grid=$(mktemp -d)
export REPARK_ENGINE_SHADOW=rows REPARK_ENGINE_SHADOW_DIR="$grid/records"
python -I scripts/engine_rows.py grid crates/repark-semantics-spark/tests/fixtures \
  "$grid" "$grid/warehouse" "$grid/records"
python -I scripts/engine_rows.py check --grid "$grid/grid-rows.tsv"
```

## Local evidence and limits

The CI-profile wheel completed all 565 live cases including 265 writes.
Spark readback confirmed unchanged tables or absent CTAS targets on the
20 grouping refusals. All 48 XOR cases matched, including 40 writes.
The two groups ran with the original 493 cases on the same artifact.

| Outcome | Count |
|---|---:|
| Matched Spark | 260 |
| Improved from a recorded refusal | 128 |
| RePark alone refused | 81 |
| Both refused | 52 |
| Expected arithmetic overflow | 38 |
| Empty write with a snapshot difference | 4 |
| Rejected create left an empty directory | 2 |

The installed CI-profile wheel produced the same comparison TSV as staging
in one process (SHA-256
`0bbcd4cf3da1ee46b3048b42f4527300c50df6091c7ad654865b30415d635e56`).
Removing all 695 differing or unjudged comparisons caused both commands
to fail and left the baseline intact. Two unsupported collation settings
were refused. The shadow execution path remains disabled by default.

Use the [safety runner](../../python/repark-parity/src/repark_parity/safety/map.md)
with `MODE=live` to recompute the Spark reference and independently read back
writes. The local setup used Python 3.12, Java 17, Spark 4.1.2 and Iceberg 1.11.0.
It covered a single writer per disposable table. A missing list of downstream
consumers now keeps a created snapshot and subsequent reuse unknown in the
[silver review](silver-exposure.md). Private run history is still required.

In 457 additional local comparisons on the CI-profile wheel, 438 outcomes
agreed with Spark, including shared rejections. RePark refused 19 queries
that Spark accepted. Seven involved grouping expressions, six involved
struct fields and six involved case differences in quoted keys.

The independent review also found a valid join that RePark refuses when
grouping aliases are disabled. Spark accepts the following query.

```sql
SELECT 1 AS f, count(*) n FROM u x JOIN (SELECT 1 f) r ON true GROUP BY f
```

Keep affected queries on verified Spark until the exact query and its
writes are qualified.

The implementation comparison used Sail revision `d219a985` under
`crates/sail-plan/src/resolver/expression/grouping.rs`,
`crates/sail-plan/src/resolver/expression/subquery.rs`,
`crates/sail-sql-analyzer/src/expression.rs` and
`crates/sail-plan/src/function/scalar/bitwise.rs`. Spark 4.1.2 supplies the
expected results. Sail uses DataFusion grouping expressions and bitwise XOR.
