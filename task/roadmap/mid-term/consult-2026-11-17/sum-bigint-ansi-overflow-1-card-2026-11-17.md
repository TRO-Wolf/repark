# Card SUM-BIGINT-ANSI-OVERFLOW-1: with ANSI on, `sum` over `BIGINT` wraps where Spark raises `long overflow`

**Date:** 2026-11-17. **Filed by:** the records clerk (`claude-haiku-5-5`), from the SUM-DEC-I128WRAP-1 step 0 and its revision (PR #1357, head `2f63e2c7`), under the owner's ruling "defaults on both" (about 23:05, later the same evening; [rulings](../../../wo/ice-v2-flat-aws-label-1/design/rulings-2026-11-17.md), later section).

**Status:** merged 2026-12-01 as #1463 (`36d4424df`). Filed 2026-11-17; built 2026-12-01 on lane branch `fix/sum-bigint-ansi-overflow-1` (decision I), READY_FOR_GATES. See "The build (2026-12-01)" below.

**Severity: S1, label-blocking** (owner, 2026-11-17, "defaults on both", question 4: "S1 by the same class rule").

## Finding

`sum` over a `BIGINT` column with ANSI on adds with a wrapping accumulator. Spark's `Add` per row raises `long overflow` at the first overflowing row; RePark answers the wrapped value. With ANSI off both answer the wrapped value.

## Cells

Sum step 0 (PR #1357, `3fecb0ff`): controls `INT`, `BIGINT` and `DOUBLE`, 150 cells per mode. 17 `BIGINT` cells are silent with ANSI on and none with ANSI off. Native door, 589-cell sample per mode: 15 `BIGINT` cells silent with ANSI on. The critic re-measured 8 `BIGINT` cells: 7 silent with ANSI on (`int/ungrouped/g42`, `g44`, `int/grouped/g42`, `g43`, `g44`, `int/win_running/g42`, `intdf/F.sum/g42`), all equal with ANSI off, and `try_sum` equal.

## Seat

Not diagnosed beyond the unit's shape. Sum sketch §5 puts it as the integer arm of the same aggregate in ANSI mode: it shares only the registration with SUM-DEC-I128WRAP-1's seat A and needs its own cost case.

## Relation

SUM-DEC-I128WRAP-1 (the same registration; a second unit by ruling). The cause is not the decimal wrap.

## Source

SUM-DEC-I128WRAP-1 step 0 sketch, §5 and §6 question 4; step 0 hand-back, "Spark's `Sum`" and "Unit split"; step 0 revision hand-back, items 1 to 9 (the controls); the sum critic's verdict (GAPS), step 4, the `BIGINT` row. PR #1357 (head `2f63e2c7`).

**Append (2026-11-19, ruling 8):** its step 0 starts from decision I (option (1), exact in every phase with the state chosen by input precision; adopted 2026-11-18 about 20:05 UTC with Fable's seven recommendations, [rulings](../../../wo/ice-v2-flat-aws-label-1/design/rulings-2026-11-18.md), item 8) and measures the same determinism table, since Spark's integer `sum` under ANSI may also check per row.

## The build (2026-12-01)

Owner's order of 2026-12-01, item 3; the verifier's attack grid was written before the build. Evidence:
[task/wo/sum-bigint-ansi-overflow-1/](../../../wo/sum-bigint-ansi-overflow-1/) (`evidence/counts.json`,
`evidence/mutants.json`, `evidence/pins/`, `evidence/record_pins.py`).

- **The design, decision I as built.** With ANSI on, a `BIGINT` `sum` adds exactly in every phase (`i128`, one
  `Decimal128(38, 0)` partial) and raises `ARITHMETIC_OVERFLOW` (`long overflow`, SQLSTATE `22003`, Spark's text)
  when a value it produces is past the long range: the ungrouped or grouped total, and each window output row
  (each running or sliding frame). ANSI off and `try_sum` keep DataFusion's and datafusion-spark's accumulators;
  `DECIMAL` and `DOUBLE` answer as before. With ANSI on, the narrow signed integers (`INT`, `SMALLINT`, `TINYINT`) coerce to `BIGINT` and take the checked path: they raise only when the `BIGINT` total passes the long range, as Spark does. The seat:
  `crates/repark-functions/src/aggregate/spark_sum.rs::SparkSum::long`, the accumulators in `sum_long.rs`; design
  note in [aggregate/map.md](../../../../crates/repark-functions/src/aggregate/map.md#sum-bigint-ansi-overflow-1-the-bigint-sum-with-ansi-on). 279 added product lines
  (band 300).
- **The grid on the head** (818 cells, 409 per mode, UTC and New York). ANSI on: EQUAL 187, SILENT 61,
  REFUSED-WHERE-SPARK-ANSWERS 10, BOTH-REFUSED 151 (main: 187, 198, 10, 14). ANSI off: EQUAL 391 and 18 refused,
  as on main. 137 cells moved onto Spark (window 50, doors 48, Iceberg 16, grouped 10, exprs 8, distinct 2,
  filter 2, determinism 1), 0 moved off, 0 answer or store a value that is neither main's nor Spark's. Of the 14
  Iceberg writes where main stored a value Spark does not (7 per zone), the 10 overflowing ones now store nothing.
- **Card lines: the transient cells kept as main's** (ANSI on, both zones, 61). On each, a running add in Spark's
  order leaves the long range while the exact total fits; Spark raises and the head answers the exact total,
  which is main's answer. Doors 24 (SQL 4, `F.sum` 4, `groupBy().agg` 4, `selectExpr` 4, `groupBy().sum` 2, the
  `agg` dict 2, subquery 2, CTE 2); determinism 15 (`repartition` 1, 3, 4 and 8: 3, 2, 3 and 3; unions of
  single-partition reads 3, grouped 1); grouped 10 (SQL, DataFrame, `groupBy(g).sum`, `HAVING`, `ORDER BY`: 2 each);
  Iceberg 6 (CTAS 2 and `INSERT … SELECT` 2 store main's exact `MAX-1`, read 2); window 4 (`OVER ()` 2,
  `OVER (PARTITION BY g)` 2: the frame is the whole partition and its total fits); `FILTER` 2.
- **Card lines: out of scope, refused in both modes on main and the head.** `F.expr('sum(v)')` inside `select`
  ("Physical plan does not support logical expression AggregateFunction"); `F.sum_distinct` does not exist
  (`AttributeError`).
- **The Spark-door scoreboard** (all 51 lanes, release-fast packages): main 9,238 EQUAL of 16,645 and the head
  the same; 0 moved on, 0 moved off; 4 changed while still unlike, all this defect's own cells
  (`aggregates.sum.overflow64.1`, `.store.1`, `.text.1`, `card.SUM-BIGINT-ANSI-OVERFLOW-1.on`), from
  ACCEPTED-WHERE-SPARK-REFUSED to BOTH-REFUSED with the error class and SQLSTATE matching. No flaky cell.
- **Cost** (the grid's four shapes, one exclusive hold, six alternating runs per side, median of five timings each, release-fast packages). ANSI on, head over main: C1 ungrouped 10M 1.013, C2 1,000 groups 1.032, C3 running window 1M 0.864, C4 Iceberg read 10M 1.035; ANSI off 1.021, 1.027, 1.022, 1.006. Worst 1.035 against the 1.15 bar. The plans are main's: only the accumulator inside `sum` changes. The verifier (2026-12-01) re-measured with two more shapes, an ungrouped sum over 100 million rows and a grouped sum with 1,000,000 groups: worst 1.056 (the 1,000,000 groups with ANSI off), `EXPLAIN` identical. **Memory:** each group's state is 16 bytes (decision I's exact partial), so a partition needs more memory before it spills. Under a 64 MB pool over 16 partitions, a grouped sum of 500,000 groups refused with "Resources exhausted" in 3 of 4 runs where main and Spark answer; at 72 MB, with 4 partitions, or under the default pool (relative to RAM, up to 8 GiB) it spills and answers. A loud refusal, never a changed value: rated S3, not label-blocking, by the owner (2026-12-01).
- **Pins.** `python/repark/tests/types/test_sum_bigint_ansi_overflow_1.py`: 108 cases, 29 red on main `2e9623e3`;
  Rust: `crates/repark-functions/src/aggregate/sum_long/tests.rs` (8 tests). The edited Rust pin,
  `sum_tests.rs::non_decimal_sums_keep_datafusions_answers_and_the_linear_rewrite`, asserted main's wrapped
  `-9223372036854775808` with ANSI on; Spark 4.1.2 raises `ARITHMETIC_OVERFLOW` on that cell, and so does the head.
  Three mutants (the ANSI arm off, the window arm off, a strict long bound) each turn a pin red. The
  facade on the head: 49,909 cases, the 4 allow-listed failures only.

Up: [map.md](map.md).
