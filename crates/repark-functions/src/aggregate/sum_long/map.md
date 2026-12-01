# map — repark-functions/src/aggregate/sum_long

## Purpose

SUM-BIGINT-ANSI-OVERFLOW-1 (2026-12-01, S1, label-blocking): the unit tests of [../sum_long.rs](../sum_long.rs),
the `BIGINT` accumulators of `sum` with ANSI on. Card:
[sum-bigint-ansi-overflow-1](../../../../../task/roadmap/mid-term/consult-2026-11-17/sum-bigint-ansi-overflow-1-card-2026-11-17.md);
evidence: [task/wo/sum-bigint-ansi-overflow-1/](../../../../../task/wo/sum-bigint-ansi-overflow-1/); facade pins:
`python/repark/tests/types/test_sum_bigint_ansi_overflow_1.py`.

## Design

- **The divergence.** With ANSI on, `sum` over `BIGINT` wrapped: `SparkSum` handed every non-decimal input to
  DataFusion's `Sum`, which adds with `add_wrapping` in every phase. Spark 4.1.2 raises `ARITHMETIC_OVERFLOW`
  (`long overflow`, SQLSTATE `22003`).
- **Decision I** (owner 2026-11-18, item 8; the build brief of 2026-12-01): exact in every phase, then raise when a
  value the aggregate produces is past the long range. An ungrouped or grouped `sum` checks its total; a window
  checks each output row, which is each running or sliding frame's value.
- **Why not Spark's order.** Spark checks every add: rows in row order inside a partition, then the partials in
  partition-index order. A running total that leaves the range while the total fits (a transient) therefore raises
  or answers by partitioning (`[MAX, 1, -2]` raises at `repartition(1)`, answers `MAX-1` at `repartition(2)`). A
  total past the range raises in every partitioning, and so does the head. On a transient the head answers the
  exact total, which is main's answer: those cells stay as main has them and are card lines, not code.
- **The seat.** `../spark_sum.rs::SparkSum` takes these accumulators when its mode is `Ansi` and the result type
  is `Int64` (every integral input coerces to `Int64`). With ANSI off (`Legacy`, placed by
  `spark_avg_ansi_mode`) and in `try_sum`, DataFusion's and datafusion-spark's accumulators answer unchanged;
  `DECIMAL` and `DOUBLE` are untouched.
- **The state.** One `Decimal128(38, 0)` column (`EXACT`) holds each partial exactly: n rows stay under n·2^63,
  far below 10^38. `convert_to_state` widens each row, so the partial-skip path stays.
- **The batch add.** Without nulls each value is split into its arithmetic high 32 bits and its low 32 bits; each
  half sums in `i64` (no overflow under 2^31 rows a chunk, and the loops vectorize) and the halves recombine in
  `i128`. With nulls the rows add one by one in `i128`.
- **The accumulators.** `LongSum` (ungrouped, and every window frame: it retracts, so `sliding_frame_rescan`
  never re-scans it); `LongSumGroups` (grouped, `GroupNullState`; raises at `evaluate` when any emitted group is
  past the range); `LongSumDistinct` (`sum(DISTINCT)`; its list-of-`Int64` state is DataFusion's, so
  `state_fields` delegates).
- **The error** is Spark's text, `[ARITHMETIC_OVERFLOW] long overflow. Use 'try_add' … SQLSTATE: 22003`; the
  error map turns the head into `ArithmeticException`.

## Contents

- [tests.rs](tests.rs) — `#[cfg(test)] mod tests;` in `../sum_long.rs`: the split batch total against an `i128`
  sum on edge sets; the long range as the bound on both sides; ungrouped totals that fit (a transient included)
  and that raise; exact partials through `state` and `merge_batch`; a sliding frame that raises on one frame and
  retracts back; the distinct total through its state; grouped exact partials, the raise and `convert_to_state`;
  and on a four-partition session, every phase and frame with ANSI on and off, `try_sum` NULL in both.
