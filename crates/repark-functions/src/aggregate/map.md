# map — repark-functions/src/aggregate

## Purpose

**SUM-DEC-I128WRAP-1 (2026-11-17):** Spark's decimal `sum` and `try_sum` on the Spark door. The
parent `aggregate.rs` registers both by name in `functions()` (after DataFusion's defaults and
datafusion-spark, so they replace `sum` and `try_sum`), exports `sum_udaf()` / `try_sum_udaf()`
for the DataFrame arm (`repark-python` `unary_aggregate_udaf`, which also carries `pivot` and
`F.call_function("sum")`), and holds the ANSI rule (`SparkAvgAnsiMode`, `spark_avg_ansi_mode`)
that now also places each `sum`. Only the carry arithmetic is shared with `avg`
(`avg_decimal::WideDecimal`); the accumulators and their batch adds are `sum`'s own. Step 0 and evidence: [task/wo/sum-dec-i128wrap-1/](../../../../task/wo/sum-dec-i128wrap-1/map.md).
**SUM-BIGINT-ANSI-OVERFLOW-1 (2026-12-01):** with ANSI on, a `BIGINT` `sum` is exact in every phase and raises
`ARITHMETIC_OVERFLOW` when a total or a window row is past the long range (decision I); design in
[the section below](#sum-bigint-ansi-overflow-1-the-bigint-sum-with-ansi-on).

## Contents

- `spark_sum.rs` — `SparkSum`, one UDAF per name (`sum`: `Ansi`, `Legacy` after the rule with
  ANSI off; `try_sum`: `Try`) wrapping DataFusion's `Sum` or datafusion-spark's `SparkTrySum`.
  A `Decimal128` input takes the decimal accumulators; with ANSI on an `Int64` `sum` takes
  `sum_long.rs`'s (SUM-BIGINT-ANSI-OVERFLOW-1); every other type delegates unchanged
  (signature, coercion, return type, state, accumulators, retract, `reverse_expr`,
  `simplify_expr_op_literal`, which declines only a decimal literal). `placed` / `legacy` are the
  rule's two arms: with ANSI on a `sum` is placed `Grouped`, `Ungrouped` or `Window`; with ANSI
  off it becomes `Legacy`. A non-decimal `try_sum` keeps datafusion-spark's accumulator, so
  `SlidingFrameReScan` still re-scans its frames (Spark's `TRY` integral add checks each row in
  frame order).
- `sum_decimal.rs` — the decimal accumulators, exact in every phase (decision I, owner 2026-11-18,
  delta 2). Every row and every merged partial is added exactly; no phase before `evaluate`
  checks or marks. The state follows the input precision (`Carrier`): at precision 19 and under
  one raw `i128` column, which conforming input cannot wrap (rows × 10^19 stays under 2^127);
  from precision 20 the low word and an `Int64` wrap count. Input past its declared precision
  (a non-conforming Parquet file; Spark refuses the read) is still added exactly, so its total
  past the result precision answers NULL or raises `ARITHMETIC_OVERFLOW` like any other; only a
  precision-19-and-under partial that passes 128 bits in a multi-phase plan raises the error
  "past its declared precision" instead, in every mode and in `try_sum` (no marker; delta 3). Each non-window total is checked once at
  `evaluate` against the result precision (`|exact| < 10^p`): `ARITHMETIC_OVERFLOW` with the
  `try_sum` hint with ANSI on, NULL with ANSI off and in `try_sum`. `DecimalSum` (ungrouped, and
  every window frame, retracting; a window checks each frame, `NUMERIC_VALUE_OUT_OF_RANGE`);
  `DecimalSumGroups` (grouped; `convert_to_state` keeps DataFusion's partial-skip path);
  `DecimalSumDistinct` (the mixed `DISTINCT`, unchanged). An ungrouped or window batch adds
  with a four-lane checked `i128` sum (Arrow's `sum_checked` with nulls) and falls back to the
  per-row carry when it overflows, so no batch wraps uncounted whatever the declared precision.
- `sum_long.rs` — **SUM-BIGINT-ANSI-OVERFLOW-1 (2026-12-01):** `LongSum`, `LongSumGroups`,
  `LongSumDistinct`: exact `i128` totals, one `Decimal128(38, 0)` partial (`EXACT`), and the long-range check at
  `evaluate`. Design: the section below; unit tests in [sum_long/tests.rs](sum_long/tests.rs).
- `sum_tests.rs` — the unit's Rust pins: the exact total and its one check in both modes (SQL),
  the window's per-frame check, the distinct sum, every partial order and a final step's spill,
  128-bit wraps and their return from precision 20, the 38-digit limit, the one- or two-column
  state at precision 19 and 20, the narrow state's raw total (no marker), the wide carrier
  through an Arrow IPC round trip, a spilling aggregate, `RepartitionExec` and skipped partials
  at precision 19, 20 and 38, every arm's retracting sliding accumulator, and the delegated
  non-decimal answers and linear-rewrite hook (a `BIGINT` total past the range raises with ANSI on since
  SUM-BIGINT-ANSI-OVERFLOW-1).
- `sum_precision_tests.rs` — delta 3's Rust pin: an ungrouped `update_batch` at precision 19
  and 20 over values past the declared precision (one batch, with and without nulls) counts
  every wrap: NULL or `ARITHMETIC_OVERFLOW` at `evaluate`, the narrow state's error, the wide
  state's wrap count; and a window frame retracts such a batch exactly.

## Pointers

- Up: [../map.md](../map.md)
- Session-level K2-R pin: [../../../repark-spark/src/extension/sum_window_tests.rs](../../../repark-spark/src/extension/sum_window_tests.rs)
- Facade pins: [../../../../python/repark/tests/types/test_sum_dec_i128wrap_1.py](../../../../python/repark/tests/types/test_sum_dec_i128wrap_1.py),
  [../../../../python/repark/tests/types/test_sum_bigint_ansi_overflow_1.py](../../../../python/repark/tests/types/test_sum_bigint_ansi_overflow_1.py)

## SUM-BIGINT-ANSI-OVERFLOW-1: the BIGINT sum with ANSI on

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
- **The seat.** `spark_sum.rs::SparkSum` takes these accumulators when its mode is `Ansi` and the result type
  is `Int64` (every signed integral input coerces to `Int64`). With ANSI off (`Legacy`, placed by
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
