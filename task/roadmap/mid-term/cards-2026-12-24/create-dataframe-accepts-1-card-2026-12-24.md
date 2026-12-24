# CREATE-DATAFRAME-ACCEPTS-1 — two values that Spark's `createDataFrame` accepts are refused

**Rating: proposed S3 (the orchestrator; not yet rated by the owner).** Refusals where Spark answers, on two
inputs that are uncommon in a `createDataFrame` call. The first is deliberate and pinned; for the second the
neighbouring case 10^20 − 1 is pinned, not this value. No wrong value.
Unit OPT1, which reported them, proposed S2 for each.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** measuring unit OPT1, as
side observations; each repeated by the orchestrator. **Measured:** 2026-12-24 on the wheel of the third
candidate (`416f7a286`); Spark's answers are OPT1's, measured live on Spark 4.1.2. Raw output
outside the tree, in the orchestrator's plan folder (`results/cards-2026-12-24`).

**Status:** filed, not dispatched. Both have been known and pinned since September; neither had a card.

## Findings

1. **An infinite float.** `createDataFrame([(float("inf"),)], "x DOUBLE")`, and the same without a schema, raise
   `PySparkTypeError: createDataFrame does not support infinite float values`. Spark stores the value. The refusal
   is deliberate and pinned (`tests/io/facade_3_create_dataframe_goldens.json`). The engine itself holds an
   infinity from other sources: `SELECT CAST('Infinity' AS DOUBLE)` and a Parquet file with the value both answer
   `inf`.
2. **A wide decimal.** `createDataFrame([(Decimal("9999999999999999.9999"),)], "m DECIMAL(20,4)")` raises a bare
   `decimal.InvalidOperation`; `Decimal("1.5")` into the same column is stored. Spark stores both. By reading:
   `_validate_decimal_envelope` quantizes the value to 18 places, which takes 34 digits for this value, and
   Python's context holds 28. The overnight report of 2026-09-12 has the same bare error for another value,
   10^20 − 1, as OBS-R9-5; that case is pinned as it is (`dec_large_in_envelope` in the same goldens file).

The third side observation of OPT1, a SQL view over a temp view of a `createDataFrame` frame, is card
TEMP-VIEW-OVER-CDF-VIEW-1 of 2026-11-16, which gains the measurement of 2026-12-24.

Up: [map.md](map.md).
