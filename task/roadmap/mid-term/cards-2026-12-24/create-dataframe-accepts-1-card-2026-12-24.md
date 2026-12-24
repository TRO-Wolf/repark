# CREATE-DATAFRAME-ACCEPTS-1 — two values that Spark's `createDataFrame` accepts are refused

**Rating: proposed S3 (the orchestrator; not yet rated by the owner).** Errors where Spark answers. No wrong value.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** measuring unit OPT1, as
side observations; each repeated by the orchestrator. **Measured:** 2026-12-24 on a release build of `staging`
`72c87ec10` and on Spark 4.1.2 live.

**Status:** filed, not dispatched. Both have been known and pinned since September; neither had a card.

## Findings

1. **An infinite float.** `createDataFrame([(float("inf"),)], "x DOUBLE")`, and the same without a schema, raise
   `PySparkTypeError: createDataFrame does not support infinite float values`. Spark stores the value. The refusal
   is deliberate and pinned (`tests/io/facade_3_create_dataframe_goldens.json`). The engine itself holds an
   infinity from other sources: `SELECT CAST('Infinity' AS DOUBLE)` and a Parquet file with the value both answer
   `inf`.
2. **A wide decimal.** `createDataFrame([(Decimal("9999999999999999.9999"),)], "m DECIMAL(20,4)")` raises a bare
   `decimal.InvalidOperation`; `Decimal("1.5")` into the same column is stored. Spark stores both. The overnight
   report of 2026-09-12 has it as OBS-R9-5: the quantize step runs in Python's 28-digit context; pinned as it is.

The third side observation of OPT1, a SQL view over a temp view of a `createDataFrame` frame, is card
TEMP-VIEW-OVER-CDF-VIEW-1 of 2026-11-16, which gains the measurement of 2026-12-24.

Up: [map.md](map.md).
