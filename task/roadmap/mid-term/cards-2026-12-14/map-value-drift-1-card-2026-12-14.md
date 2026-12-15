# MAP-VALUE-DRIFT-1 — two drift records on constant maps come from today's kernels, not the bridge

**Rating: not rated.**

**Date:** 2026-12-14. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** BERR1's build rounds and its check, after the bridge began to call `map` with its key and value lists.

## Findings

1. **A constant map records `retyped/analyze/spark_nullability`.** For `map('a', 1)`, Spark and the bound plan say
   `valueContainsNull=false`. Today's DataFusion map kernel gives a nullable value field. The rows are equal. The
   difference is in today's kernel, not in the bridge.
2. **A map with a `TIMESTAMP_NTZ` value answers a UTC timestamp.** Corpus statements 40165 and 68247 are recorded as
   counted drift `retyped/analyze/spark_ltz_timestamp_cast`. The bridged answer differs from Spark's. It belongs with
   the drift unit; the drift measurement of 2026-12-14 names `spark_ltz_timestamp_cast` as one of its rules
   ([drift step 0](../../../../docs/engine/drift-step-0-2026-12-14.md)).

Up: [map.md](map.md).
