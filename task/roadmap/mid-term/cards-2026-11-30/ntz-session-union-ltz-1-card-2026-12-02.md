# Card NTZ-SESSION-UNION-LTZ-1: a `UNION ALL` over TIMESTAMP literals or `CAST(text AS TIMESTAMP)` types as `TIMESTAMP_LTZ` in a session built with `spark.sql.timestampType=TIMESTAMP_NTZ`

**Date:** 2026-12-02. **Filed by:** the records clerk (`claude-haiku-5-5`), from the owner's answers of 2026-12-02 about 11:40Z.

**Rating:** S1, not label-blocking, no seat before the label (owner, 2026-12-02 about 11:40Z). The owner's answers are in [rulings-2026-12-02.md](../../../wo/ice-v2-flat-aws-label-1/design/rulings-2026-12-02.md), section 3, item 1.

## The divergence

Outside UTC, in a session built with `spark.sql.timestampType=TIMESTAMP_NTZ`, a `UNION ALL` over `TIMESTAMP` literals, or over `CAST(text AS TIMESTAMP)`, types its column as `TIMESTAMP_LTZ`. A plain `SELECT` of the union shows the wall shifted by the zone offset. `MERGE` stores the shifted wall. `INSERT ... SELECT` of the same union stores the right wall. The defect is the union's typing. It is not a `MERGE` defect, and it is not a fall-back-hour effect.

## Measurements

Fable's measurements on main `5bc8993b9`, Spark 4.1.2, local catalog. The same answers hold on the package before #1465 and on the #1472 head.

- 342 cells: New York default 114 of 114 equal; New York NTZ and Tokyo NTZ each 48 wrong stores and 7 refusals.

## How it was found

The orchestrator's 2026-12-02 candidate: `MERGE … WHEN MATCHED THEN UPDATE SET *` from a temp view, in a New York session built with NTZ, stored `01:30` where Spark stores `05:30`. An earlier reading called this a fall-back-hour effect. That reading is withdrawn. The cause is the `UNION` typing above, not a `MERGE` defect and not a fall-back-hour effect.

## Card lines

- `to_timestamp(text)` types as `TIMESTAMP_LTZ` under a built NTZ session, and `INSERT ... SELECT` of it stores the wall 5 hours late.
- `VALUES` with a `NULL` beside a `TIMESTAMP` literal refuses under a built NTZ session.

## Workload

No workload case sets the timestamp type.

## Pointers

- [TIMESTAMP-LTZ-EXPLICIT-CAST-1](../timestamp-ltz-explicit-cast-1-card-2026-11-27.md), "Still unlike", item 3, which links here.
- The label text: [label-text.md](../../../wo/ice-v2-flat-aws-label-1/design/label-text.md), section 2.1, item 11. Its line reads: "sessions that use spark.sql.timestampType=TIMESTAMP_NTZ, built or set later, are not covered."
- Up: [map.md](map.md).
