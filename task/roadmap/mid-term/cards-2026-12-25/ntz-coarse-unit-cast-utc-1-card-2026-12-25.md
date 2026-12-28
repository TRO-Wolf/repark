# NTZ-COARSE-UNIT-CAST-UTC-1 — a wall-clock timestamp in seconds or milliseconds, cast to TIMESTAMP, is read as UTC where Spark reads it in the session zone

**Rating: proposed S1 (the orchestrator; not yet rated by the owner).** A timestamp column without a zone whose
unit is seconds or milliseconds gives the wrong instant when it is cast to `TIMESTAMP`: RePark reads its wall
clock as UTC, Spark reads it in the session's time zone. In a New York session the instant is four hours off in
summer. There is no error, and an INSERT stores it. The same column in microseconds is right. The published
1.5.13 has it.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the unit that measured the
class of #1716 ahead of its second fix round, as an older cause beside that class. **Measured:** 2026-12-25 by the
orchestrator, on a Parquet file of its own (written by pyarrow, one wall clock of 2024-07-01 12:00:00 in a column
of each unit), on the 1.5.13 from PyPI and on the hosted wheel of #1723 (`1862d922f`), whose product code is
`staging`'s, against Spark 4.1.2 with the Iceberg 1.11.0 runtime, live, session zone America/New_York. Raw outputs
are outside the tree, in the orchestrator's plan folder (`results/timestamp-unit-older`).

**Status:** open. Handed to the second fix round of #1716, which works on the rule that widens timestamp units.

## Finding

Three columns read by `spark.read.parquet`, each `timestamp_ntz` on both engines, six cells each: 18 cells. Spark
answers all 18. The two RePark builds give the same answer in every cell: 8 equal Spark, 10 differ.

| Cell | seconds | milliseconds | microseconds |
|---|---|---|---|
| `CAST(c AS TIMESTAMP)` | **differs** | **differs** | equal |
| `col("c").cast("timestamp")` | **differs** | **differs** | equal |
| `to_timestamp(c)` | **differs** | **differs** | equal |
| `CAST(c AS TIMESTAMP) = TIMESTAMP '2024-07-01 12:00:00'` | **differs** | **differs** | equal |
| `INSERT INTO t SELECT rid, CAST(c AS TIMESTAMP)`, `t` an Iceberg table | **differs** | **differs** | equal |
| `typeof(c)` | equal | equal | equal |

- Spark's instant is 1719849600, noon in New York. RePark's is 1719835200, noon in UTC.
- The comparison is false where Spark's is true.
- The stored tables, read back by Spark from the same files, hold 1719835200 for both RePark builds in the seconds
  and the milliseconds column, and 1719849600 in the microseconds column.

The measuring unit's own grid counts the milliseconds cast wrong in value in 24 of 32 cells of a default session,
on the base of #1716 and on its head alike, and right in 32 of 32 for the microsecond column.

An Iceberg table holds no such column; it comes from outside, for example from a Parquet file written by another
tool.

## Until it is repaired

Cast to `TIMESTAMP_NTZ` first: `CAST(CAST(c AS TIMESTAMP_NTZ) AS TIMESTAMP)` gives Spark's instant for both units
on both builds. So do `CAST(CAST(c AS STRING) AS TIMESTAMP)` and `to_utc_timestamp(c, '<the session zone>')`.

## Cause

Not traced. The microsecond column takes a road that is right, so the seat is where a coarser unit is cast.

## Repair

The cast of a wall clock to an instant reads the wall in the session zone whatever its unit, on both doors and in
the DataFrame API, pinned with answers recorded from live Spark for seconds, milliseconds and microseconds, in two
zones and in the stored form. The unit also says which other functions take the same road (the measuring unit named
seven more older causes around timestamp units; each is measured and carded or closed).

Up: [map.md](map.md).
