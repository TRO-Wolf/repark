# PRE-EPOCH-DAY-PARTITION-1 — a pre-epoch `day` partition value differs from Spark's, and RePark's reader misses a range over its own file

**Rating: proposed S1 (the replay, 2026-11-21); the owner has not rated it.**

**Date:** 2026-11-21. **Filed by:** the records clerk (`claude-haiku-5-5`).
**Source:** an outside gap-map audit of 2026-11-21 (finding id `NEW-fork-2`), replayed on main `dac2af61` by an Opus 5.5 agent on 2026-11-21. The replay measured the read impact that the audit did not.

**Status:** fixed on the fork lane, 2026-12-01, not merged: RePark branch `fix/ice-decimal-write-precision-1`, fork branch `fix/pre-epoch-day-decimal-precision` at `4388b8b9` (one pin bump with ICE-DECIMAL-WRITE-PRECISION-1). Evidence: [task/wo/pre-epoch-day-partition-1/](../../../wo/pre-epoch-day-partition-1/).

**Severity: S1 (proposed).** Wrong partition metadata, plus a measured silent miss in RePark's own reader.

## Finding

Setup for the `[M]` cells: Spark 4.1.2 with the Iceberg 1.11.0 jar, Java 17, session zone UTC, ANSI on; RePark built from main `dac2af61`.

- **[M] Spark.** The partition for the row is `ts_day=1969-12-30`.
- **[M] RePark.** The partition is `ts_day=1969-12-31`. A cold Spark read of `.files` confirms it.
- **[M] Controls.** Equality and an unfiltered read find the row on both engines, as the audit said.
- **[M] Spark reading RePark's file.** Spark finds the row for `<`, `>=`, `BETWEEN` and CAST-to-DATE. Java widens its pre-epoch projection.
- **[M] RePark reading its own file.** Through `register_table`, RePark returns `[]` for `ts BETWEEN '1969-12-30 00:00' AND '1969-12-30 23:59:59.999999'`. The same read on Spark's file returns `[1]`.

## Why S1

The partition metadata is wrong, and RePark's own reader silently drops the row for a range over the true day. The audit measured only equality and cold Spark reads, so it reported no read impact; the replay measured one.

## Scope

The pre-epoch day transform on write, and RePark's read of a pre-epoch day partition it wrote. The replay's day-read probe files (basenames) are `day_prune.py`, `day_prune_adopt.py`, `day_prune_repark.py` and `cold_read.py`; the verdict does not map each probe to a cell.

**Label path:** owner to decide (depends on the workload's reach).

**Rated 2026-12-01 by the owner (item A7):** S1, label-blocking. "It is fixed in the fork lane with ICE-DECIMAL-WRITE-PRECISION-1, one pin bump for both. The day partition floors before 1970, and the reader still finds rows in files already written with the old value. The verifier's grid covers day, hour, month and year, both sides of midnight, with and without fractional seconds. If the unit stalls, it becomes a named input condition in the label and stops blocking."

## Fix (2026-12-01, fork lane, builder `claude-opus-5-5`)

**Design.**
- **The day transform floors.** The fork's `day` over `timestamp`, `timestamptz`, `timestamp_ns` and `timestamptz_ns` is `floorDiv(value, unit per day)`, as Iceberg Java's `DateTimeUtil.convertMicros` computes (read from `javap` of the 1.11.0 runtime jar). The old code truncated the seconds toward zero.
- **The projection still finds old-value files.** Java's `ProjectionUtil.fixInclusiveTimeProjection` widens a pre-epoch literal `v`: `<` and `<=` use `v + 1`, `=` becomes `IN (v, v + 1)`, `IN` adds `v + 1`. The fork applied it to `day` over `timestamp` (NTZ) only; it now applies it to every timestamp type. Java's `fixStrictTimeProjection` (`>` and `>=` use `v + 1` when `v <= 0`; `!=` becomes `NOT IN (v, v + 1)`; `NOT IN` adds `v + 1`) is new for `day` over a timestamp type, so a file with the old value never counts as fully matching. RePark's metadata-only `DELETE` (`can_delete_using_metadata`) and the fork's residual filter read the strict projection.

**Grid B on the head** (1,296 cells, Spark 4.1.2 with Iceberg 1.11.0): 96 cells moved onto Spark, 0 moved off, 0 changed between two unlike classes. Classes: EQUAL 1,084 (main 988), SILENT 32 (main 128), REFUSED-WHERE-SPARK-ANSWERS 104, BOTH-REFUSED 76. Every `days`/`day` cell over `TIMESTAMP` is EQUAL. The old-value fixture reads (`rf`) on the timestamp families: 72 observations moved onto Spark, none moved off. The 32 SILENT and 104 refused cells are the out-of-scope lines below, unchanged from main.

**Pins:** `python/repark/tests/writes/test_pre_epoch_day_partition_1.py` (69 Spark cells, red on main in four of its five tests). **Mutants** ([mutants.json](../../../wo/pre-epoch-day-partition-1/evidence/mutants.json)): the truncating transform turns three pin tests red and the NTZ-only widening one. With the strict fix off, no RePark pin turns red: RePark re-filters rows above the Iceberg scan, and its metadata-only `DELETE` takes no timestamp literal, so no door reads the strict day projection today. Two fork unit tests turn red.

**Out of scope (card lines, not code):**
- Main refuses `TIMESTAMP_NTZ` typed literals within 2^31 µs (about 35.8 minutes) of the epoch, and NTZ values in years 0001 and 1582 (`INVALID_TYPED_LITERAL` / `CAST_INVALID_INPUT`); with ANSI off the `CAST` stores `NULL`. These are grid B's remaining SILENT and REFUSED cells.
- Java also widens `hour`, and widens the strict projection for every unit. The fork's `hour`, `month` and `year` transforms always floored, so no file RePark wrote holds an old value for them.

Up: [map.md](map.md).
