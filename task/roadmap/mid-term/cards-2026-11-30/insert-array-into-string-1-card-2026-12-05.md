# Card INSERT-ARRAY-INTO-STRING-1: an `INSERT` of an array into a `STRING` column stores its text where Spark refuses

**Date:** 2026-12-05. **Filed by:** the orchestrator (`claude-opus-5-5`), on the owner's word.

**Status:** filed, not dispatched. **Rating:** S1, not label-blocking (owner, 2026-12-06). The owner's words, item 7
of the 2026-12-05 ruling, verbatim:

> 7. File cards for my rating: DATE minus DATE typed BIGINT; INSERT of an array
>    into a STRING column.

## Divergence

An `INSERT` of an array into a `STRING` column stores the array's text on main (`[1, 2]`). Spark 4.1.2 refuses with
`INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST` (`"ARRAY<INT>"` to `"STRING"`) and leaves the table as it was. This
is a store where Spark refuses.

## Measured

Measured 2026-12-05 by the orchestrator on main `70383dc60` (a package built from `13a92649f`'s tree; main differs from it only in one test module) and Spark 4.1.2 with
Iceberg 1.11.0: a UTC session, a local Hadoop catalog, a fresh table `(id INT, s STRING)` per cell, format version 2,
ANSI on and off alike.

| cell | Spark 4.1.2 | main |
|---|---|---|
| `INSERT INTO t VALUES (1, array(1, 2))` | refuses `CANNOT_SAFELY_CAST` (`"ARRAY<INT>"`); the table reads back empty | stores `[1, 2]` |
| `INSERT INTO t SELECT 2, array('a', 'b')` | refuses `CANNOT_SAFELY_CAST` (`"ARRAY<STRING>"`); the table reads back empty | stores `[a, b]` |

Fable's 351 interval cells of 2026-12-04 add the following, with ANSI on, copy-on-write and an `INSERT INTO t SELECT …
FROM t WHERE id = 1` that puts `array(1, 2)` or `array('a', 'b')` in one column:

| target | Spark 4.1.2 | main |
|---|---|---|
| `STRING` | refuses `CANNOT_SAFELY_CAST` | stores the text |
| `INT`, `BIGINT` | refuses `CANNOT_SAFELY_CAST` | refuses, with a planning error rather than Spark's class |
| `MERGE … WHEN MATCHED THEN UPDATE SET s = array(…)` | refuses `CANNOT_SAFELY_CAST` | refuses |
| `UPDATE … SET s = array(…)` | refuses `CANNOT_SAFELY_CAST` | refuses (PR #1486's round 3 keeps it refused) |

## Where it was seen

- First seen 2026-09-30, as VO4-PRE-3 in CAST-OVERFLOW-INSERT-1's ledger (archived 2026-10). `array(1)` into `STRING`
  stored through the `BY NAME`, `writeTo`, `insertInto` and partitioned `OVERWRITE` doors, on both engines. It was
  never carded.
- Fable's interval cells for the owner, 2026-12-04.

## Not measured

- The DataFrame doors again on main (VO4-PRE-3 is from September).
- Map and struct sources into `STRING`.
- `MERGE … WHEN NOT MATCHED THEN INSERT`.
- Merge-on-read tables.
- Nested arrays, and an array nested in a struct field into a `STRING` field.
