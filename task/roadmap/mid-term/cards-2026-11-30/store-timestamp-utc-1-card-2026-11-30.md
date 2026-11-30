# Card STORE-TIMESTAMP-UTC-1: a `TIMESTAMP` stored into a `DATE` or `STRING` column through `INSERT OVERWRITE`, `INSERT … BY NAME`, `MERGE` and `insertInto(overwrite=True)` takes the UTC value, not the session zone's

**Date:** 2026-11-30. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-30, verbatim: "New card: a TIMESTAMP stored into a DATE or STRING column through INSERT OVERWRITE, INSERT BY NAME, MERGE (insert and update) and insertInto(overwrite=True) takes the UTC value, not the session zone's. S1, label-blocking, its own unit. Step 0 now, measure only: trace the cause and grid every source and target type pair on every write door, UTC sessions included."

**Status:** filed, not dispatched. Its own unit. Step 0 (measure only) is running now.

**Rating:** S1, label-blocking, its own unit (the owner, 2026-11-30). The owner's words, verbatim:

> New card: a TIMESTAMP stored into a DATE or STRING column through INSERT OVERWRITE, INSERT BY NAME, MERGE (insert and update) and insertInto(overwrite=True) takes the UTC value, not the session zone's. S1, label-blocking, its own unit. Step 0 now, measure only: trace the cause and grid every source and target type pair on every write door, UTC sessions included.

## Divergence

With a non-UTC session zone, a `TIMESTAMP` written into a `DATE` or `STRING` column through the doors below takes the UTC value: main stores the UTC calendar day, where Spark 4.1.2 stores the session-zone day. The two differ when the UTC date and the session-zone date differ. The `INSERT INTO` doors equal Spark.

## Measured

Measured 2026-11-30 on main `855555b49` (product tree equal to `fcf4c9b37`'s) and Spark 4.1.2 with Iceberg 1.11.0.

- **Setup:** a local Hadoop catalog; session `America/New_York`, ANSI on and off alike, built `TIMESTAMP_LTZ`. `src (id INT, ts TIMESTAMP)` holds `(9, TIMESTAMP '2024-06-15 23:30:00')`. Each target `(id INT, d DATE)` is seeded with `(1, 2024-01-01)`, and every target was read back on Spark.

| door | Spark stores | main stores |
|---|---|---|
| `INSERT OVERWRITE t VALUES (9, TIMESTAMP '…')` | `(9, 2024-06-15)` | `(9, 2024-06-16)` |
| `INSERT OVERWRITE t SELECT 9, TIMESTAMP '…'` | `(9, 2024-06-15)` | `(9, 2024-06-16)` |
| `INSERT OVERWRITE t SELECT id, ts FROM src` | `(9, 2024-06-15)` | `(9, 2024-06-16)` |
| `INSERT INTO t BY NAME SELECT ts AS d, id FROM src` | seed, `(9, 2024-06-15)` | seed, `(9, 2024-06-16)` |
| `MERGE INTO t USING (SELECT id, ts AS d FROM src) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *` | seed, `(9, 2024-06-15)` | seed, `(9, 2024-06-16)` |
| DataFrame `insertInto(t, overwrite=True)` of `SELECT id, ts FROM src` | `(9, 2024-06-15)` | `(9, 2024-06-16)` |

- **Equal to Spark** (`(9, 2024-06-15)`): `INSERT INTO` from `VALUES`, from a `SELECT` literal and from the table column; CTAS with `CAST(ts AS DATE)`. `writeTo().overwritePartitions()` kept only the seed on both engines.
- **In a UTC session:** every door above equals Spark.

## Not measured yet

`STRING` targets, `MERGE … UPDATE`, `TIMESTAMP_NTZ` sources and other zones. The unit's step 0 (measure only) traces the cause and grids every source and target type pair on every write door, UTC sessions included, before any design.
