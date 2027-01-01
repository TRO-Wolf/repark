# Card STORE-TIMESTAMP-UTC-1: a `TIMESTAMP` stored into a `DATE` or `STRING` column through `INSERT OVERWRITE`, `INSERT … BY NAME`, `MERGE` and `insertInto(overwrite=True)` takes the UTC value, not the session zone's

**Date:** 2026-11-30. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's ruling of 2026-11-30, verbatim: "New card: a TIMESTAMP stored into a DATE or STRING column through INSERT OVERWRITE, INSERT BY NAME, MERGE (insert and update) and insertInto(overwrite=True) takes the UTC value, not the session zone's. S1, label-blocking, its own unit. Step 0 now, measure only: trace the cause and grid every source and target type pair on every write door, UTC sessions included."

**Status:** built 2026-11-30, seat A (the owner, 2026-11-30: "build seat A, fence 40, usual merge bar. The 12 NTZ
gap-literal cells are card lines."). Step 0 measured main `855555b49`; the build measured main `9a01c613e`.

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

## The cause (step 0)

Spark converts a `TIMESTAMP` stored into a `DATE` or `STRING` column in `spark.sql.session.timeZone`. Plain
`INSERT INTO` and a user's `CAST` reach RePark as a logical `CAST`, which the analyzer rule `spark_expr_semantics`
turns into the session-zone kernels `__repark_timestamp_to_date__` and `__repark_timestamp_to_string__`. Every door
that builds its own store (`INSERT OVERWRITE` and its writers, static and dynamic `PARTITION`, `INSERT … BY NAME`,
`MERGE` insert and update, `UPDATE … SET` with a `WHERE`) left the leaf to Arrow's batch cast, which takes the array's
own zone (`UTC`) for `DATE` and ISO-8601 text (`2024-06-16T03:30:00Z`) for `STRING`. So `LTZ→DATE` was wrong where
the session date differs from UTC's, and `LTZ→STRING` and `NTZ→STRING` in every zone, UTC included.

## Built (2026-11-30)

Seat `crates/repark-iceberg/src/write/conform_stage.rs`: `leaf_store` stages a `TIMESTAMP` leaf bound for a `DATE` or
text column as `CAST`, `seam_one_arrow_cast` turns the scalar `arrow_cast(<timestamp>, 'Date32' | 'Utf8')` that
`MERGE … UPDATE` and `UPDATE` render into the same `CAST`, and `stores_in_session_zone` is their predicate; the
analyzer then runs the kernels `INSERT INTO` already runs. 20 added product lines (fence 40). Without the Spark
analyzer rule the `CAST` is Arrow's cast, main's value. Evidence: [task/wo/store-timestamp-utc-1/](../../../wo/store-timestamp-utc-1/).
Measured against main `9a01c613e`, Spark 4.1.2, every write read back on Spark:

| corpus | cells | moved onto Spark | moved off |
|---|---:|---:|---:|
| step 0's grid (4 source × 5 target types, 7 values, 32 doors, New York, Tokyo, UTC × ANSI on and off × built `TIMESTAMP_LTZ` and `TIMESTAMP_NTZ`) | 51,072 | 2,142 (the same cells as step 0's candidate) | 0 |
| added rows: a `TIMESTAMP '…'` literal on every literal door, `UPDATE … SET d = <literal>` with no `WHERE`, `UPDATE … SET d = <column> WHERE id > 0` | 5,460 | 398 | 0 |
| the insert corpora (seven scripts) | 2,116 | 0 (unchanged) | 0 |
| the Spark-door scoreboard | 16,645 | 0 (EQUAL 9,238 on both) | 0 |

Of the measurable `TIMESTAMP`-into-`DATE`/`STRING` cells main stored unlike Spark (2,554), the head stores 2,540 as
Spark does; the 14 left are the 12 card lines below and the 2 no-`WHERE` `UPDATE … SET d = <literal>` cells described after them (main = head, unlike Spark). Apart from those 2, `UPDATE … SET d = <literal>` with no `WHERE` and `UPDATE … SET d =
<column>` with no `WHERE` already equalled Spark on main and are unchanged. Cost on 1,000,000 rows: `INSERT OVERWRITE … SELECT` into `DATE` 0.75×, into `STRING` 0.75×, the
`TIMESTAMP_LTZ` control 0.97×; `MERGE … INSERT` into `DATE` 0.76×, `STRING` 0.80×; `MERGE … UPDATE SET` into `DATE`
0.99×, `STRING` 1.01× (medians of nine runs per side, alternated). The store projection holds `CAST` and the
analyzer's kernel where main ran Arrow's batch cast after the plan; no DataFusion rule stops firing.

## Card lines (the owner, 2026-11-30)

In a session built with `spark.sql.timestampType = TIMESTAMP_NTZ` and the New York zone, the literal
`TIMESTAMP_LTZ'2024-03-10 02:30:00'` (a wall in the spring-forward gap) keeps the wall 02:30 where Spark moves it to
03:30, so a `STRING` column stores `2024-03-10 02:30:00` where Spark stores `2024-03-10 03:30:00`. The instant is
another defect; this seat converts whatever instant it is given. Twelve cells, ANSI on and off each:

| door | main stores | head stores | Spark stores |
|---|---|---|---|
| `INSERT INTO … VALUES` | `2024-03-10 02:30:00` | `2024-03-10 02:30:00` | `2024-03-10 03:30:00` |
| `INSERT INTO … SELECT * FROM VALUES` | `2024-03-10 02:30:00` | `2024-03-10 02:30:00` | `2024-03-10 03:30:00` |
| `INSERT INTO … SELECT <literal>` | `2024-03-10 02:30:00` | `2024-03-10 02:30:00` | `2024-03-10 03:30:00` |
| `INSERT OVERWRITE … SELECT <literal>` | `2024-03-10T02:30:00` | `2024-03-10 02:30:00` | `2024-03-10 03:30:00` |
| `MERGE … USING (SELECT <literal>) … INSERT *` | `2024-03-10T02:30:00` | `2024-03-10 02:30:00` | `2024-03-10 03:30:00` |
| `UPDATE … SET d = <literal> WHERE id = 0` | `2024-03-10T02:30:00` | `2024-03-10 02:30:00` | `2024-03-10 03:30:00` |

On the last three doors the head keeps main's instant and takes Spark's text form, so it stores neither main's text
nor Spark's. The added rows found the same literal on `UPDATE … SET d = <literal>` with no `WHERE` (two cells, main
and head both `2024-03-10 02:30:00`). The pins hold all twelve at Spark's answer
(`python/repark/tests/writes/test_store_timestamp_utc_1.py`, `expect: spark` on every cell).

## What stays

- **`UPDATE t SET d = <date column> WHERE …` into a `STRING` column refuses** on main and on the head
  (`Cannot cast string 'seed' to value of Date32 type`: a row the `WHERE` keeps holds text that is no date), where
  Spark stores the date's text: 84 grid cells, every session. A `DATE` source, not this cause.
- **Nested leaves (rated S1, not label-blocking, its own card: [STORE-TIMESTAMP-NESTED-LEAF-1](store-timestamp-nested-leaf-1-card-2026-12-01.md)).** The seat is scalar. A `TIMESTAMP` nested in a struct, array
  or map and bound for a `DATE` or `STRING` field stores the UTC day, ISO-8601 UTC text (LTZ source) or ISO `T`-form wall text (NTZ source), such as
  `{2024-06-16T03:59:59.999999Z}`, where Spark stores the session-zone value (`{2024-06-15 23:59:59.999999}`).
  It happens on `INSERT OVERWRITE` and `MERGE` insert, and on `INSERT INTO` for `TIMESTAMP_NTZ` into `STRING`:
  162 cells of the verifier's grid (New York, Tokyo, UTC, Kolkata and Sao Paulo sessions), main and head
  alike. Measured 2026-12-01 on main `9a01c613e` and head `8ec94c4be` against Spark 4.1.2. It is a silent wrong
  store on main that this unit does not change.
