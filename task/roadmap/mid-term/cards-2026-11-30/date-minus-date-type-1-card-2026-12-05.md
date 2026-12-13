# Card DATE-MINUS-DATE-TYPE-1: `DATE` minus `DATE` is typed `BIGINT` (a day count) where Spark types `INTERVAL DAY`

**Date:** 2026-12-05. **Filed by:** the orchestrator (`claude-opus-5-5`), on the owner's word.

**Status:** filed, not dispatched. **Rating:** S1, not label-blocking (owner, 2026-12-06). The owner's words, item 7
of the 2026-12-05 ruling, verbatim:

> 7. File cards for my rating: DATE minus DATE typed BIGINT; INSERT of an array
>    into a STRING column.

## Divergence

`d1 - d2` over two `DATE` values answers a `BIGINT` day count on main. Spark 4.1.2 answers an `INTERVAL DAY`. What
follows the expression follows the type:

- arithmetic Spark refuses goes through (`(d1 - d2) + 1` answers `2`);
- the text form is `1` where Spark gives `INTERVAL '1' DAY`;
- an `UPDATE` into a numeric column passes the store check, which sees a `BIGINT` source, and stores the day count
  where Spark refuses the `INTERVAL DAY` source.

## Measured

Measured 2026-12-05 by the orchestrator on main `70383dc60` (a package built from `13a92649f`'s tree; main differs from it only in one test module) and Spark 4.1.2 with
Iceberg 1.11.0: a UTC session, a local Hadoop catalog, ANSI on and off alike.

| cell | Spark 4.1.2 | main |
|---|---|---|
| `typeof(DATE'2024-01-02' - DATE'2024-01-01')`, and its `CAST(… AS STRING)` | `interval day`, `INTERVAL '1' DAY` | `bigint`, `1` |
| `(DATE'2024-01-02' - DATE'2024-01-01') * 2` | `interval day to second`, `INTERVAL '2 00:00:00' DAY TO SECOND` | `bigint`, `2` |
| `(DATE'2024-01-02' - DATE'2024-01-01') + 1` | refuses `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` | `2` |
| `typeof(datediff(DATE'2024-01-02', DATE'2024-01-01'))` (control) | `int` | `int` |

The writes come from Fable's 351 interval cells of 2026-12-04, with Spark's answers recorded the same day. They use
ANSI on and UTC, a table `(id INT, s STRING, i INT, big BIGINT, x DOUBLE, b BOOLEAN, d DATE, ts TIMESTAMP, bin BINARY,
dc DECIMAL(10,2))` with `d = DATE'2024-01-02'` on row 1, and `UPDATE t SET <column> = d - DATE'2024-01-01' WHERE id =
1`. Copy-on-write and merge-on-read answer alike.

| target | Spark 4.1.2 | main |
|---|---|---|
| `i`, `big`, `x`, `dc` | refuses `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST` | stores the day count (`1`, `1`, `1.0`, `1.00`) |
| `s` | stores `INTERVAL '1' DAY` | stores `1` |
| `b`, `d`, `ts`, `bin` | refuses `CANNOT_SAFELY_CAST` | refuses `CANNOT_SAFELY_CAST` |

## Where it was seen

- G9-003's second verifier, 2026-12-04, class (c) line 1, where `SET i = d - DATE'2024-01-01'` stores `1`.
- Fable's interval cells for the owner, 2026-12-04.

PR #1486's round 3 makes the `UPDATE` store check refuse a source type it cannot name. This source has a name
(`BIGINT`), so round 3 leaves these cells as they are.

## Not measured

- The DataFrame door (`F.col("d") - F.col("d2")`).
- `INSERT` and `MERGE` stores of the difference.
- The difference inside `WHERE`, `ORDER BY` or a comparison.
- The writes with ANSI off.
- `TIMESTAMP` minus `DATE` and `DATE` minus `TIMESTAMP`.
