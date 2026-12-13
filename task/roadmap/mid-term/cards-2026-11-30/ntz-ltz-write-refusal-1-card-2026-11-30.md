# Card NTZ-LTZ-WRITE-REFUSAL-1: a session built with `timestampType=TIMESTAMP_NTZ` refuses writes into a `TIMESTAMP_LTZ` column that Spark accepts

**Date:** 2026-11-30. **Filed by:** the records clerk (`claude-haiku-5-5`), from STORE-TIMESTAMP-UTC-1's step 0.

**Status:** rated 2026-12-01, not dispatched. **Rating:** S2, not label-blocking. The owner's words, item 5 of the 2026-12-01 ruling, verbatim:

> 5. Ratings: NTZ-LTZ-WRITE-REFUSAL-1 S2; NTZ-LITERAL-PAST-2262-1 S2, with
>    year 9999 measured; promoted text refused on the overwrite doors S2, as a
>    line on the widening card. None is label-blocking.

## Divergence

In a session built with `timestampType=TIMESTAMP_NTZ`, main refuses a write into a `TIMESTAMP_LTZ` column with an Arrow schema error. Spark 4.1.2 answers `ok` on the same cells.

## Measured

- **Measurement:** STORE-TIMESTAMP-UTC-1's step 0, on main `855555b49`, Spark 4.1.2 with Iceberg 1.11.0, a local Hadoop catalog, sessions `America/New_York`, `Asia/Tokyo` and `UTC`, ANSI on and off.
- Main's error: `column types must match schema types, expected Timestamp(µs, "UTC") but found Timestamp(µs) at column index 1`.
- 1,344 step-0 cells, 224 in each of `America/New_York`, `Asia/Tokyo` and `UTC`, ANSI on and off. Shape families: INSERT INTO 312, INSERT OVERWRITE 336, MERGE 306, UPDATE 216, DataFrame writes 144, CTAS and RTAS 30. Plain `INSERT INTO t SELECT id, c FROM src` is among them.
- Spark on the LTZ-to-LTZ cells of those configurations: 336 of 336 `ok`. Main refuses 324.

## Where step 0 saw it

The step-0 grid of STORE-TIMESTAMP-UTC-1, on the cells above.

## Not measured

Non-Iceberg tables; target types outside the grid; the stored values on the `ok` cells; a cause.
