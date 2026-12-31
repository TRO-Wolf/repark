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

## Append (2026-12-31): in a session built with `TIMESTAMP_NTZ` the write reaches the refusal with a DataFusion internal error

Measured by the records agent (`claude-opus-5-5`) on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live; raw outputs are outside the tree. From the draft update of the closing round of #1716, after finding R4 of the review of #1716 at `146db4427`
(`review/1716-146db4427.md` in the orchestrator's plan folder).

- Built session, zone America/New_York; `ntz_ms` a `timestamp[ms]` column without zone (2024-03-10 01:59:59.25,
  03:00, 2024-11-03 01:30:00.5, 2024-03-10 02:30): `CREATE TABLE hc.db.lt25 (rid INT, v TIMESTAMP_LTZ) USING iceberg`,
  then `INSERT INTO hc.db.lt25 SELECT rid, CAST(ntz_ms AS TIMESTAMP) AS v FROM z25`.
- Spark 4.1.2 stores 4 rows and reads them in New York as `2024-03-10 01:59:59.25`, `03:00:00`,
  `2024-11-03 01:30:00.5` and `2024-03-10 03:30:00`.
- `staging` `b305724ef` refuses: `datafusion engine error: Internal error: cannot convert text Timestamp(µs) into byte
  Timestamp(µs, "UTC"). This issue was likely caused by a bug in DataFusion's code …`; nothing is stored.
- The review: `staging` `7510a01e2` stored the wall read as UTC on the same 8 writes (2 roads × 2 zones × 2 ANSI
  modes); #1716's head refused all 8 with this text; in the default and run-time-set sessions the head stores Spark's
  values. By its reading the seat is `vendor/iceberg-rust/crates/integrations/datafusion/src/table/uuid_text.rs`.
- First step: store an NTZ value into a `TIMESTAMP_LTZ` column in a built session as the session-zone instant, the
  rule the default session follows, and give the refusal that remains a name.
