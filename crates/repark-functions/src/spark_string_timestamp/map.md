# map — repark-functions/src/spark_string_timestamp

## Purpose

CAST-TS-STRING-1 (2026-09-19): Spark 4.1.2's `SparkDateTimeUtils.stringToTimestamp` as one
Rust kernel. The parent [`../spark_string_timestamp.rs`](../spark_string_timestamp.rs) holds the
entry points every string → `TIMESTAMP` (LTZ) site calls; this directory holds the three halves
of the rule. Closes when the Spark grammar changes (a Spark bump re-records the oracle).

## Contents

- `string_date.rs` — **DATE-STRING-PARSE-1 (2026-11-28):** `SparkStringDateCast`, right after `type_coercion`
  in `registration::analyzer_rules`, sends every `CAST`/`TRY_CAST` from a string to `DATE` through
  `../csv/field.rs::spark_string_to_date`: a Spark-valid literal (bare or in
  `__repark_decimal_cast_nullable__`) folds to `Date32` at analysis so filters prune; else
  `__repark_string_to_date__` (NULL, `CAST_INVALID_INPUT` with ANSI) or `__repark_try_string_to_date__`,
  both nullable. With ANSI an invalid literal, or a column a one-input chain binds to one, becomes
  `__repark_string_to_date_folded__(<literal>)`, which refuses `CAST_INVALID_INPUT` at `simplify` (analysis and
  the schema stand), as Spark's constant folding does even over no rows. Inside `CASE`, `IF`,
  `COALESCE`, `NVL`, `NVL2`, `IFNULL`, `NULLIF` only that occurrence waits for evaluation (delta 1, F2),
  unless every input of the conditional is constant (a column the chain binds to a literal counts):
  then DataFusion's simplifier evaluates it at analysis, and where the evaluation reaches the invalid
  text its casts refuse at `simplify` as above (F3); `IS NULL` of a conditional that cannot be NULL is
  left to evaluation, as Spark's null propagation folds it to `false` first. The row casts of an
  `INSERT … VALUES` keep main's Arrow cast (F1). Kept on the Arrow cast: an invalid literal without ANSI (`DATE 'x'` is the same plan and
  Spark refuses it), `greatest`/`least` arguments, and without ANSI `CASE` arms, `IN` lists, `UNION`
  branches and `INTERSECT`/`EXCEPT` keys (Spark widens to `STRING`). A day chrono cannot hold refuses
  `DATETIME_OVERFLOW` (`TRY_CAST`: NULL). `local_dates` is `datetime.rs::invoke_local_dates`'s string arm.
- `grammar.rs` — `parse_timestamp_string`: Spark's `parseTimestampString` byte for byte. Trim
  bytes `<= 0x20` and `0x7F` from both ends; an optional `+` / `-` year sign; segments
  year (4–6 digits), month, day, hour, minute, second (1–2 digits each), fraction (any count,
  the first 6 kept, short ones padded). `-` separates date fields, a single ` ` or `T` separates
  date and time, `:` separates time fields. A `T` at byte 0 or a `:` after the first number (no
  sign) makes a time-only string. After the seconds or the fraction, the rest of the string is
  the zone id. A zone after the minutes, a second `.`, `t`, or a doubled blank fails.
- `zone.rs` — `spark_zone_id`: Spark's `getZoneId` then `ZoneId.of(id, SHORT_IDS)`. It pads the
  legacy `+h:mm` and `+hh:m` forms, maps the 28 Java short ids, reads `Z` and
  `+h` / `+hh` / `+hhmm` / `+hh:mm` / `+hhmmss` / `+hh:mm:ss` offsets (18 h cap), the
  `UTC` / `GMT` / `UT` prefixes, and case-sensitive region ids (`[A-Za-z][A-Za-z0-9~/._+-]+`,
  resolved through chrono-tz). Anything else is not a zone.
- `instant.rs` — `instant_micros`: `LocalDate.of` / `LocalTime.of` range checks (proleptic
  Gregorian, year 0 allowed), today's date in the zone for a time-only string, then
  `ZonedDateTime.of` (a DST gap shifts forward, an overlap takes the earlier offset) and an
  exact microsecond result (overflow → no value). chrono-tz tabulates transitions only up to
  `LAST_TABULATED_YEAR` (2099) and Java applies the final rule for ever, so a later wall reads
  its offset from the latest year in 2072–2099 with the same leap flag and January-1 weekday.
  A wall before 1200 reads its offset from the same day in 1200–1599 (local mean time), so the
  i64 range edge outside chrono's calendar still resolves. **C-2d fold 1 (2026-10-07):** the
  horizon (`LAST_TABULATED_YEAR`, `proxy_year` and the calendar helpers) lives in
  `repark_common::zone_horizon`, shared with the engine's Postgres wall-clock placement.

Tests: [`../tests/spark_string_timestamp.rs`](../tests/map.md).
- **ZONE-HORIZON-RENDER-1 (2026-10-08):** `instant.rs::today_in` takes today's date from
  `zone_horizon::offset_at_instant`, so a time-only string after 2099 lands on the right day
  (`../tests/zone_horizon_render.rs::a_time_only_string_takes_today_from_the_final_rule`).
  `offset_micros_at` is unchanged: it already read `proxy_year`.

## Pointers

- Up: [../map.md](../map.md)
- Oracle and facade pins: `python/repark/tests/timestamps/test_cast_ts_string_1.py`
