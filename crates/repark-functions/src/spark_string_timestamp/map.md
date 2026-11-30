# map — repark-functions/src/spark_string_timestamp

## Purpose

CAST-TS-STRING-1 (2026-09-19): Spark 4.1.2's `SparkDateTimeUtils.stringToTimestamp` as one
Rust kernel. The parent [`../spark_string_timestamp.rs`](../spark_string_timestamp.rs) holds the
entry points every string → `TIMESTAMP` (LTZ) site calls; this directory holds the three halves
of the rule. Closes when the Spark grammar changes (a Spark bump re-records the oracle).

## Contents

- `string_date.rs` — **DATE-STRING-PARSE-1 (2026-11-28; delta 1, design (e)):** `SparkStringDateCast`, right
  after `type_coercion` in `registration::analyzer_rules`, sends a `CAST`/`TRY_CAST` from a string column to `DATE`
  through `../csv/field.rs::spark_string_to_date` as `__repark_string_to_date__` (NULL, `CAST_INVALID_INPUT` with
  ANSI) or `__repark_try_string_to_date__`, both nullable. The rule changes what a date text parses to; it never
  changes whether a statement refuses over a constant, nor the empty-overwrite guard's verdict. A string literal
  (bare or in `__repark_decimal_cast_nullable__`) becomes `__repark_string_to_date__(<literal>)` only where the
  kernel gives a day chrono holds and Arrow's cast gives another or none; DataFusion's constant evaluator folds it
  in `simplify_expressions`, before the scan, so filters prune. Every other literal keeps main's Arrow `Cast`, in
  both ANSI modes: `'x'` keeps main's plan-time refusal and text in every position (a dead or shielded branch
  included), `DATE '2024-01-01'` keeps main's plan, `'20240615'` keeps main's date. `string_date_cast_parts`
  names the non-`TRY` call's operand to `repark-spark`'s `insert_overwrite.rs::expr_has_unsafe_cast` (re-exported
  from `../cast_map.rs`), so an empty-source overwrite of a string-to-`DATE` cast refuses as on main. With ANSI the
  call's `simplify` refuses `CAST_INVALID_INPUT` for a string literal the kernel and Arrow both reject (a column the
  optimiser binds to a literal), as DataFusion refuses main's failed literal `Cast`. With ANSI a one-argument
  `to_date` of a string literal the kernel rejects takes Arrow's value of it as a `Date32` literal (NULL for
  `'x'`, main's answer). **Delta 2:** `keep_insert_values` walks the input of every `INSERT INTO`/`INSERT
  OVERWRITE`, through any operator and into `IN`, `EXISTS` and scalar subqueries, and every row of each `VALUES`
  node it meets keeps main's Arrow cast: DataFusion's planner casts those rows to the target's column types by
  position (main's own bug, its own unit), so a text main and Spark refuse is never stored. Kept on the Arrow cast:
  `greatest`/`least` arguments, and without ANSI `CASE` arms, `IN` lists, `UNION` branches,
  `INTERSECT`/`EXCEPT` keys (Spark widens to `STRING`). **Delta 3 (N1):** `keep_projection` keeps the top
  projection, where coercion casts a string subquery to `DATE`, of an `IN`/`NOT IN` subquery without ANSI, of
  `= ANY`/`ALL` in both modes (Spark refuses the syntax) and of a kept scalar subquery (a `greatest`/`least`
  argument); the call's field keeps its argument's metadata, as a `Cast` does (a `UNION` under `MERGE` with ANSI
  plans again). A column day chrono cannot hold refuses
  `DATETIME_OVERFLOW` from `CAST` (`TRY_CAST`: NULL). `local_dates` is `datetime.rs::invoke_local_dates`'s string
  arm; it keeps a day chrono cannot hold NULL in both ANSI modes (main's answer), and the one-argument `to_date`
  literal arm sends such a day to Arrow's value as it does a rejected text (delta 2, F2).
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
