# map — repark-functions/src/tests

## Purpose

Crate-root unit battery for `repark-functions` modules whose tests live outside the module file.
Only tests; `mod.rs` is the module manifest.

## Contents

- `mod.rs` — module manifest.
- `date_timestamp_seats.rs` — the seats of a date beside a timestamp, through the analyzer, the DataFrame API and SQL: a coarse wall (seconds or milliseconds) cast to `TIMESTAMP` is read in the session zone, a microsecond wall keeps its wall, a `date_trunc` beside a date compares instants under a `TIMESTAMP_NTZ` session, a wall in a map beside an instant is read in the session zone, and set-operation sides settle their casts before the widen (a zoned set side keeps Spark's rows). `table`, `context`, `columns` and `sql_columns` build the frames.
- `spark_string_date.rs` — **DATE-STRING-PARSE-1 (2026-11-28):** pins the string→`DATE` rule in a
  UTC context over `Utf8` and dictionary columns: the offset never moves the date, short, padded and
  partial texts read the date, a lowercase `t` or a compact date has none, NULL without ANSI and
  `CAST_INVALID_INPUT` with it (`CAST`, `to_date`, `year` of a column), a nullable column cast, the
  widening contexts that keep the Arrow cast without ANSI, and the `INSERT … VALUES` row that keeps it
  (F1). Delta 1, design (e): a valid literal folds to `Date32` before the scan; a literal takes the
  kernel only where Arrow reads another day (`'20240615'` keeps main's date); an invalid constant keeps
  main's Arrow refusal in every position; a column bound to an invalid literal refuses at `simplify`;
  `to_date` of an invalid literal keeps Arrow's value with ANSI; only the non-`TRY` call names its
  operand to the overwrite guard (`string_date_cast_parts`). Delta 2: a `VALUES` list under a join, an
  `IN` subquery or a scalar subquery of an insert keeps Arrow's refusal and a plain text still stores;
  `to_date` of a year past chrono's range is NULL in both modes, literal and column. Delta 3: an offset text
  in a string `IN`/`NOT IN` subquery keeps the Arrow cast without ANSI and reads the kernel's day with it;
  `= ANY` and a `greatest`/`least` scalar subquery keep the Arrow cast in both modes.
- `spark_date_part.rs` — **DATE-PART-SESSION-ZONE-1 (2026-11-23, delta 1):** pins `date_part`,
  `datepart`, and `extract` through `SparkDatePart` + `SparkExtractDatePart` (with double analysis
  via `analyze_eagerly`): the card row (`2024-01-01T02:00:00Z`) in `America/New_York` and `UTC`
  under both ANSI modes; all 38 exact Spark calendar field spellings and aliases; `Asia/Kolkata`
  half-hour shift, New York DST spring-forward/fall-back/gap literal, 1880 LMT seconds offset, leap
  day, pre-1970, post-2038, and post-2099 horizon (`2100`, `2500`); `Dictionary`-encoded timestamps,
  non-UTC stored tag (`Europe/Paris`), and `Second`/`Millisecond`/`Nanosecond` units; `WHERE`
  filters on `year` and `hour` (no UTC preimage), `GROUP BY`, and `JOIN` keys; `TIMESTAMP_NTZ`,
  `DATE` (calendar invariant, 1-based `extract(DOW/DAYOFWEEK)`), and `NULL` controls; plus delta-1
  pins for `INTERVAL` (`EXTRACT`, `facade_date_part_udf`, Arrow `YearMonth`/`DayTime`, and SQL
  `date_part` `MonthDayNano` refusal) and `STRING` (date vs session-zone timestamp coercion, ANSI
  on/off), non-Spark field refusals (`[INVALID_EXTRACT_FIELD]` across timestamp/date/string/interval/
  NULL/empty tables), and pre-optimizer `[NON_FOLDABLE_ARGUMENT]` vs foldable field expressions
  (`lower('HOUR')`).
- `spark_string_timestamp.rs` — **CAST-TS-STRING-1 (2026-09-19):** the kernel against Spark
  4.1.2's measured answers: year-only and single-digit fields, fraction truncation and padding,
  time-only strings against a fixed clock, the zone position rule, the trim set, digit counts,
  calendar and clock range checks, Java offset forms and limits, the legacy padding, prefixes,
  short ids and regions, DST gap and overlap, the chrono-tz table end and the far-future
  proxy, local mean time, the i64 microsecond edges, and both failure modes (NULL, and
  `CAST_INVALID_INPUT` with Spark's `'…'` quoting).
  **C-2d fold 1 (2026-10-07):** the horizon pins import `LAST_TABULATED_YEAR` and `proxy_year`
  from `repark_common::zone_horizon`, their new home; every assertion is unchanged.
- `spark_string_timestamp_sql.rs` — the same kernel through the analyzer: literal and column
  `CAST`, ANSI on and off, `TRY_CAST`, one-argument `to_timestamp` and `try_to_timestamp`, each
  as `Timestamp(µs, "UTC")`.
  A dictionary-encoded string column runs the kernel on every door, and the kernel battery
  pins the doubled-blank refusal (verification critic).
- `spark_string_wall.rs` — a string read as a `TIMESTAMP_NTZ` wall: each of the 40 recorded Spark answers in `RECORDED` reads as Spark's wall through `string_to_wall_micros`, and a malformed string gives NULL, or raises `[CAST_INVALID_INPUT]` naming `TIMESTAMP_NTZ` through `cast_strings_to_walls`.
- `zone_horizon_render.rs` — **ZONE-HORIZON-RENDER-1 (2026-10-08):** the horizon in real
  zones, against answers recorded on live Spark 4.1.2. 40 recorded instants (New York, Sydney,
  Lord Howe, Kolkata, UTC; 2099 controls, 2100, 2104, 2500, 9999; both sides of each
  transition) render at Spark's wall clock; 12 recorded wall clocks, gap and overlap included,
  are placed at Spark's instant by `micros_from_local_datetime` and by the literal kernel; the
  round trip over eight zones (an instant every 11 days, 7 hours and 1861 seconds in
  2100–2500, more than 12 000 per zone) reads back as the instant with the preferred offset,
  agrees with the literal without it, and differs from the instant in fewer than 20 samples
  per zone (the overlaps); a time-only string takes today's date from the final rule; the
  card's three expressions answer noon in six zones and five years; 21 extractor and 7
  constructor expressions answer Spark's New York 2100 cells through the analyzer; and a batch
  reads Arrow's kernel only when every instant is inside the tables (a 2024 + 2099 batch, a
  2024 + 2100 batch and a 2100 + 2500 batch each answer the right hour, weekday and year).
  The same unit rewrote `spark_string_timestamp.rs::chrono_tz_tables_stop_after_the_last_tabulated_year`:
  it read the table end through `micros_from_local_datetime`, which now reads the horizon, so
  it reads chrono-tz itself for the table end (−4 at 2099, −5 at 2100) and the funnel for the
  placement (−4 at both).
  **Fold 1 Item A (2026-10-08):** `an_offset_with_seconds_prints_main_text_before_2100`
  pins `to_json` of a seconds-bearing offset (New York, Paris, Kolkata, Sydney at
  1850, 1883 and 0001) to main's text, and the `from_json` round trip to a
  non-empty document.
  **Fold 1 Item B (2026-10-08):**
  `a_zone_without_a_transition_in_2099_reads_the_table_end` pins Casablanca and
  El_Aaiun at 2112-09-11 12:34:56 UTC to 13:34:56 (string cast and hour). The
  facade grid keeps its six zones: the two zones are pinned in Rust only.
  **Fold 1 Item C (2026-10-08):**
  `unix_timestamp_of_an_overlap_answers_the_earlier_offset` pins a New York
  overlap wall and its post-2099 twin to the earlier offset.

- `zone_seam_pairs.rs` — **ZONE-SEAM-1 (2026-10-22):** the seam's (source, target) pairs
  through the analyzer in UTC, New York and Kolkata, against Spark 4.1.2's ZONE-ORACLE-1 values:
  a container `CAST` and `TRY_CAST` (struct, list, map) of an instant to `TIMESTAMP_NTZ`,
  `STRING`, `DATE` and `BIGINT`, of a wall, a zoneless string and a date to `TIMESTAMP`, of a
  wall to `STRING` (rows 1–8); the refusals of a wall to `BIGINT` and a `BIGINT` to
  `TIMESTAMP_NTZ` (rows 9–10); the bare `TRY_CAST` twins; NULL where a `TRY_CAST` leaf cannot
  convert; `to_utc_timestamp` / `from_utc_timestamp` of a wall, a date and NULL; `to_json` of a
  `TIMESTAMP_NTZ` leaf; an instant column; and the mixed-member control.
  The `BIGINT` source is `CAST(1767323045 AS BIGINT)`, as in the corpus: the bare literal
  fits an `INT` and `SparkIntegerLiteral` types it so.
  Each pin is analysed eagerly and then executed, so the analyzer runs twice, as on the
  Spark door.
  **Step 3b (ZS-6):** `from_json` into a `TIMESTAMP_NTZ` field — Spark's text form is the
  wall in New York and Kolkata, a `Z` or offset text is NULL; a space separator and a date-only
  text keep main's New York answers.
  **Step 5:** `a_value_under_a_null_struct_never_reaches_an_ansi_leaf` holds the parent-null mask
  (a malformed string under a NULL struct row does not raise under ANSI).
  **Fix round 1 (2026-10-22, verifier S1-2):**
  `a_container_cast_converts_every_element_of_every_row_of_a_list` casts a column of two list
  rows (three and four elements, one NULL) of instants to `ARRAY<TIMESTAMP_NTZ>` in New York and
  holds every element's wall and the offsets; it reds when the list arm converts only the first
  value.
  **NESTED-LITERAL-SEAM-1 (2026-10-27, fix round 1):** three key pins through the product seam,
  `a_container_cast_of_a_date_key_to_timestamp_starts_at_the_session_midnight`,
  `a_container_cast_of_a_wall_key_to_timestamp_reads_it_in_the_session_zone` and
  `a_container_cast_of_an_instant_key_to_timestamp_ntz_takes_the_session_wall`, assert a date key, a
  wall key and an instant key of a `MAP<TIMESTAMP, …>` in New York and Kolkata against Spark's
  values; the key pass-through mutant is red on all three.

## Pointers

- Up: [../map.md](../map.md)
- **ICE-TSNS-TYPE-PLANNER-1 (2026-10-13):** the SQL test sessions here are built by
  `spark_type_planner::planned_context`, so `TIMESTAMP` is typed by the planner as on
  every door; no assertion moved.
