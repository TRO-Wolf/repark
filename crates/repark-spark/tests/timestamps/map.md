# map — repark-spark/tests/timestamps

## Purpose

The Spark-door integration binary for session zones, timestamp casts, nanosecond timestamps
and NTZ shapes: one module per former `tests/*.rs` file; a test's name is
`<module>::<name>`. The module rows stay in [../map.md](../map.md): they are above the size
ceiling of a new map.

## Contents

- `main.rs` — one `mod` line per module: `ice_tsns_type_planner_1_update_forms`, `map_timestamp_key_zone_seam`, `nested_date_timestamp`, `ntz_into_ltz_nested`, `ntz_nested_refuse`, `ntz_nested_refuse_casts`, `session_timestamp_type`, `session_timezone`, `timestamp_cast_seconds`, `timestamp_ns_nested_shapes`, `timestamp_ns_wall_doors`, `timestamptz_ns_wall_doors`.
- `nested_date_timestamp.rs` — a DATE beside a timestamp inside an array, struct or map at the Spark door: the session wall in microseconds at every depth, a nested union of a date and a timestamp creating Spark's column types, a nested date past the nanosecond range refused by name with nothing stored (without ANSI a NULL leaf), and `VALUES` rows and their insert keeping the wall under a `TIMESTAMP_NTZ` session. A bare `nvl2` answers the session wall of its date and keeps a timestamp beside an untyped `NULL`.
- `timestamptz_ns_wall_doors.rs` — CI speed program packet 4: the zone loop of
  `every_door_stores_the_instant_insert_stores_in_a_zoned_column` runs in `<old name>_part_K`
  tests, one zone each, so nextest spreads it over the cores. The old name runs no query: it
  fails when a zone is in no part or in two.

## Pointers

- Up: [../map.md](../map.md)
