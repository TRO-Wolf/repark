# Card NTZ-CAST-DST-GAP-1: a TIMESTAMP_NTZ cast of a wall inside a spring-forward gap answers the wall plus one hour

**Date:** 2026-12-02. **Filed by:** the NTZ-DELETE-ZONE-SHIFT-1 builder (`claude-opus-5-5`), from the grid writer's
measurements.

**Status:** filed 2026-12-02, not dispatched. No fix is recorded here.

**Rating:** proposed S1, label-blocking; the owner rates it.

## Divergence

In a session whose zone skips the wall (New York on 2024-03-10 from 02:00 to 02:59:59, Berlin on 2024-03-31 from
02:00 to 02:59:59), `CAST('<wall>' AS TIMESTAMP_NTZ)`, `'<wall>'::TIMESTAMP_NTZ` and `to_timestamp_ntz('<wall>')`
answer the wall plus one hour: `2024-03-10 02:30:00` reads back as `2024-03-10 03:30:00`. Spark answers the wall:
`TIMESTAMP_NTZ` carries no zone, so no wall is missing from it. The typed literal `TIMESTAMP_NTZ '<wall>'` agrees
with Spark, and so does every cast in a `UTC` session and every wall outside the gap (the fall-back overlap
`2024-11-03 01:30:00` included).

It is a silent wrong value in reads and in stores: `INSERT ... VALUES (CAST('2024-03-10 02:30:00' AS
TIMESTAMP_NTZ))`, `INSERT ... SELECT CAST('2024-03-10 02:15:00' AS TIMESTAMP_NTZ)` and `UPDATE ... SET ntz =
CAST('2024-03-10 02:45:00' AS TIMESTAMP_NTZ)` store `03:30`, `03:15` and `03:45` in a New York session, where Spark
stores `02:30`, `02:15` and `02:45`.

## Measured

The NTZ-DELETE-ZONE-SHIFT-1 grid writer's gap probe, main `af531fab0` against Spark 4.1.2 with Iceberg 1.11.0,
2026-12-02, New York, Berlin and UTC, both ANSI modes, four forms per wall:

| Zone | Wall | `CAST`, `::`, `to_timestamp_ntz` on main | Typed literal on main | Spark, all four |
|---|---|---|---|---|
| New York | 2024-03-10 01:59:59 | 01:59:59 | 01:59:59 | 01:59:59 |
| New York | 2024-03-10 02:00:00 | **03:00:00** | 02:00:00 | 02:00:00 |
| New York | 2024-03-10 02:30:00 | **03:30:00** | 02:30:00 | 02:30:00 |
| New York | 2024-03-10 03:00:00 | 03:00:00 | 03:00:00 | 03:00:00 |
| New York | 2024-11-03 01:30:00 | 01:30:00 | 01:30:00 | 01:30:00 |
| Berlin | 2024-03-31 02:30:00 | **03:30:00** | 02:30:00 | 02:30:00 |
| Berlin, UTC | 2024-03-10 02:00:00 and 02:30:00 | the wall | the wall | the wall |

ANSI on and off give the same answers. Stored values as above (read back by Spark).

In the NTZ-DELETE-ZONE-SHIFT-1 grid it sits under 40 `DELETE` cells (New York, `L` at 2024-03-10 02:00 or 02:30,
copy-on-write and `hours`, five operators, both ANSI modes): `c0687-c0696`, `c0699-c0708`, `c1589-c1598`,
`c1601-c1610`. With NTZ-DELETE-ZONE-SHIFT-1 fixed, each of those deletes exactly the rows its own `SELECT` twin
matches, and both are an hour late.

## Lead (read, not tested)

The cast seat is `repark-functions/src/timestamp_ltz_ntz.rs::ntz_single`: the string branch parses the wall as an
instant in the session zone (`ltz_of_strings`) and takes the wall back (`unlocalize_to_walls`). A wall in the gap has
no instant; the zone resolution moves it forward one hour, and the round trip keeps the moved wall. A zone-free
parse of the wall would not pass through an instant at all.

## Related

- [NTZ-DELETE-ZONE-SHIFT-1](ntz-delete-zone-shift-1-card-2026-12-02.md): the 40 excepted gap cells.

Up: [map.md](map.md).
