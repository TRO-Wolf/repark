# map — task/roadmap/mid-term/cards-2026-11-29/

Cards filed on 2026-11-29 under the owner's rulings of that day; a rating marked asked awaits the owner.

## Cards

- [GSET-EMPTY-1](gset-empty-1-card-2026-11-29.md) (S1, label-blocking) — **card (filed 2026-11-29, built 2026-11-30):** a grouping set holding `()` answers one row over an empty input; Spark answers no row. Seat `df_guards/empty_sets.rs`, gated to the Spark door.
- [STORE-STRING-ASSIGN-1](store-string-assign-1-card-2026-11-29.md) (S1, label-blocking) — **card (filed 2026-11-29):** a `VALUES` string is stored where Spark refuses, in every column type and insert shape.
- [VALUES-POSITION-CAST-1](values-position-cast-1-card-2026-11-29.md) (S1, label-blocking) — **card (filed 2026-11-29):** an inline `VALUES` list inside `INSERT ... SELECT` is cast by position and stores wrong values.
- [LIT-NAIVE-DATETIME-1](lit-naive-datetime-1-card-2026-11-29.md) (S1, label-blocking) — **card (filed 2026-11-29; built 2026-11-30):** `F.lit` of a naive `datetime` is read as UTC whatever the session zone; built under option (a): the process zone through `time.mktime`, the far-year fix after 2262, 948 grid cells on and the 53 named cross-door cells off, NTZ sessions and values before 1900 as main.
- [COLLECT-SESSION-WALL-1](collect-session-wall-1-card-2026-11-29.md) (S2, kept by design) — **card (filed 2026-11-29):** `collect()` of a `TIMESTAMP` gives the session-zone wall; naive `createDataFrame` is a label input condition.
- [LIT-NAIVE-DATETIME-1](lit-naive-datetime-1-card-2026-11-29.md) (S1, label-blocking) — **card (filed 2026-11-29):** `F.lit` of a naive `datetime` is read as UTC whatever the session zone.
- [COLLECT-SESSION-WALL-1](collect-session-wall-1-card-2026-11-29.md) (S2, kept by design) — **card (filed 2026-11-29):** `collect()` of a `TIMESTAMP` gives the session-zone wall; a Python `datetime` through `createDataFrame`, `collect` or a literal is a label input condition (widened 2026-11-30).

Up: [../map.md](../map.md).
