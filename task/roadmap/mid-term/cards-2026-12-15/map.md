# map — task/roadmap/mid-term/cards-2026-12-15/

Seven cards filed 2026-12-15 from the engine window; four rated by the owner on 2026-12-15; none dispatched.

## Cards

- [WINDOW-RANGE-NULL-ROW-1](window-range-null-row-1-card-2026-12-15.md) (S2, owner 2026-12-15) — a RANGE frame with NULLS FIRST adds the NULL-key row to every frame, on today's route.
- [LAST-VALUE-IGNORE-FLAG-1](last-value-ignore-flag-1-card-2026-12-15.md) (S2, owner 2026-12-15) — `last_value(b, true)` ignores its ignore-nulls flag on today's route; `first_value(a, true)` too (2026-12-18).
- [WINDOW-FRAME-FOLLOWING-1](window-frame-following-1-card-2026-12-15.md) (S2 each shape, owner 2026-12-15) — a ROWS frame wholly after the current row includes it; a RANGE frame over a double key counts rows outside it.
- [WINDOW-RANGE-OVERFLOW-1](window-range-overflow-1-card-2026-12-15.md) (S3, owner 2026-12-15) — a RANGE offset beyond an `INT` key answers where Spark raises `CAST_OVERFLOW`.
- [UNALIASED-CAST-NAME-1](unaliased-cast-name-1-card-2026-12-15.md) (not rated) — today's route names unaliased expressions, unnamed `VALUES` columns and `count(*)` unlike Spark; the engine names them as Spark does.
- [NS1-GUARD-FOLLOW-UPS-1](ns1-guard-follow-ups-1-card-2026-12-15.md) (not rated) — five things the nanosecond rules hold back or could prove next.
- [PHYS1-BRIDGE-FOLLOW-UPS-1](phys1-bridge-follow-ups-1-card-2026-12-15.md) (not rated) — bridged plans that fail at run, a dead path, and two checks the bridge could hold.

Up: [../map.md](../map.md).
