# MAP-CAST-STRUCT-POSITIONAL-1 — the bridged plan casts a struct inside a map by field name, where Spark casts by position

**Rating: S2, and it blocks the switch of the statement kind (owner, 2026-12-18).** The engine's shadow only: a
user's answer comes from today's route, which equals Spark here.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-16 by the builder and the reviewer of engine unit SKO1
(`claude-opus-5-5`), on Spark 4.1.2, on main and on the unit's head, in three session zones, ANSI on and off.

**Status:** filed, not dispatched.

## Finding

An explicit cast of a map whose value or key is a struct to a map type whose struct fields are named in another
order.

- `CAST(map(1, s) AS MAP<INT, STRUCT<k: INT, j: INT>>)`, where `s` is `named_struct('j', 1, 'k', 2)`: Spark and
  today's route answer `{1: {k: 1, j: 2}}`; the bridged plan answers `{1: {k: 2, j: 1}}`.
- `CAST(map(named_struct('j', 1, 'k', 2), 7) AS MAP<STRUCT<k: INT, j: INT>, INT>)`: Spark and today's route answer
  `{{k: 1, j: 2}: 7}`; the bridged plan answers `{{k: 2, j: 1}: 7}`.

Today's route reaches its own map cast, which pairs struct fields by position as Spark does. The bridge reaches
DataFusion's cast, which pairs them by name. The plan is recorded as bridged, so the rows differ in silence once
the statement kind is switched to the engine.

Up: [map.md](map.md).
