# ELEMENT-BRIDGE-1 — element shapes the bridged plan cannot run

**Rating: not rated.** Shadow only: the user's answer comes from today's route in every case.

**Date:** 2026-12-14. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** the live Spark 4.1.2 probes of engine unit B1b-2b1, round 1 (`CASE` and element access), at default
settings.

## Findings

1. **`m[NULL]` and `m[CAST(NULL AS STRING)]`** panic inside DataFusion's `get_field` (`getfield.rs:137`, an unwrap)
   while planning. The shadow catches it and records `a panic in the bridge`. Spark answers NULL. Today's route
   raises an Arrow comparison error, already recorded as D13 in
   [the nested rule](../../../../docs/corpus/nested-rule-2026-11-03.md). No facade, grid or corpus plan reaches this
   shape.
2. **`element_at(a, 1)` and `element_at(a, -1)`** fail in the bridged plan with `could not cast array of type Int32
   ... Int64Type`. Spark and today's route answer 1 and 3. This call path is older than B1b-2b1.
3. **A `VALUES` row of an array or map literal** fails in the bridged plan with `column types must match schema
   types`.

## Already recorded elsewhere

- An array index out of range answers NULL on today's route, where Spark under ANSI raises `INVALID_ARRAY_INDEX`
  (owner ruling 1; PR #1267 is open).
- Grouping by a map fails on today's route with `Row format support not yet implemented` (R-19).

Up: [map.md](map.md).
