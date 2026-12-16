# WINDOW-RANGE-NULL-ROW-1 — a RANGE frame with NULLS FIRST adds the NULL-key row to every frame

**Rating: S2 (owner, 2026-12-15).** A wrong answer with no error, on today's route, in a narrow shape.

**Date:** 2026-12-15. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** engine unit B1b-2b2 (#1606), which ran each window shape on Spark 4.1.2 at default settings, on today's
route and through the bridged plan. Pinned in `crates/repark-spark/src/router/shadow/bridge/tests/windows.rs` and
`window_answers.rs`.

## Finding

`... OVER (ORDER BY k DESC NULLS FIRST RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)`: today's route adds the value of
the row whose key is NULL to every frame. Spark answers `1 | 2.5` and `7 | 13.0`; today's route answers `1 | 9.5` and
`7 | 20.0`. The bridged plan gives today's answer, because it reaches the same DataFusion window operator.

The second shape of WINDOW-FRAME-FOLLOWING-1 (a RANGE frame over a double key) is the same family.

Up: [map.md](map.md).
