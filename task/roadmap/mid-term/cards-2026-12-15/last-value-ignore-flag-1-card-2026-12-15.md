# LAST-VALUE-IGNORE-FLAG-1 — `last_value(b, true)` ignores its ignore-nulls flag

**Rating: S2 (owner, 2026-12-15).** A wrong answer with no error, on today's route.

**Wider, 2026-12-18:** `first_value(a, true)` drops the flag too, with the default frame, an explicit frame and
PARTITION BY (measured 2026-12-17 on the product of main `1d873bf69` by a read-only `claude-haiku-5-5` run, its
counts checked by the orchestrator, and once by the orchestrator). Over `(1, NULL), (2, 7)`, `first_value(a, true)
OVER (ORDER BY id)` is `NULL, 7` on Spark and `NULL, NULL` on RePark; an INSERT stores it. The spelling
`first_value(a) IGNORE NULLS` equals Spark.

**Date:** 2026-12-15. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** engine unit B1b-2b2 (#1606), on Spark 4.1.2 at default settings. Pinned in
`crates/repark-spark/src/router/shadow/bridge/tests/window_answers.rs`.

## Finding

The two-argument form `last_value(b, true)` over a window: Spark answers `3 | 10`; today's route answers `3 | NULL`, as
if the flag were false. The bridged plan gives Spark's answer.

**Not rated, for the record:** today's route refuses `first(d, true)` and `last(d)` over a window with `Invalid
function`, where Spark answers. That is a gap, not a wrong row.

Up: [map.md](map.md).
