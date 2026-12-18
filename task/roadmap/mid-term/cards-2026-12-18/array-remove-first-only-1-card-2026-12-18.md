# ARRAY-REMOVE-FIRST-ONLY-1 — `array_remove` removes only the first matching element

**Rating: S1 (owner, 2026-12-18).** A wrong answer with no error, on today's route; a write stores it.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 on the product
of main `1d873bf69`, by a read-only `claude-haiku-5-5` run (four cases) and once by the orchestrator, on Spark
4.1.2 with Iceberg 1.11.0.

**Status:** filed, not dispatched.

## Finding

Over `t(a ARRAY<INT>)` holding `[1, 1, 2]`, `SELECT array_remove(a, 1) FROM t`: Spark answers `[2]`; RePark
answers `[1, 2]`. `INSERT INTO t2 SELECT size(array_remove(a, 1)) FROM t` stores 2 where Spark stores 1.

Up: [map.md](map.md).
