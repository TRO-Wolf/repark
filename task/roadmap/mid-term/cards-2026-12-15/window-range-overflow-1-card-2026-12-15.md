# WINDOW-RANGE-OVERFLOW-1 — a RANGE offset beyond the key's type answers where Spark refuses

**Rating: S3 (owner, 2026-12-15).**

**Date:** 2026-12-15. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** the independent check of engine unit B1b-2b2 (#1606), on Spark 4.1.2 at default settings.

## Finding

`... RANGE BETWEEN 3000000000 PRECEDING ...` over an `INT` key: Spark raises `CAST_OVERFLOW`; today's route answers
rows. The bridged plan records `bridge error ... Can't cast value -3000000000 to type Int32`, so it never answers.

Up: [map.md](map.md).
