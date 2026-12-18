# CAST-ARRAY-NULL-TEXT-1 — an array with a NULL element cast to STRING shows the NULL as nothing

**Rating: S2 (owner, 2026-12-18).** A different stored text, with no error.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 on the product
of main `1d873bf69`, by a read-only `claude-haiku-5-5` run (14 cases) and once by the orchestrator, on Spark 4.1.2
with Iceberg 1.11.0.

**Status:** filed, not dispatched.

## Finding

Over `t(a ARRAY<INT>)` holding `[1, NULL, 3]`, `SELECT CAST(a AS STRING) FROM t`: Spark answers `[1, null, 3]`;
RePark answers `[1, , 3]`. `INSERT INTO t2 SELECT CAST(a AS STRING) FROM t` stores RePark's text.

Up: [map.md](map.md).
