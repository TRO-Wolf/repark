# ARRAYS-OVERLAP-EMPTY-1 — `arrays_overlap` of an empty array and an array with a NULL is NULL

**Rating: S3 (owner, 2026-12-18).**

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 on the product
of main `1d873bf69`, by a read-only `claude-haiku-5-5` run and once by the orchestrator, on Spark 4.1.2.

**Status:** filed, not dispatched.

## Finding

Over `t(a ARRAY<INT>, b ARRAY<INT>)` holding `[]` and `[3, NULL]`, `SELECT arrays_overlap(a, b) FROM t`: Spark
answers `false`; RePark answers NULL. A write stores the NULL.

Up: [map.md](map.md).
