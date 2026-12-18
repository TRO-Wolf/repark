# TRY-CAST-NTZ-SINGLE-DIGIT-1 — `TRY_CAST` of a text with a one-digit hour to TIMESTAMP_NTZ is NULL

**Rating: S2 (owner, 2026-12-18).** A NULL where Spark has a value, with no error; a write stores it.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 on the product
of main `1d873bf69`, by a read-only `claude-haiku-5-5` run and once by the orchestrator, on Spark 4.1.2.

**Status:** filed, not dispatched.

## Finding

`TRY_CAST('2024-03-05 1:02:03' AS TIMESTAMP_NTZ)`: Spark answers `2024-03-05 01:02:03`; RePark answers NULL. The
read-only run saw the same for a one-digit month. `TRY_CAST` of the same text to TIMESTAMP equals Spark. An INSERT
stores the NULL.

Up: [map.md](map.md).
