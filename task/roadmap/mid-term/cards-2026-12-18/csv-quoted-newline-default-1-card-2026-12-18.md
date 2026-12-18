# CSV-QUOTED-NEWLINE-DEFAULT-1 — a quoted field that holds a newline is one row on RePark and two on Spark

**Rating: not rated.** It needs a decision on the target first: Spark's default reading, or the reading of the CSV
standard.

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17 on the product
of main `1d873bf69`, by a read-only `claude-haiku-5-5` run on Spark 4.1.2 with Iceberg 1.11.0.

**Status:** filed, not dispatched.

## Finding

A file with the header `x,k` and one record whose first field is quoted and holds a line break (`"l1`, line
break, `l2",z`), read with default options and the schema `x STRING, k STRING`:

- Spark splits the record at the line break and answers two rows: `l1`, NULL and `l2"`, `z`.
- RePark keeps one row: `l1` + line break + `l2`, `z`.

With `multiLine` set to `true` both answer RePark's row. A `writeTo(...).append()` of the frame stores each
engine's own rows.

Up: [map.md](map.md).
