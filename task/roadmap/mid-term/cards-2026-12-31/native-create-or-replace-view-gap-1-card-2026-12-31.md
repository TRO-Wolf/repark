# NATIVE-CREATE-OR-REPLACE-VIEW-GAP-1 — the native door's `CREATE OR REPLACE VIEW` drops the view and then registers it, so a reader can find no view

**Rating: proposed S3 (the review rated F5 of #1734 S2; the orchestrator proposes S3 because the refusal appears only
under a thread race; not yet rated by the owner).** A reader beside a replacing thread is refused "not found".

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** the fix round of #1734 (`handback/ms4.md` in the orchestrator's plan
folder, "What is left", first item) and the review of #1734 at `e1113dc65` (`review/1734-e1113dc65.md`, F5).
**Measured:** by MS4 with a Rust probe on its own build; again on 2026-12-31 by the records agent on the CI wheel of
`staging` `b305724ef`, from Python through `repark.sql` (the native door is reachable that way). Not a Spark question:
the probe asks only whether the name is found. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

| probe | lookups that missed |
|---|---|
| MS4's Rust probe: native `CREATE OR REPLACE VIEW` 4,000 times on a thread, `table_exist` on the main thread | 8,041 of 1,662,744 |
| the same probe on the Spark door's `CREATE OR REPLACE TEMP VIEW` (after #1734) | 0 of 6,570,467 |
| 2026-12-31, Python: `repark.sql("CREATE OR REPLACE VIEW nv20 AS SELECT 1 AS x")` 4,000 times on a thread, `repark.sql("SELECT x FROM nv20")` on the main thread until it ends | 31 of 1,908 reads refused `Error during planning: table 'datafusion.public.nv20' not found` |

## Cause, by MS4's reading

The native door reaches DataFusion's `SessionContext::create_view`, which deregisters the name and then registers the
new view; the provider has no swap. The Spark door's replace did the same two steps until #1734 made it one.

## Repair

Replace through the registry's swap on the native door too. Proof: 0 missed reads over a run of this size, and the
native door's other answers to `CREATE OR REPLACE VIEW` (name, schema, errors) unchanged.

Up: [map.md](map.md).
