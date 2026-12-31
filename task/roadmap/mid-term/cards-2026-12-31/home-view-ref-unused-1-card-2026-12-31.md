# HOME-VIEW-REF-UNUSED-1 — `repark.spark._temp_views.home_view_ref` has no caller

**Rating: none (a follow-up of code hygiene, not a defect; the records agent's reading; not rated by the owner).** No
answer changes.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** unit AL1 (`handback/al1.md` in the orchestrator's plan folder,
"Found on the way, not this unit's"); the review of #1740 repeats it (`review/1740-78bb1b016.md`, section 3, row 2).
**Measured:** by reading; read again on 2026-12-31 by the records agent in `staging` `b305724ef`.

**Status:** open, not dispatched.

## Finding, by reading

On `staging` `b305724ef`, `git grep home_view_ref` finds the definition
(`python/repark/src/repark/spark/_temp_views.py:52`), one import (`python/repark/src/repark/spark/dataframe/core.py:35`),
two rows of `python/repark/tests/dataframe/_dfcore_1_expected.py` (lines 140 and 289), one map line and three lines
of an archived ledger; no call. By
AL1's history, #647 replaced the scan it was written for, and #1740 removed the registration beside it.

## Repair

Remove the function, its import and its rows in `_dfcore_1_expected.py` in one change, and run the tests that list
the module's names.

Up: [map.md](map.md).
