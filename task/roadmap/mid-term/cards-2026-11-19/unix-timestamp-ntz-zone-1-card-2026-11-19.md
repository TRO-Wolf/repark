# Card UNIX-TIMESTAMP-NTZ-ZONE-1: `unix_timestamp` of a `TIMESTAMP_NTZ` column reads the session zone

**Date:** 2026-11-19. **Filed by:** the records clerk (`claude-haiku-5-5`), under Fable's guidance of 2026-11-19 (the owner's delegation, about 01:28 UTC). **Source:** Fable's reply of 2026-11-19 (reader-parse step 0), §2 row Q7, kept outside the repository; the step 0 [domain table](../../../wo/temp-view-frame-reader-parse-1/domain-table.md), §7 row D3.

**Status:** filed 2026-11-19, not dispatched. Its first step measures an Iceberg `timestamp` (NTZ) column this week and decides whether the card blocks the label.

**Status 2026-12-18:** closed (the owner, 2026-12-18, "Yes to all" to the orchestrator's recommendations). Not
reproduced, in the one cell run (measured 2026-12-17 on the product of main `1d873bf69` by a read-only
`claude-haiku-5-5` run, its counts checked by the orchestrator). Reopen with a statement that reproduces it.

**Severity: not rated** (Fable's guidance under the owner's delegation of 2026-11-19, about 01:28 UTC; Fable's Q7 default: card D3, with the Iceberg NTZ measurement as its first step).

## Finding

- Domain table D3: "`unix_timestamp` of a `TIMESTAMP_NTZ` column reads the session zone"; T set, 17 cells per reader; silent.
- Fable's Q7 row: "Default: card D3; its first step measures an Iceberg `timestamp` (NTZ) column. Run that measurement this week."
- Fable's Q7 reading, [R]: "An Iceberg NTZ column is in the label's scope. One clerk-grade probe settles whether it blocks."

**Main:** `unix_timestamp` of a `TIMESTAMP_NTZ` column reads the session zone, silently. Whether an Iceberg NTZ column blocks the label is not yet measured; that is this card's first step.

Up: [map.md](map.md).
