# Card EXTRACT-HOUR-DST-GAP-1: `extract(HOUR …)` over the Los Angeles spring-gap wall answers 2 where Spark answers 3

**Date:** 2026-11-19. **Filed by:** the records clerk (`claude-haiku-5-5`), under the owner's ruling of 2026-11-19 (ruling 1, about 12:17 UTC). **Source:** [domain table](../../../wo/string-hour-minute-second-1/domain-table.md) §6, row N7 (the step 0 of STRING-HOUR-MINUTE-SECOND-1, merged as #1369, `81ae984e`).

**Status:** filed 2026-11-19; not dispatched.

**Status 2026-12-18:** closed (the owner, 2026-12-18, "Yes to all" to the orchestrator's recommendations). Equal to
Spark on main in 10 cases, fixed by #1420 (measured 2026-12-17 on the product of main `1d873bf69` by a read-only
`claude-haiku-5-5` run, its counts checked by the orchestrator).

**Severity: S1 by class, label-blocking** (owner, 2026-11-19, about 18:00 UTC, verbatim: "merge 1371 on green, N7 S1, residual S3, carry on"). The ruled lists of 2026-11-19 did not name N7, and the domain table marks it "silent / loud"; the owner rated it S1, which ruling 1's class rule makes label-blocking.

## Finding

- **Silent and loud.** `extract(HOUR …)` over `gap` in Los Angeles answers `2` where Spark answers `3`: the naive wall is not resolved in the session zone. `nosec`, `tonly` and `yonly` raise or answer NULL. 32 cells per text (N7).

## First step

None is given in the source.

**Label (the owner, 2026-12-01, the re-rating):** not label-blocking; the S1 rating stays. Reason: [the workload re-rating](../../../wo/ice-v2-flat-aws-label-1/design/rerating-2026-12-01.md), section "Ruled".

Up: [map.md](map.md).
