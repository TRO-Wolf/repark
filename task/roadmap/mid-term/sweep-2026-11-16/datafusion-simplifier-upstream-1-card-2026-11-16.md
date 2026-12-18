# Card DATAFUSION-SIMPLIFIER-UPSTREAM-1: five DataFusion 54.1.0 simplifier rewrites give answers Spark does not give, and each is wrong by DataFusion's own semantics

**Date:** 2026-11-16. **Filed by:** the records clerk (`claude-haiku-5-5`), from Fable's simplifier audit of 2026-11-16 (rewrites 1 to 5; Fable re-measured them with its own probe). Measured before #1341 and #1345, on main's package `pkg-ddu1-7b21bde3` against Spark 4.1.2. The sweep re-run on main `e50ed17f` does not cover this audit cell; it was not re-measured on that main.

**Status:** ruled 2026-11-16, not dispatched; label-blocking (S1). Upstream reports and any patched crate are not decided here.

**Status 2026-12-18:** treated as a wrong answer on today's route as well as a blocker of the route switch (the
owner, 2026-12-18, "Yes to all" to the orchestrator's recommendations). Measured 2026-12-17 on the product of main
`1d873bf69` by a read-only `claude-haiku-5-5` run, its counts checked by the orchestrator: `SELECT -(a & 3) FROM
(SELECT 4 AS a)` is 0 on Spark and -3 on RePark, and a `CREATE TABLE AS SELECT` stores it.

**Severity:** S1, label-blocking, ruled 2026-11-16 for the group. Each rewrite can be ruled on its own; rewrite 1 needs a non-nullable input.

Ruled 2026-11-16 ("Merge those and defaults."): S1, label-blocking. The unit is a sized patch of DataFusion's simplifier, queued after the string-cast build. Filing the bugs upstream is a separate owner decision.

## Finding

Five rewrites in DataFusion 54.1.0's expression simplifier change an answer on a plain shape. The audit's inventory gives each rule an id and a file:line. Fable's audit states they are wrong under DataFusion's own semantics, so they are upstream bugs.

## Measured

| # | rule (inventory id, file:line) | cell | Spark 4.1.2 | main |
|---|---|---|---|---|
| 1 | SIM-BIT-NEG (`ES:1193-1215`, `1267-1289`, `1341-1363`): `(-A) & A → 0`, `(-A) \| A → -1`, `(-A) ^ A → -1` on a non-nullable column | `(-id) & id` for id 1, 2, 3 | 1, 2, 1 | 0, 0, 0 |
| 2 | SIM-BIT-XOR-SELF (`ES:1365-1397`): `A ^ A → 0` | `a ^ a` with a NULL `a` (id 3) | NULL | 0 |
| 3 | SIM-NEG-DISTRIBUTE (`ES:1427-1429`): `-(A & B) → (-A) \| (-B)` | `-(a & b)` for (1,0), (2,1), (3,2) | 0, 0, -2 | -1, -1, -1 |
| 4 | SIM-INLIST-ALGEBRA (`ES:1812-1926`): `a IN L1 AND a NOT IN L2` folded into one list, a NULL item dropped | `WHERE a IN (1, 2, 3) AND a NOT IN (2, NULL)` | no rows | the rows with id 0 and id 2 |
| 5 | FN-POWER (`fn/math/power.rs:568-615`): `power(a, 0) → 1` | `power(NULL, 0)` (id 1) | NULL | 1.0 |

Rewrite 1 was measured in the audit's v2 case `bit_neg_nonnull`, whose output is not saved in the audit's check folder; the figures are the audit report's. Rewrites 2 to 5 are from the recorded ANSI-on outputs. The audit reports rewrites 1 to 5 as identical in both ANSI modes.

Reproduction, with `<scratchpad>` the Fable audit scratch folder (not committed):
`python3 <scratchpad>/audit/check/verify.py repark true`, and the same with `spark` in place of `repark`; the cases `xor_self`, `neg_and`, `in_notin_null`, `power_zero`.

## Not yet known

The seat, and the choice between one small patch to the simplifier with upstream reports and six guards in RePark, which the audit's section 6 raises. Not decided here. CAST-LITERAL-UNWRAP-1 sets aside its own unwrap rule (inventory id SIM-UNWRAP-CAST), a different rule.

**Label (the owner, 2026-12-01, the re-rating):** not label-blocking; the S1 rating stays. Reason: [the workload re-rating](../../../wo/ice-v2-flat-aws-label-1/design/rerating-2026-12-01.md), section "Ruled".

Up: [map.md](map.md).
