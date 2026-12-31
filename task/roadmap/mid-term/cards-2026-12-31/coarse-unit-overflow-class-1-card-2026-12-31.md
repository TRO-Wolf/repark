# COARSE-UNIT-OVERFLOW-CLASS-1 — a seconds or milliseconds value outside the microsecond range raises an unclassed Arrow overflow

**Rating: proposed S4 (the review's rating; proposed for the orchestrator, not yet rated by the owner).** No Spark
reference exists for these values: Spark's Parquet reader cannot read them. The defect is the error's form, an Arrow
overflow with no class, in both ANSI modes. Nothing is stored.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the closing round of
#1716. **Found by:** the review of #1716 at `146db4427`, finding R7 (`review/1716-146db4427.md` in the orchestrator's
plan folder). **Measured:** by the review on `staging` `7510a01e2` and on the head of #1716; again on 2026-12-31 by the
records agent on the CI wheel of `staging` `b305724ef` (#1716 merged on 2026-12-28). Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

A temporary view `zo` made by `createDataFrame` holds `ntz_s` (`timestamp[s]`) and `ntz_ms` (`timestamp[ms]`) of
9,223,372,036,854 s, 9,223,372,036,855 s, -9,223,372,036,855 s, 9999-12-31 23:59:59 and NULL, beside a DATE `d`. Only
the first and the fourth fit in microseconds.

| statement (`{t}` = `ntz_s` or `ntz_ms`) | ANSI | `staging` `7510a01e2` (the review) | `staging` `b305724ef` (2026-12-31) |
|---|---|---|---|
| `SELECT rid, array({t}, d) AS v FROM zo` | on | `[CAST_OVERFLOW]` | `Arrow error: Arithmetic overflow: Overflow happened on: 9223372036855 * 1000000` (`ntz_s`), `… 9223372036855000 * 1000` (`ntz_ms`), no class |
| the same | off | answers, the element NULL | the same unclassed overflow |
| `SELECT rid, CAST({t} AS TIMESTAMP) AS v FROM zo` | on and off | the unclassed overflow | NULL for the first three rows (the first among them, although it fits in microseconds), 9999-12-31 23:59:59 for the fourth, NULL for NULL |

The review names `CASE`, `coalesce`, `UNION ALL`, `named_struct` and `{t} = d` as further forms with the first
row's answers; they were not run again today.

## Repair

Name the overflow on every form: under ANSI on raise Spark's `CAST_OVERFLOW` (or `DATETIME_OVERFLOW`) class, under
ANSI off answer NULL, for seconds and milliseconds alike; and decide the ANSI-on cast to `TIMESTAMP`, which answers
NULL today, by the same rule.

Up: [map.md](map.md).
