# TEMP-VIEW-SELF-REPLACE-1 — `CREATE OR REPLACE TEMP VIEW v AS SELECT … FROM v` over a frame view is accepted and the view is then unreadable

**Rating: proposed S2 (the review's rating for N2; proposed for the orchestrator, not yet rated by the owner).** The
statement Spark refuses is accepted, and the view is lost.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** the review of #1734 at `e1113dc65`, finding N2
(`review/1734-e1113dc65.md` in the orchestrator's plan folder). **Measured:** by the review on the base and head of
#1734; again on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`, against Spark 4.1.2 live.
Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

`spark.range(3).createOrReplaceTempView("selfv")`, then:

```sql
CREATE OR REPLACE TEMP VIEW selfv AS SELECT * FROM selfv WHERE id < 2
```

| | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| the statement | `[RECURSIVE_VIEW] Recursive view selfv detected (cycle: selfv -> selfv)` | accepted |
| `SELECT * FROM selfv ORDER BY id` afterwards | `(0), (1), (2)`: the view is kept | `[VIEW_EXCEED_MAX_NESTED_DEPTH] The depth of view selfv exceeds the maximum view resolution depth (100).` |

#1734's own test of the statement builds `selfv` as a SQL view only, so it does not reach the frame view.

## Repair

Refuse the statement with Spark's `RECURSIVE_VIEW` text and keep the view, over a frame view and a SQL view. Proof:
the two rows above equal Spark's.

Up: [map.md](map.md).
