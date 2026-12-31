# TEMP-VIEW-OVER-TIME-TRAVEL-1 — a temporary view over a `VERSION AS OF` read cannot be read

**Rating: proposed S2 (the review's rating for F1; proposed for the orchestrator, not yet rated by the owner).** The
view is accepted and every read of it refuses, where Spark answers.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** the review of #1741 at `9aa4933c3`, finding F1 and section 4
(`review/1741-9aa4933c3.md` in the orchestrator's plan folder). **Measured:** by the review on `staging` `dfeda8855`
and the head of #1741 (both fail); again on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef`
(#1741 merged), against Spark 4.1.2 live with the Iceberg 1.11.0 runtime, Hadoop catalog. Raw outputs are outside
the tree.

**Status:** open, not dispatched.

## Finding

```sql
CREATE TABLE hc.db.tt39 (id INT) USING iceberg;
INSERT INTO hc.db.tt39 VALUES (1);   -- snapshot <s1>
INSERT INTO hc.db.tt39 VALUES (2);
CREATE TEMP VIEW ttv39 AS SELECT * FROM hc.db.tt39 VERSION AS OF <s1>;
SELECT * FROM ttv39;
```

| | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| the CREATE | accepted | accepted |
| `SELECT * FROM ttv39` | `(1)` | `[TABLE_OR_VIEW_NOT_FOUND] The table or view __repark_tt_1 cannot be found.` |
| the same `VERSION AS OF` read inline | `(1)` | `(1)` |

## Cause, by the review

"The door's ephemeral view (`crates/repark-core/src/time_travel.rs:444`, `__repark_tt_{n}`) is gone by the time the view
is read." Whether by reading or by a run is not stated.

## Related records

- [TEMP-VIEW-OVER-CDF-VIEW-1](../temp-view-over-cdf-view-1-card-2026-11-16.md): a temporary view over another internal
  name (`__repark_cdf_…`) fails the same way once that name is gone.

Up: [map.md](map.md).
