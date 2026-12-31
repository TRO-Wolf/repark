# NATIVE-DOOR-FRAME-PLANNING-SNAPSHOT-1 — a native-door frame answers the snapshot it was planned on, and on the in-memory catalog a persistent view is "not found" right after a commit

**Rating: item 1 not judged (the review: "S1 if the native door follows Spark's re-bind"; the native door's reference
is not settled); item 2 proposed S2 (the review's rating). Proposed for the orchestrator, not yet rated by the
owner.**

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** the review of #1738 at `cb96ed6c4`, findings F6 and F7
(`review/1738-cb96ed6c4.md` in the orchestrator's plan folder). **Measured:** by the review on the CI wheel of
`staging` `4d13a80f9` and the head of #1738; item 1 again on 2026-12-31 by the records agent on the CI wheel of
`staging` `b305724ef` (#1738 merged). Item 2 was not run again (a rate cell). Raw outputs are outside the tree.

**Status:** open; item 1 waits for the native door's reference.

## Finding

**Item 1.** On the native door (`repark.sql`) with a Hadoop catalog `hn`:

```sql
CREATE TABLE hn.r.t21 (id INT, s STRING);
INSERT INTO hn.r.t21 VALUES (1, 'old'), (2, 'old');
-- frame = repark.sql("SELECT id, s FROM hn.r.t21")
UPDATE hn.r.t21 SET s = 'new' WHERE id = 1;
```

The frame, collected after the UPDATE, answers `(1, old), (2, old)`; a read by name answers `(1, new), (2, old)`
(2026-12-31). The review: the frame answered the old rows in 200 of 200 runs on both wheels, a read by name or on
another thread in 0 of 200.

**Item 2.** On the in-memory catalog, a persistent view created just before is read right after a commit, beside 4
busy threads, and fails with "table … not found": head 8 of 199 runs, base 20 of 200 (the review). Not traced.

## Repair

Item 1: settle the native door's reference first; if it is Spark's re-bind, the frame answers the new rows in every
run. Item 2: a trace of the "not found", then 0 failures at the same run count.

## Related records

- METADATA-COLUMN-FRAME-REBIND-1 and METADATA-COLUMN-SELECT-REFUSED-1 (this folder): the other open findings of the
  same review.

Up: [map.md](map.md).
