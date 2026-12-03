# map — python/repark/tests/iceberg/held_frame

## Purpose

ICE-HELD-FRAME-SNAPSHOT-1 unit 1a (2026-11-20): a held Iceberg frame, or a DataFrame view over one, read or written
after a write to its own table in the same session answers the table as of the action, as Spark 4.1.2 re-binds at
execution (`V2TableRefreshUtil`), while a frame's own-plan actions keep their first binding and the time-travel forms
stay pinned. The parent [../map.md](../map.md) is at its size ceiling, so the pins live in this directory.

## Contents

- `test_ice_held_frame_snapshot_1.py` — 82 cells (41 shapes in both ANSI modes) against the recorded Spark answers:
  re-bound reads, deleted rows stored by `writeTo().create()` and `insertInto`, the self-append, own-plan `collect`,
  `explain` and `localCheckpoint`, `TABLE_ID_MISMATCH`, `COLUMNS_MISMATCH` (a dropped or widened column, and an added
  one under a derived frame's write), a DataFrame view after a recreate and after a dropped column, a dropped and
  re-added column read by name, a reordered column, `rollback_to_snapshot`, a pinned `VERSION AS OF`, a join with a
  fresh read, `TRUNCATE`, and a dropped table. 38 are red on main `9a48932f`; the 8 own-plan, checkpoint and
  time-travel cells are EQUAL on both (fix round 1 recount; round 0 wrote 40 and 6). pins: ice-held-frame-snapshot-1/1a.
  Fix round 1 (ENC-1, owner 2026-11-20), RePark only, since Spark has no table encryption gate: 4 cells where a held
  frame read after a refused write to a keyed table answers as before the write (and as a fresh read), and 9 pairs
  that read and write through a held frame, a DataFrame view over one, or a frame held across a same-session commit
  that adds or removes `encryption.key-id`, each against the same action on a fresh frame. Every pair is identical,
  refusal text included, and is pinned. pins: ice-held-frame-snapshot-1/1a-enc-1.
  Delta 1 (2026-11-20): 14 of the 60 Spark cells (7 shapes) pin `explain` after a change. `explain()`, and a child's,
  raise `COLUMNS_MISMATCH` after a dropped column, `TABLE_ID_MISMATCH` after a recreate and `TABLE_OR_VIEW_NOT_FOUND`
  after a drop; `explain(True)` prints the condition; SQL `EXPLAIN` over a DataFrame view returns rows that name the
  view's condition; `explain` after an insert prints a plan. 12 are red on main and 10 on the fix round 1 head. The 4
  refused-write cells read the held frame by `count` and by a child, since `collect` keeps its first binding.
  pins: ice-held-frame-snapshot-1/1a-delta-1.
  Delta 2 (2026-11-20, D1): 22 of the 82 Spark cells (11 shapes) pin a frame `spark.sql("SELECT * FROM <view>")` built
  over a DataFrame view of a held frame before the change. After a recreate its `count`, `collect` and `explain()`
  raise `TABLE_ID_MISMATCH`, also over a filtered frame's view and when a write came between the view and the frame;
  after a dropped column `count` and `explain()` raise `COLUMNS_MISMATCH`; after a drop `TABLE_OR_VIEW_NOT_FOUND`;
  after an insert `count` answers 3 and `explain` prints a plan. 20 are red on main and 14 on the delta 1 head.
  pins: ice-held-frame-snapshot-1/1a-delta-2.
- `test_ice_held_frame_snapshot_1b.py` — unit 1b (2026-12-02): 204 cells (102 shapes in both ANSI modes) from
  `_ice_held_frame_snapshot_1b_cells.py`, recorded on Spark 4.1.2 by `_record_ice_held_frame_snapshot_1b.py` into
  `ice_held_frame_snapshot_1b_spark_oracle.json`. Each of the seven writers (`create`, `createOrReplace`, `replace`,
  `append`, `overwritePartitions`, `overwrite(<filter>)`, bare `mergeInto`) × `USE`, a shadowing view, a replaced SQL
  view, a reordered table, a branch (identifier and `branch` option), a moved tag, `TIMESTAMP AS OF`, a re-registered
  UDF and `caseSensitive`: Spark's own error where Spark refuses, `[UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN]` where it
  answers, and Spark's answer for a reorder under the by-name writers. Controls answer as Spark: no change, a data-only
  `INSERT`, a derived `filter`, `localCheckpoint`, `saveAsTable`, `USE` undone, a UDF registered again with the same
  body, a SQL view created again the same way, `ADD COLUMN` under a SQL view and under `mergeInto`, and a pinned
  `VERSION AS OF`. pins: ice-held-frame-snapshot-1/1b.
- `test_ice_held_frame_snapshot_1b_d1.py` — unit 1b delta 1 (2026-12-02): 52 cells (26 shapes, both ANSI modes) from
  `_ice_held_frame_snapshot_1b_d1_cells.py`, recorded by the same recorder (`d1`) into
  `ice_held_frame_snapshot_1b_d1_spark_oracle.json`. Refused where Spark answers: a cached, persisted, lazy or
  `CACHE TABLE`-served frame after `USE`, a shadowing view, `ADD COLUMN` then `INSERT` or a written branch, and a cached
  text's reorder; a UDF text, a text with a write word in a literal and a `WITH` text after `USE` or a shadowing view;
  a DataFrame view rebuilt with other rows. Spark's answer: a cached frame after no change, an `INSERT`, a reorder or
  `ADD COLUMN` alone and a moved tag, a cached text's widened column by name, a `CACHE TABLE` text's reorder, a view
  rebuilt with the same rows. pins: ice-held-frame-snapshot-1/1b-delta-1. **Delta 2 (owner 2026-12-03):** the cache
  exception is gone, so those five cached shapes (`SPARK_SERVES_ITS_CACHE_D1`, 10 cells) are a declared divergence:
  `test_spark_serves_its_cache_and_repark_refuses_as_a_declared_divergence` asserts Spark answered and RePark raises
  `HELD_FRAME_REPLAN` (card HELD-FRAME-CACHE-SERVE-1). pins: ice-held-frame-snapshot-1/1b-delta-2.
- `test_ice_held_frame_snapshot_1_cached.py` — unit 2 (2026-11-21): 68 cells (34 shapes in both ANSI modes) on a
  cached Iceberg frame against the recorded Spark answers. A same-session write (`INSERT`, `DELETE`, `MERGE`,
  `overwrite`, `insertInto`, `writeTo().append()`, two inserts) re-fills the cache for the next query, through a
  child, a DataFrame view, a cached SQL-view frame, a nested cache and a cached join; `REFRESH TABLE` and
  `refreshTable` re-fill it (a new `current_timestamp()`); a write to another table, a failed write, a property
  change and a fresh read keep it. Own-plan actions keep the binding of `cache()` or of their first action. A
  cached bare table keeps its fill after a dropped or renamed column; with new data after the change it re-binds
  (`COLUMNS_MISMATCH`, `TABLE_ID_MISMATCH`, `TABLE_OR_VIEW_NOT_FOUND`, or the old columns over the new rows). 50 are
  red on main `0cc65e9a`. pins: ice-held-frame-snapshot-1/unit-2.
- `_ice_held_frame_snapshot_1_cached_cells.py` — unit 2's cells, engine-agnostic.
- `_record_ice_held_frame_snapshot_1_cached.py` — re-records unit 2's oracle, as the recorder below does.
- `ice_held_frame_snapshot_1_cached_spark_oracle.json` — unit 2's recorded Spark answers, keyed by ANSI mode.
- `test_ice_held_frame_snapshot_1_live_twin.py` — the live Glue and S3 Tables cells' local twin (2026-11-21): the
  helper `../../parity/_acceptance_held_frame.py` on a `type=hadoop` catalog in both ANSI modes. The `insert`, `delete`
  and `copy` rows answer Spark's held and fresh answers; the cost rows print parseable lines.
  LIVE-SECOND-WRITER-1 (2026-11-22): the seven cached shapes run on the facade with a writer the reader cannot see
  (`type=hadoop` is in-process, so no other process's commit can reach it), every read answers 2, and the validity
  read fails the cell on both legs. The grading is pinned on Fable's measured Spark answers in three cache windows
  (both legs pass), on main's two predictions, and on refused writes, commits and steps.
  pins: ice-held-frame-snapshot-1/live-aws. Unit 2 delta 2 (2026-11-22): `PENDING_1394` is empty; main's two
  predictions break the rule at exactly the 27 reads it held, and the head's prediction passes with no exemption.
- `test_ice_held_frame_snapshot_1_cache_levels.py` — unit 2 delta 2 (2026-11-22), both ANSI modes: after a
  same-session insert or property commit, a later `spark.table(t)` or `isCached` leaves a cached `spark.table(t)` (or
  its alias) cached, as Spark 4.1.2 does (measured: `is_cached` true, the count refilled); each shape caches at
  Spark's level (`spark.table`, `read.table` and their aliases at the table level; SQL, `select`, `filter`, `groupBy`,
  an alias of a filter and a DataFrame view at the query level), and the level reaches the native registration;
  `cacheTable` and `CACHE [LAZY] TABLE` cache at the table level; an eager cache keeps the old snapshot-token drop.
- `_held_frame_writer_double.py` — a stand-in for the other writer's process that speaks its line protocol with no
  JVM, so the twin pins the writer client's replies, its refusal and exit paths, and the log scrub.
- `_ice_held_frame_snapshot_1_cells.py` — the cells, engine-agnostic, shared by the test and the recorder.
- `_ice_held_frame_snapshot_1_enc_1_cells.py` — the ENC-1 cells (fix round 1), RePark only.
- `_record_ice_held_frame_snapshot_1.py` — re-records the oracle on live PySpark 4.1.2 with Iceberg 1.11.0:
  `python _record_ice_held_frame_snapshot_1.py <runtime jar> <empty warehouse dir>`.
- `ice_held_frame_snapshot_1_spark_oracle.json` — the recorded Spark answers, keyed by ANSI mode.

Up: [../map.md](../map.md).
