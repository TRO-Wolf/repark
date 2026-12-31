# METADATA-COLUMN-FRAME-REBIND-1 — a frame that names a metadata column answers its planning state after the session's own commit, and writes through it store the older rows

**Rating: proposed S0 (the review's rating: a write through the frame stores the older rows; proposed for the
orchestrator, not yet rated by the owner).** A silent old answer on a default path. The S0 rests on the review's
write cells, which were not run again today; today's cell is a read.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28. **Found by:** the review of #1738 at `cb96ed6c4`, finding F3
(`review/1738-cb96ed6c4.md` in the orchestrator's plan folder). The final review of #1738 (`review/1738-30daa1554.md`,
"Known open points" (v)) measured `staging` equal to the head in 72 of 72 probes, 34 unlike Spark. **Measured:** again
on 2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef` (#1738 merged), against Spark 4.1.2 live
with the Iceberg 1.11.0 runtime, Hadoop catalog. Raw outputs are outside the tree.

**Status:** open, not dispatched; the repair is a unit of its own.

## Finding

```sql
CREATE TABLE hc.db.m18 (id INT, s STRING) USING iceberg;
INSERT INTO hc.db.m18 VALUES (1, 'old'), (2, 'old'), (3, 'old');
```

Frames made, then `UPDATE hc.db.m18 SET s = 'new' WHERE id = 1`, then the frames collected (2026-12-31):

| frame | Spark 4.1.2 | `staging` `b305724ef` |
|---|---|---|
| `spark.sql("SELECT _file, id, s FROM hc.db.m18").select("id", "s")` | `(1, new), (2, old), (3, old)` | `(1, old), (2, old), (3, old)` |
| `spark.sql("SELECT id, s FROM hc.db.m18")` | `(1, new), …` | `(1, new), …` |
| a read by name after the UPDATE | `(1, new), …` | `(1, new), …` |

The review's other shapes, each answering the old rows on both its wheels: `_pos`, `_spec_id` and `_partition` in the
projection, `WHERE _file IS NOT NULL`, `count(_file)`, and a temporary view of such a frame. Its write cells, not run
again today: `INSERT INTO t2 SELECT id, s FROM <temporary view of the frame>` and
`frame.select("id", "s").writeTo(t2).append()` store `old,old,old` where Spark stores `new,old,old`; a MERGE with
that view as source merges the old values where Spark fails with `INTERNAL_ERROR`.

## Cause, by the review's reading

Metadata columns are served by `MetadataColumnsTableProvider` (`crates/repark-iceberg/src/catalog/metadata_columns.rs`),
and the rebind knows only `IcebergTableProvider` bindings (`session_tables/mod.rs`), so such a scan is not re-bound to
the session's table. Not traced by a run.

## Repair

Re-bind a scan served by the metadata-column provider as the plain one is re-bound. Proof: each shape answers the new
rows after a same-session UPDATE, INSERT and MERGE, and the two write cells store `new,old,old`, read back by Spark.

## Related records

- [ICE-HELD-FRAME-SNAPSHOT-1](../cards-2026-11-19/ice-held-frame-snapshot-1-card-2026-11-20.md): the rebind of frames
  served through `IcebergTableProvider`, repaired; this card is its residue.

Up: [map.md](map.md).
