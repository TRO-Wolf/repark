# map — task/roadmap/mid-term/cards-2026-12-24/

Ten cards filed 2026-12-24 by the orchestrator: two wrong-value defects of the pinned DataFusion's planner, JOIN-FILTER-NULL-KEYS-1 and WINDOW-LIMIT-FRAMES-1, each with its first part fixed and its second part open; the follow-ups of the Iceberg scan limit (#1711); and findings of the day's reviews and measuring units. The ratings are proposed, none is the owner's yet.

## Cards

- [JOIN-FILTER-NULL-KEYS-1](join-filter-null-keys-1-card-2026-12-24.md) (proposed S1) — the hash join's dynamic filter dropped the NULL keys of null-safe joins over Parquet, so `INTERSECT`, `EXCEPT` and `IS NOT DISTINCT FROM` joins answered wrong rows; part 1 fixed by #1714, part 2 open.
- [WINDOW-LIMIT-FRAMES-1](window-limit-frames-1-card-2026-12-24.md) (proposed S1) — a window value taken under a `LIMIT` without `ORDER BY` lost rows of its frame on both doors; part 1 fixed by #1715, part 2 open.
- [PLANNER-SWITCH-HAZARDS-1](planner-switch-hazards-1-card-2026-12-24.md) (proposed S2) — six DataFusion settings give wrong rows or fail when a session sets them, found by unit OPT1; filed, not dispatched.
- [ANSI-BOOLEAN-GUARD-RAISE-1](ansi-boolean-guard-raise-1-card-2026-12-24.md) (proposed S2) — under ANSI a boolean guard does not keep the guarded expression from raising, so the statement fails where Spark answers; filed, not dispatched.
- [ICEBERG-EMPTY-PROJECTION-ORC-AVRO-1](iceberg-empty-projection-orc-avro-1-card-2026-12-24.md) (proposed S2) — a read of an Iceberg table's ORC or Avro files that needs no column fails, such as `count(*)` over a table with a delete; filed, goes to the next Iceberg unit.
- [DELETE-NOT-IN-NULL-EMPTY-COMMIT-1](delete-not-in-null-empty-commit-1-card-2026-12-24.md) (proposed S3) — a `DELETE` that matches no row, such as `NOT IN` with a NULL, commits one snapshot more than Spark; filed, queued with the next small write unit.
- [DISPLAY-TAIL-FULL-READ-1](display-tail-full-read-1-card-2026-12-24.md) (proposed S3) — showing a table reads all of it for its last rows, and `tail(n)` collects every row; speed and memory only, every answer right; filed, not dispatched.
- [ICEBERG-SCAN-LIMIT-FOLLOW-UPS-1](iceberg-scan-limit-follow-ups-1-card-2026-12-24.md) (proposed S3) — what the limit on the Iceberg scan (#1711) left slower or open, with no wrong value found; filed for the next Iceberg unit.
- [CREATE-DATAFRAME-ACCEPTS-1](create-dataframe-accepts-1-card-2026-12-24.md) (proposed S3) — `createDataFrame` refuses an infinite float and a wide decimal that Spark accepts, so the call errors where Spark answers; filed, not dispatched.
- [SPEC-ID-NULLABLE-1](spec-id-nullable-1-card-2026-12-24.md) (proposed S4) — the metadata column `_spec_id` is `NOT NULL` where Spark reports it nullable, and every value is equal; filed, not dispatched.

Up: [../map.md](../map.md).
