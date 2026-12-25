# SPEC-ID-NULLABLE-1 — the metadata column `_spec_id` is `NOT NULL` where Spark reports it nullable

**Rating: proposed S4 (the orchestrator; not yet rated by the owner).** A schema difference in one metadata
column. Every value is equal.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1711 (its finding F4, on the base wheel as well). **Measured:** 2026-12-24 on the wheel of the third candidate
(`416f7a286`) and on Spark 4.1.2 live with Iceberg 1.11.0; a first run on a release build of `staging`
`72c87ec10`, whose output was not kept, showed the same. Raw output outside the tree, in the orchestrator's plan folder
(`results/cards-2026-12-24`).

**Status:** filed, not dispatched.

## Finding

`SELECT _spec_id, _partition, _file, _pos, id FROM t LIMIT 6` over a table whose partition spec changed:

| Column | Spark 4.1.2 | RePark |
|---|---|---|
| `_spec_id` | `int`, nullable | `int`, **not nullable** |
| `_partition` | `struct<id_bucket:int,k_trunc_10:int>`, nullable | the same |
| `_file` | `string`, not nullable | the same |
| `_pos` | `bigint`, not nullable | the same |

The review found no other difference of type or nullability on the Spark door in its 1,269 cells.

Up: [map.md](map.md).
