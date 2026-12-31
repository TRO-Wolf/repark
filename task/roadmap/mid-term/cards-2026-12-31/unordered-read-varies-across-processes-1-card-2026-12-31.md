# UNORDERED-READ-VARIES-ACROSS-PROCESSES-1 — order-dependent statements without an order change between processes on the direct read of an Iceberg table above one partition

**Rating: proposed S3, pending a ruling (the records agent's proposal for the orchestrator; neither source rates the
variation; not rated by the owner).** No value is wrong against Spark, which answers `first_value` and `last_value OVER ()` over the same table three
ways in three runs (the review of #1737, `review/1737-935dbf632.md`, its `out/coop/spark.json`); for `row_number`
Spark's order was not measured; the product rule
"same query + same snapshot = same bytes, every time" (`PROJECT.md`, line 71) is what it fails, if that rule covers
these statements.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** unit RO4 (`handback/ro4.md` in the orchestrator's plan folder,
"Step 0", "The bar" line 1, "What is left") and the review of #1741 at `9aa4933c3`, finding F5 and section 4
(`review/1741-9aa4933c3.md`). **Measured:** by both on `staging` `dfeda8855` and the head of #1741; again on
2026-12-31 by the records agent on the CI wheel of `staging` `b305724ef` (#1741 merged). Spark was run on the
`first_value` and `last_value` statements by the review of #1737 only. Raw outputs are outside the tree.

**Status:** open; a ruling first, on which statements the reproducibility rule covers.

## Finding

An Iceberg table of 4 data files of 20,000 shuffled ids (80,000 rows), 16 target partitions, 4 fresh processes, on
2026-12-31:

| statement | answers in 4 processes |
|---|---|
| `SELECT id, row_number() OVER () AS rn FROM hc.db.icew4` (digest of the sorted pairs) | 4 |
| the same through `CREATE TEMP VIEW v44 AS SELECT * FROM hc.db.icew4` | 3 |
| `first_value(id) OVER ()`, `last_value(id) OVER ()`, direct and through the view | 1, the same on both roads |

By RO4 (8 processes × 3 reads, 15 cells) and the review (8 × 3, 20 configurations), the direct read varies above one
partition for `row_number() OVER ()`, `collect_list(id) OVER ()`, `collect_list(id)` as an aggregate, `LIMIT n`,
`first_value(id)` as an aggregate, the facade's `first()` and a plain read without order, on both wheels: "24
answers in 24 reads, single only at 1 partition" (the review). On the review's head, `cache()` gave one answer a
configuration for `row_number`, `LIMIT`, `first()` and the plain read.

## Repair

A ruling first. Then, for the statements it covers: 4 fresh processes over a 4-file table at 16 partitions give one
answer, by ordering the scan or by a documented exception.

## Related records

- COLLECT-LIST-WINDOW-TAKE-PANIC-1 (this folder): the same window over all 80,000 rows panics.

Up: [map.md](map.md).
