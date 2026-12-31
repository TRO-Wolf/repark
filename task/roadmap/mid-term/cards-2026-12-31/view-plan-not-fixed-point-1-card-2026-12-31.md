# VIEW-PLAN-NOT-FIXED-POINT-1 — the plan read through a view is not a fixed point across optimizer passes, and a view over a non-equality RIGHT JOIN runs 2.9 times the direct read

**Rating: proposed S3, a cost (the reviews' rating; proposed for the orchestrator, not yet rated by the owner).** No
answer moves; plans grow and change with each level of view.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-28 and its draft update of 2026-12-30. **Found by:** the review of #1737 at
`935dbf632`, findings F4 and F5 (`review/1737-935dbf632.md` in the orchestrator's plan folder); the review of #1741 at
`9aa4933c3`, section 6, F6 (a) and F7 (`review/1741-9aa4933c3.md`); unit RO4 (`handback/ro4.md`, "The bar" line 4).
**Measured:** by those sources on their wheels; the first kind again on 2026-12-31 by the records agent on the CI
wheel of `staging` `b305724ef`. Not timed today. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

**Predicate copies, Parquet.** A 4-file Parquet view `lv0`, then `CREATE OR REPLACE TEMP VIEW lv1 AS SELECT * FROM
lv0`, `lv2` over `lv1`, `lv3` over `lv2`; `EXPLAIN SELECT id, g FROM lvN WHERE id % 3 = 0`. The scan's pushed
predicate on 2026-12-31:

| level | `predicate=` of the `DataSourceExec` |
|---|---|
| `lv0` (direct) | `id@0 % 3 = 0` |
| `lv1` | `id@0 % 3 = 0 AND id@0 % 3 = 0` |
| `lv2` | three copies |
| `lv3` | four copies |

**The counts of the sources.** The #1741 review, 480 statements (24 bodies × 10 consumers × Iceberg and Parquet), view
against view of a view: 157 of 480 differ at 16 partitions and 165 at 1, base and head alike, with 0 answers moved; of
its two kinds, 145 are these predicate copies and 12 (16 partitions) or 20 (1) are limit seals whose wrapper moves
inside the seal. RO4, 390 statements: 96 differ on both wheels (40 nested limit seals, 31 predicate copies, 14 seal
and wrapper changes, 6 sort placements, 5 nested-loop build sides). The #1737 review, 476 plans: 171 on its head
against 60 on its base, and 18 of 476 differ between the third and fourth pass on the head.

**Costs, by the #1741 review (within one worker):** a third-level view with 4 predicate copies against a view with 2,
1.200 (base) and 1.174 (head) at 16 processors. **By the #1737 review:** `right_view` over `right_direct` (6,000 ids,
`a.id < b.id AND b.id <= a.id + 2`) 2.837 on its base and 2.914 on its head, where the reader's pass swaps the join
into LEFT inside the view.

On `staging` `b305724ef` the test
`a_view_of_a_view_copies_a_predicate_or_seals_the_reader_s_wrapper_and_moves_no_answer`
(`crates/repark-core/src/session/tests/view_scan.rs:383`) pins the two kinds as today's behaviour: each level reads
the predicate once more than the level before, a limit body's wrapper sits above the seal at the first level, and no
answer moves. The #1741 review's F7 was about the test beside it, now
`a_view_of_a_view_over_an_iceberg_table_hands_over_the_plan_a_view_hands_its_reader` (line 283), which compares what
`provider.scan()` hands over with no statement above the view and cannot fail on these kinds.

## Repair

Make the reader's plan a fixed point: no change between levels for either kind, so the pinning test above changes
with the repair; time the costs above again.

Up: [map.md](map.md).
