# v1.5.10 release notes (2026-12-07)

v1.5.10 is cut on the owner's word of 2026-12-07 ("Go with recommendations on all", where one recommendation was to
cut it). It ships one change to the product: the refusal that stops a `DELETE` on the Spark door from emptying a
table. The label ICE-V2-FLAT-AWS-LABEL-1 is not part of this release, and no AWS run is part of the cut.

Every change on `origin/main` after the `v1.5.9` tag (`6379d8b97`), through `51791233d`: 12 commits, one of them a
fix. The card holds the measured cells.

## Data-safety fix

- **A `DELETE` or `UPDATE` whose subquery reuses the target's name is refused before any write
  (DML-SUBQUERY-ALIAS-SHADOW-1, S0, #1498).** The defect is in v1.5.8 and v1.5.9. Input:
  `DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)`. Spark
  4.1.2 binds `ice.ns.t.k` to the target and deletes the matching rows. RePark rewrote the full target name to the
  bare name `t`, the subquery's alias took that name, the correlation was gone, and `EXISTS` deleted every row
  (`NOT EXISTS` deleted none). The same happened when a struct or map column of the subquery's relation was named
  like the target, and when the subquery reused the target's own alias, where Spark refuses with
  `UNRESOLVED_COLUMN`. v1.5.10 declines the rewrite in these shapes. The statement then meets the refusal RePark
  already raises for a subquery it cannot plan in a `DELETE` or `UPDATE`, and the table is untouched. A declined
  `SET` value meets the existing `SET column = (SELECT ...)` refusal.
- Measured on Spark 4.1.2 with Iceberg 1.11.0, both write modes, every changed table read back on Spark. Of the
  builder's 680 cells, 32 with wrong rows and 21 that answered where Spark refuses are now refused. Of the first
  verifier's 377 cells, 108 that were wrong on v1.5.9's product are now refused. The second verifier's 216 cells
  found no cell that moved toward a wrong answer.

## Refusals that are new and are not Spark's

A refusal where Spark answers is the safe direction; each is a card line.

- Statements that were equal to Spark and are refused now: the `IN` forms whose answer was equal by coincidence of
  the key (`... WHERE k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k ...)`), a back-quoted alias in
  another letter case, and a subquery that legitimately reads a column named like the target or its alias. The
  builder's grid holds 16 such cells, the first verifier's 21 and the second verifier's 19; the card lists
  them.

## Still open in v1.5.10

- **A nested column of the target can still be captured (DML-NESTED-TARGET-PATH-CAPTURE-1; the owner rated it S1,
  not label-blocking, on 2026-12-07).** When the target has a struct column and a subquery alias repeats that
  column's name, `ice.ns.t.st.x` is captured and `EXISTS` empties the table. The map spelling `ice.ns.t.m['x']`
  behaves the same. It needs a nested column in the target. The same in v1.5.9.
- **A correlated `NOT IN` with a `NULL` key keeps a row Spark deletes (DML-CORRELATED-NOT-IN-NULL-KEY-1, S1).** The
  same in v1.5.9.
- **An aliased target named in full outside a subquery writes where Spark refuses
  (DML-ALIASED-TARGET-FULL-NAME-1, S2).** The same in v1.5.9.

All three are in [cards-2026-11-30](cards-2026-11-30/map.md).

## No product change

Three test and layout commits (#1491 moves `repark-spark`'s in-source test tree to `tests/unit`; #1493 and #1495
move test inputs out of the records), seven records and documentation commits (#1489, #1490, #1492, #1494, #1496,
#1497, #1499) and one CI commit (#1500: cache keys, faster repository guards, and the accidental `.ivy2/` jars
untracked).

## Known issues carried to the next release

The open items in STATUS.md's "Known correctness issues", as the [v1.5.9 notes](v1-5-9-release-notes-2026-12-06.md)
list them, with these changes:

- DML-SUBQUERY-ALIAS-SHADOW-1 is refused from this release.
- The three cards under "Still open in v1.5.10".
