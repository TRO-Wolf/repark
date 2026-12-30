# ICEBERG-LIMIT-GATE-DELETED-ROWS-1 — a first file with many deleted rows opens the limit gate at once

**Rating: proposed S3 (the reviewer's; not yet rated by the owner).** A cost, not a wrong answer: a small
`LIMIT` over a table whose first data file has 65,536 or more rows removed by position deletes or a deletion
vector opens every partition's first file, where one file was enough after #1711. Every answer is right.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1718, which introduced it. **Measured:** 2026-12-25 by that review on the hosted CI wheels and on the release
wheels that GitHub built for `staging` and for #1718, 16 processors. Raw outputs are outside the tree, in the
orchestrator's plan folder (`review/1718-0a23de677.md`, sections 2 and 6).

**Status:** open, queued with the next Iceberg unit. It did not hold the merge of #1718: the head is faster than
the state before #1711 in every cell of the table below. The same threshold has a second cost, which is slower
than before #1711; the section before the repair says what.

## Finding

#1711 lets one partition lead a small limit, and the others wait until the lead has looked at enough rows without
filling it. #1718 counts rows removed by deletes as rows looked at, so that a lead that passes many deleted rows
does not hold the others back. The reader adds a file's removed rows when the file opens, all at once, and not as
the decoder passes them. A first file with at least `max(1,048,576 / limit, 65,536)` removed rows therefore opens
the gate before its first batch, for every limit of 16 or more.

The review's table: four files of 200,000 rows, every second row deleted merge-on-read, format versions 2
(position deletes) and 3 (deletion vectors); 24 pairs of 20 runs.

| `SELECT id, s … LIMIT n` | files, after #1711 → #1718 | megabytes | processor time, ms | wall time | wall time against before #1711 |
|---|---|---|---|---:|---:|
| v2 `LIMIT 10` | 1 → 1 | 0.75 → 0.75 | 18.20 → 17.99 | 0.981 | 0.775 |
| v2 `LIMIT 20` | 1 → 4 | 0.75 → 1.37 | 18.43 → 41.21 | 1.035 | 0.815 |
| v2 `LIMIT 100` | 1 → 4 | 0.75 → 1.37 | 18.14 → 41.12 | 1.024 | 0.818 |
| v3 `LIMIT 10` | 1 → 1 | 0.58 → 0.58 | 12.40 → 13.65 | 1.057 | 0.694 |
| v3 `LIMIT 20` | 1 → 4 | 0.58 → 0.72 | 12.54 → 19.76 | 1.009 | 0.672 |
| v3 `LIMIT 100` | 1 → 4 | 0.58 → 0.73 | 12.62 → 19.95 | 1.000 | 0.673 |

A data file of a few million rows reaches 65,536 removed rows with a few per cent deleted, so on such tables the
win of one file for a small limit is lost for limits of 16 and more. On an object store each further file is at
least one more request; that was not measured.

## The other edge of the same threshold

The gate's threshold grows as the limit shrinks, so a small limit that cannot be filled keeps the other partitions
waiting. The same review measured it (its finding F6): `SELECT … WHERE l_quantity = 7.5 LIMIT 1`, which no row
matches, on 16 processors runs at 1.203 of its time before #1711 (66.47 to 80.63 ms, 23 of 24 pairs slower) and at
1.012 of its time after #1711. The lane of #1718 disclosed it as a choice: a `LIMIT 1` to `LIMIT 15` that cannot
be filled waits up to a row group. Of the statements the review timed against the state before #1711 (the ten of
the card of 24 December, the table above and this one), it is the only one above 1.05.

## Repair

For the second cost: a bound on how long a lead that returns no row may hold the others; not designed.

Count removed rows as the decoder passes them, not when the file opens. The test
`a_lead_that_passes_many_deleted_rows_lets_the_other_partition_read` (its lead passes 70,000 deleted rows before
its first live row) must stay green; the review's four cells above must open one file again.

Up: [map.md](map.md).
