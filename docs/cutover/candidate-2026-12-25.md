# The fourth candidate for `main`, checked on December 25

The candidate is `staging` at `67aea8425`. It is 24 merges ahead of `main` (`578f39422`): the
sixteen of the [third candidate](candidate-2026-12-24-third.md), which was not promoted, and
eight since. `main` has three commits that it lacks: the merge commits of the two promotions and
the merge of `main` into the second candidate's branch. Each has the tree of a commit the
candidate holds.

[AGENTS.md](../../AGENTS.md#who-decides) lets an agent promote when the candidate checks of
[DEVELOPMENT.md](../../DEVELOPMENT.md#promotion) pass and no regression from the batch is open.
The checks pass. Four regressions from the batch are open: three of speed, two of them the
price of a fix of a wrong value, and one of error text. The release owner gave the word for this
promotion on December 25, with the four named. The word is for this candidate; the rule stands
for the next one. A promotion publishes nothing: no release, no tag and no label change follows
from it.

This record follows the [third record](candidate-2026-12-24-third.md) row by row. The product
code of the candidate is that of `ac6f6498d`, the merge of #1723; the two commits after it,
#1725 and #1727, change documents only. The rows ran on the wheels of `ac6f6498d`.

## What the candidate adds

The sixteen merges that the third record's table names, and eight since:

| Area | Pull requests |
|---|---|
| Wrong values without an error | #1723 gives a sort key that has no `NULLS` clause Spark's placement in a MERGE, an EXPLAIN and a COPY on the Spark door, as the door already did in a query: a MERGE whose source ranks or sorts by a column that holds a NULL stored other rows than Spark. |
| Reads | #1718 counts the rows of ORC and Avro data files for a statement that needs no column (defect 16 of the third record), and wins back what the limit on the Iceberg scan (#1711) cost: a count over a limit is answered without a scan where the statistics are exact, a limit that cannot be filled no longer waits, and each run of a plan has a gate of its own. |
| Tests | #1720 keeps a garbage-collector warning out of the stand-in job's notices; it had failed one hosted test shard in 4 of 13 runs. |
| Documents | #1717, the third record. #1722, #1724, #1725 and #1727: the status and the cards of December 24 and 25. |

## What was run

Spark is 4.1.2 with the Iceberg 1.11.0 runtime, run live on the same machine. Unless a row says
otherwise the RePark build is the debug wheel of the `smoke` run on `ac6f6498d` (run
51756308741), SHA-256 `dcacc5a8c511a7c890279316c75996af6eb6bf8763adc539ee26867a8cee566c`. That
wheel keeps Rust's overflow checks; a release build does not. A row that names the release build
of the candidate uses the wheel that GitHub's timing workflow built from `ac6f6498d` (run
51756308758), SHA-256 `1170a89ef9a36a5dc7dbbd4362f0a2cf78f0caf69ab9bc712b27e388e5b3a3a3`.

| Check | Result |
|---|---|
| Hosted checks on the commit | On `ac6f6498d`: `CI` run 51756308728, `smoke` run 51756308741, the spelling check and the timing wheel, green on the first attempt. `CI` ran the whole workspace in eight partitions, 9,538 Rust tests, where the third record counted 9,529: one test is gone and ten are new. #1718 renamed the one, a count over a limited subquery that now folds where it scanned, and added one; #1723 added eight. `Vendored Iceberg` last ran on `8f1736fda`, the merge of #1718 and the only commit since the third candidate that changes the vendored tree: run 51732799945, 6,500 tests, where the third record had 6,484. All passed on the first attempt. The two commits after `ac6f6498d` change documents only; their pushes ran the checks that such a change reaches, green on the first attempt. A pull request into `main` runs every check again on all the merges. |
| A review probe of 278 Iceberg statements and 80 generated ones | All 278 and all 80 answers equal the third candidate's. Against the recording made before the Iceberg code was vendored (#1648), 277 and 68 are equal and the other 13 differ in the snapshots they commit and in nothing else, as in the third record. |
| [Golden metadata](golden-metadata-2026-12-22.md), 67 tables and 1,001 steps | Equal to the committed baseline exactly, and equal to Spark's recording by meaning. |
| Eight writers at once, 79 tables and 1,229 steps | No finding. No summary counter contradicts its manifests. No file is left that no snapshot refers to. Against Spark, by meaning, 24 of 1,218 steps differ, as in the third record: the comparison's output is the same file, byte for byte. All 24 are in the four write-audit-publish tables, in steps where the summary counters of Spark's snapshot contradict its manifests and RePark's do not. Against the third candidate's run 33 of 1,229 steps differ, in the file layout and in the row ids that eight writers take in the order they commit; the third and the second differed in 27 in the same way. |
| The same with a writer forced for every input partition (`datafusion.optimizer.repartition_file_min_size=1`) | No finding, no contradicted counter, no stray file. The file layout differs from the plain run in 212 of 1,229 steps, where the third candidate's forced run differed from its plain run in 214, and in the same groups: the files, the counters and row ids that follow them, the counts that two maintenance procedures answer, the rows shown at 18 places on one branch, and the label of a DELETE. The comparison lists no difference in a ref's row count or content hash. The label is where this run differs from the third candidate's. A DELETE at one step of the tables `par-plain-v2-cow` and `par-plain-v3-cow` is labelled `delete` where the rows to go fill a whole file and `overwrite` where a file is rewritten; Spark rewrites and labels it `overwrite`. In this run the rows filled a whole file of 9,870 rows on both tables; in the third candidate's run on `par-plain-v3-cow` only; in the second candidate's on both. So against Spark, by meaning, 34 of 1,218 steps differ, where the third record had 29 and the second 34: the five more are the five steps that show that snapshot on `par-plain-v2-cow`. No kind of difference is new. Three more forced runs show that the count follows the run and not the wheel: two more on the candidate's wheel and one more on the third candidate's give the same comparison with Spark as this run, byte for byte, 34 steps with that snapshot on both tables. So the third candidate's wheel gives 29 in one run and 34 in the next. In neither run of this candidate does a snapshot labelled `delete` add a data file, of 119 such snapshots in the forced run and 117 in the plain one. Against the third candidate's forced run 43 of 1,229 steps differ, in the layout, in what follows it and in that label. |
| [M0 safety cases](../../python/repark-parity/src/repark_parity/safety/map.md), with the [358 branch scripts](branch-refs-2026-12-22.md) | 923 of 923 give the expected verdict: `MATCH` 593, `IMPROVED` 141, `REPARK_REFUSES` 81, `BOTH_REFUSE` 70, `EXPECTED_OVERFLOW` 38, and no `DIFFERS_FROM_SPARK`. Case by case no verdict changed against the third candidate. |
| [Iceberg parity matrix](../../python/repark-parity/src/repark_parity/icematrix/map.md), 983 cells | 827 equal, 1 different, 16 refused and registered, 139 that Spark cannot answer: 827 of the 844 cells that Spark answers. The one is `V3-RL-REWRITE-MANIFESTS`, the row ids after `rewrite_manifests`. No cell moved against the third candidate, and none against the newest matrix filed in the tree. |
| Cross-engine: Spark writes 15 tables, the candidate and the third candidate's wheel read them, each writes to its own copy, Spark reads both back | 148 read cells are equal on all three, and 75 that Spark does not answer are equal on the two wheels. The wheels differ in none. In one cell both wheels differ from Spark; it is defect 3 below. After the writes Spark reads the two copies alike in all 44 cells. |
| Mixed writers: Spark and RePark take turns on the same tables; two RePark writers and one Spark writer commit to one table; a RePark writer is killed twelve times in the middle of a statement | No difference in any table. All 420 statements of the three writers committed; the table has 421 versions and no leftover file. After the kills all 77 acknowledged statements are present, none is partial and no file is left over, and Spark reads the same 77. No statement is present that its writer had not acknowledged; the third record had two, and showed with repeated runs that this count differs from run to run on one wheel. The repeat with 40 kills was not run again. |
| Upgrade: tables written by the published 1.5.13, read and changed by the candidate, read by Spark before and after | 15 of 15 answers of 1.5.13 equal the candidate's and Spark's. 25 of 25 answers of the candidate equal Spark's, before and after its 18 statements. |
| The 32 native-door commit cells of card NATIVE-DOOR-POST-PUBLISH-1 | The two tests that assert them, `the_commit_table_d2_rows_and_their_controls_hold_on_the_native_door` and `a_native_change_is_reported_as_committed_when_the_name_refresh_fails_after_it`, pass in `CI` run 51756308728. The card stays open, for the reason the first record gives. |
| Tests that depend on timing, added or changed by the merges since the third record | Repeated at the review of each pull request, not again for this record. #1718: its gate, read-counter and small-scan tests, 21 in three test binaries, 200 times each on ext4 and on tmpfs, by its author before the review; no run failed. The logs name the test binaries by checksum, not by commit. One of the eight small-scan tests was changed after the review, because it could not fail: its two partitions now run under one task context. In that form it has run twice, in the hosted runs of the vendored tests on the pull request's head (51730536007) and on the merge (51732799945), and it failed in a hosted run with a planted fault; it was not repeated 200 times. Its reviewer, who builds nothing, drove the same shapes from Python on the head's wheel: one frame collected from eight threads at once on nine tables, two sessions limiting one table, and a count over a limit from eight threads, 200 rounds each, every round exact. #1723 adds a test file that compares recorded answers: its 8 tests passed in each of 20 runs on the head's hosted wheel, installed and distributed as the `smoke` workflow does, and the file ran in its whole hosted shard at the review. #1720 changes how one test reads warnings and adds a test that fails without the change. |
| Every row of a limited answer against the unlimited answer, by a measuring unit that wrote none of these merges | On the candidate's own wheel, both doors, 30 runs a cell on four processors and 10 on 16: the 16,686 cells of the third record's row and 333,720 runs, by a unit that ran that row's kit again and compared it cell by cell with the stored verdicts. As there, the 20 statements that the Spark door refuses by name are left out, and on the native door rows are stored by INSERT only: its MERGE cells fail by name and its CTAS cells are refused. All 128 refusals have the words they had. No window, join, sort, scan, generator, DataFrame API or stored-row cell returned a row that the unlimited statement does not, in any run. The only failing cells are the limited aggregation of defect 15, 15 a door on each processor count, the same 60 as in the third record. No cell moved, none is missing, none is new and none fails in some runs only. Live Spark read back the 880 tables that the stored-row cells left, each equal to RePark's read of the same files. Twenty cells were added for what #1718 changed: a count over a limit with and without a filter and a limit that no row can fill, over position deletes and deletion vectors, format versions 2 and 3, and Parquet, ORC and Avro data files. All 20 equal their unlimited answer and live Spark's, on both doors and both processor counts. Two limits of the check: every Iceberg table in it has deletes, so the count that #1718 answers without a scan is not reached; and it holds no view whose query has a limit, so defect 21 is outside it. |
| Wheels for Linux aarch64, macOS arm64 and Windows x86-64 | Run 51772242324 on `8d8972cc5`, which has the candidate's product code: all three built and passed the import smoke. The macOS arm64 build took 108 minutes, of the 120 the job may take. |
| Release builds, the last promoted commit against the candidate, runs alternating, two rounds | No regression shown on these workloads. The row rests on three legs, each between two builds of one recipe; "What was not checked" says why. Legs 1 and 2 are the third record's and were not run again: together they compare the second candidate, which `main` holds, with the third candidate's product code. **Leg 3** is new: release builds made by GitHub, the third candidate's product code (`0333c31d4`) against this candidate's (`ac6f6498d`), two rounds, the builds taking turns, each timed command alone in the machine's timing slot on 16 processors. The machine was under a load of 19 to 45 from building lanes and measuring units, so the leg is judged by instructions executed, as in the earlier records; the times are given beside them, the unfavourable ones too. Planning of six scan cells: between 23 % fewer instructions and 0.9 % more in a round, with the same answers. By the clock the candidate's median is the higher one in 9 of the 12 cell-rounds, by up to 66 ms on a cell of 170 ms, and the lower one in 3, by up to 72 ms. So each cell was timed again in twelve adjacent rounds with the order changing from round to round: the candidate takes 0.97, 1.01, 0.97, 1.00, 1.00 and 1.01 of the third candidate's time, and is the slower one in 5, 9, 4, 6, 5 and 8 of the twelve. Row-level writes on 15,000,000 rows, each statement changing 300,000 of them: instructions within 0.01 %, in 20.0 and 20.2 seconds. TPC-H at scale 10 on Parquet: 0.14 % more instructions, and 4.4 % more processor seconds and cycles in 2.9 % less wall time for the whole run; the sum of the queries' best times is equal, 23.15 seconds. By its best time a query is more than 5 % slower in eight cases, query 6 by 17 %, and more than 5 % faster in seven. So the 22 queries were timed again, the two builds taking turns query by query, five pairs a query: at the geometric mean the candidate takes 0.97 of the time and 0.99 of the processor seconds, the sum of the queries' median times is 1.8 % lower, and the candidate is slower in 54 of 110 pairs. Query 6 is at 0.63 there and query 11 at 1.55, each with pairs on both sides of 1. On Iceberg tables: instructions within 0.01 %, with the sum of best times 6.4 % lower, 25.63 and 23.99 seconds; by its best time one query is more than 5 % slower, query 3 by 7 %, and twelve are more than 5 % faster. |

## What differs from Spark and stays

- The matrix cells counted above: 1 different, 16 refused.
- The steps with eight writers that differ from Spark's recording: those where the difference
  is in Spark's counters, and in the forced run the label of the DELETE that removes a whole
  file.
- The Spark door. A replay of the scoreboard corpus on the candidate's own wheel, run twice with
  no cell differing between the runs, has 9,835 of 16,645 cells equal, as the third record's
  replay had. In 594 RePark answers another value. No cell moved against the third candidate's
  replay: none onto Spark's answer, none off it, none to another unlike answer. The scoreboard
  is not filed in the repository.

## Open defects

The third record lists seventeen. On this candidate, with the numbers of that record:

1. **A DATE joined with a TIMESTAMP inside a nested type:** open. On the release build of the
   candidate `DATE '9999-12-31'` still becomes `1816-03-29 05:56:08` inside an array and a
   struct through `coalesce`, and inside a map through `CASE` and `UNION ALL`; `coalesce` and
   `if` over two maps are refused. Its repair, #1716, is open and not in this candidate.
2. **A decimal stored into a DOUBLE column:** open. On the same build a cast of the decimal
   literal `-1.2499996875000783` to DOUBLE gives `-1.2499996875000785`, and a cast of the same
   text gives `-1.2499996875000783`.
3. **Version 1 tables that Spark created: open.** The cross-engine check shows it again, in one
   cell.
4. **A table that Spark partitioned by two `DECIMAL(9,2)` columns:** closed in the second
   candidate.
5. **`format_string('%s', x)` and `printf` of a NULL BOOLEAN print `false`:** open, measured
   again on the release build.
6. **Planning time of an integer sum doubles with every term:** open. On the release build a
   sum of 10 terms over three rows takes 0.25 seconds, of 12 terms 0.98 and of 14 terms 3.94.
7. **Glue and S3 Tables: a write prepared on a table that another session dropped and created
   again:** not measured again.
8. **A local INSERT whose table is dropped under it:** not measured again.
9. **A process that exits while a cancelled statement still has a writer running:** not
   measured again.
10. **A statement that keeps many S3 files open does not end:** closed by #1688, as the third
    record measured. Not measured again, and not measured on AWS.
11. **A local `CREATE TABLE` that races a drop and a create of the same name:** closed by #1693.
12. **A `DELETE` whose condition folds to false through `NOT IN` with a NULL commits an empty
    snapshot: open.** Measured again on the release build: `DELETE FROM t WHERE i NOT IN (1, NULL)`
    leaves the three rows and commits a second snapshot. Card
    [DELETE-NOT-IN-NULL-EMPTY-COMMIT-1](../../task/roadmap/mid-term/cards-2026-12-24/delete-not-in-null-empty-commit-1-card-2026-12-24.md).
13. **The hash join's dynamic filter dropped NULL keys: closed** by #1714.
14. **A window value under a `LIMIT` without `ORDER BY` lost rows of its frame: closed** by
    #1715.
15. **`GROUP BY ... ORDER BY min(x) ... LIMIT n` drops groups whose minimum or maximum is NULL:
    open.** The limited-answer check has its 60 cells again, 15 a door on each processor count, wrong in every
    run. The repair is in #1705, which is open and not in this candidate. A session
    avoids it with `SET datafusion.optimizer.enable_topk_aggregation = false`.
16. **A read of an Iceberg table's ORC or Avro files that needs no column fails: closed** by
    #1718. At its review, against live Spark, the base failed 690 of 4,464 statements on the
    Spark door and 105 of 1,080 on the native door over ORC and Avro files, and the head none.
17. **A window aggregate over a RANGE frame that lies wholly before or wholly after the current
    row keeps rows of earlier frames: open.** Its repair, #1719, is in its third round of review
    and not in this candidate.

Measured on December 24 and 25, after the third record's checks. Each is older than the batch:
it is in the published 1.5.13, and none is a regression. The
[cards of December 25](../../task/roadmap/mid-term/cards-2026-12-25/map.md) hold the
measurements and name the wheel each ran on.

18. **A MERGE evaluates the query in its `USING` clause once for each of its passes, up to
    five times: open.** Where a later evaluation returns other rows, the statement stores a row
    whose key is already in the target, or loses updates and deletes. A `LIMIT` without
    `ORDER BY` on more than one processor is such a source; so is a Postgres table that another
    connection writes to during the MERGE (right in 0 of 10 runs) and a folder that gains
    files. A plain Iceberg table as the source is right. The repair, #1726, is in review and not
    in this candidate. Card MERGE-SOURCE-READ-TWICE-1.
19. **A MERGE whose source ranks or sorts by a column that holds a NULL stored other rows than
    Spark: closed** by #1723, which is in this candidate. Card MERGE-SOURCE-NULL-ORDER-1.
20. **A MERGE, an UPDATE or DELETE with a predicate, an EXPLAIN and an expression given as text
    do not get the rewrites the Spark door gives a query: open.** Of 1,606 cells measured on
    the candidate's product code, 348 are wrong on those roads and right on a query: 18 store
    other rows than Spark, 242 fail where Spark answers, and 88 answer where Spark refuses. Card
    MERGE-SKIPS-SPARK-REWRITES-1.
21. **A temporary view made by `CREATE TEMP VIEW … AS` whose query holds a `LIMIT` gives the
    statement that reads it more rows than its limit: open,** wherever more than one partition
    is read below the limit. An `INSERT … SELECT`, a CTAS with an `ORDER BY`, `insertInto` and
    a MERGE from the view store them. Card TEMP-VIEW-LIMIT-LOST-1.
22. **A timestamp column without a zone, in seconds or milliseconds, is read as UTC when it is
    cast to TIMESTAMP: open.** Spark reads it in the session zone, and an INSERT stores the
    other instant. Card NTZ-COARSE-UNIT-CAST-UTC-1.
23. **A moving window frame keeps the residue of a value that has left it: open.** After an
    extreme value, a NaN or an infinity, a moving `sum`, `avg`, standard deviation or regression
    over floats is wrong on every later row. Cards WINDOW-MOVING-FRAME-STATE-1,
    WINDOW-FRAME-NAN-SLIDING-1 and WINDOW-FRAME-OTHER-CAUSES-1.
24. **A RANGE frame bound of a day counts 24 hours where Spark counts a calendar day: open.**
    Card WINDOW-RANGE-DAY-BOUND-ZONE-1.
25. **A join whose condition holds `IN (SELECT … LIMIT n)` loses its rows in some runs:
    open.** `a JOIN b ON a.id = b.id AND b.id IN (SELECT id FROM t LIMIT 15)` over a table of
    16 files counts 15 rows in 9 of 10 runs and none in one on the candidate's wheel, 15 in
    2 of 10 and none in 8 on the published 1.5.13, and 15 in 10 of 10 on Spark. The same
    subquery in a WHERE clause is right in every run. Found by the review of #1726, where a
    MERGE from such a join stored nothing in 20 of 20 runs. No card yet.
26. **`localtimestamp()` gives one value for each partition where Spark gives one for a
    statement: open.** 16 values in one statement over 16 files, in 10 of 10 statements on
    the candidate's wheel and on the published 1.5.13; `now()` and `current_timestamp()`
    give one. Found by the review of #1726, which measured Spark's one value in a MERGE.
    No card yet.

Defects 25 and 26 were measured for this record, on the candidate's wheel, the published
1.5.13 and Spark, ten runs each. The cards of
[December 24](../../task/roadmap/mid-term/cards-2026-12-24/map.md) and of December 25 hold
more with a lower rating, among them the settings that give wrong rows when a
session sets them. A `RESET` of one of the planner settings that RePark turns off, by its name,
still returns DataFusion's default and with it the wrong values of 13 and 14 (card
NAN-MINMAX-RESET-1).

Regressions from this batch. There are four; no answer and no stored row changes with any of
them:

- **#1715 gives up the limited sort below a window**, which is how it closes defect 14. The
  third record measured it on release builds made by GitHub: a moving sum of three rows under
  `LIMIT 20` over the 60 million rows of `lineitem` takes 0.67 to 0.72 seconds and 4.2 to 4.7
  GiB where it took 0.12 to 0.13 seconds and 1.3 to 1.4 GiB. Not measured again. Neither cure
  that the third record names is safe: the first it had measured itself, and the second
  setting was swept on December 25 and answers a window over a window wrongly. A rule of
  RePark's own is designed and briefed, and not built.
- **#1714 gives up the pruning of Parquet files by join keys**, which is how it closes defect
  13. The third record measured it: a join of a 60-million-row file that lies in the order of
  its join key to a thousand neighbouring keys reads 232 MB where it read 3.9 MB and takes 0.19
  to 0.28 seconds where it took 0.05 to 0.06; TPC-H at scale 10 takes the same time. Not
  measured again. The narrower cure that the third record names would be wrong for `NOT IN`, as
  measured on December 25; a wider gate is designed and briefed, and not built.
- **#1711 left ten of 78 limited statements slower, and #1718 wins them back.** At the review
  of #1718, on release builds made by GitHub, each of the ten is at or under 1.05 times its time
  before #1711. The same review measured one statement more that stays slower than before
  #1711: a `LIMIT 1` that no row can fill takes 1.2 times as long on 16 processors, 80.6 ms for
  66.5 ms by the medians of 24 pairs. Card
  [ICEBERG-SCAN-LIMIT-FOLLOW-UPS-1](../../task/roadmap/mid-term/cards-2026-12-24/iceberg-scan-limit-follow-ups-1-card-2026-12-24.md).
- **#1723 changed the text of 16 error messages.** The Spark door writes Spark's NULL placement
  into the parsed statement, and since #1723 it does so before a MERGE, an EXPLAIN and a COPY
  are judged. 12 of the 16 messages now quote the user's statement with a `NULLS FIRST` or
  `NULLS LAST` that the user did not write; among them is the DEFAULT error of
  `ALTER TABLE … ADD COLUMN`, which quoted the user's own text before, as Spark's does. Three
  show a plan's display name, where the candidate now agrees with Spark, and one is a position
  inside generated text. No statement is newly refused or newly answered. The repair takes the
  placement from a session setting in place of the rewrite; a unit that built nothing measured
  it on December 25, and its build is ordered. Card
  [MERGE-SOURCE-NULL-ORDER-1](../../task/roadmap/mid-term/cards-2026-12-25/merge-source-null-order-1-card-2026-12-25.md).

One more cost was measured at the review of #1718. It is named here and not counted as a
regression, because each of its statements is still faster than on `main`: on a table whose
first data file has 65,536 or more deleted rows, `LIMIT 20` and `LIMIT 100` open four files for
one, at up to 2.24 times the processor time they took after #1711, with the wall time within
4 %. Card
[ICEBERG-LIMIT-GATE-DELETED-ROWS-1](../../task/roadmap/mid-term/cards-2026-12-25/iceberg-limit-gate-deleted-rows-1-card-2026-12-25.md).

The costs that the third record names for #1704, #1688 and #1696 were not measured again.

## What was not checked

- Anything on AWS. No code of the 24 merges has run against Glue or S3 Tables, because the
  acceptance workflow runs only from `main`. That includes the seven cells of the stand-in
  assumptions leg, of which #1713 adds four, and the requests and bytes that #1711 and #1718
  save or cost on an object store.
- A release build of the last promoted commit by the recipe of GitHub's timing workflow, and a
  local release build of the candidate. Both build slots of the measuring machine were taken by
  lanes. The timing row therefore rests on three legs, each between two builds of one recipe:
  the two of the third record, which were not run again, and a new one between the third
  candidate and this one. No pair of builds spans the whole batch.
- Run times on a quiet machine. Every timing ran beside building lanes and measuring units, under a
  load of 19 to 45.
- A release build on anything but the timing row and defects 1, 2, 5, 6 and 12.
- The regressions of #1714 and #1715 and the costs of #1704, #1688 and #1696 were not timed
  again; their figures are the third record's.
- Tests that depend on timing were not repeated for this record. The repeats are those of each
  pull request's review, on a build of its head. One test of #1718 was changed after its
  repeats and has run twice since, in hosted runs.
- The repeat of the kill scenario with 40 kills. The third record ran it to show that the
  count of statements that are present without an acknowledgement differs from run to run;
  this run has none.
- The limited-answer check reaches neither defect 21 nor the count that #1718 answers
  without a scan: it holds no view whose query has a limit, and every Iceberg table in it
  has deletes. For that count the evidence is the tests of #1718 in `CI` and its review.
- The wheels for the three other platforms were built from `8d8972cc5`, one documents-only
  commit before the candidate.
- Defects 7, 8 and 9, and defect 10 on the S3 stand-in.
- The CTAS probe and the system-call counts of small statements that the first record has.
- The workload replay, the exposure check and every other measure in STATUS.md that this record
  does not name.

## The promotion

The checks above pass by the terms of [DEVELOPMENT.md](../../DEVELOPMENT.md#promotion): every
row of the third record ran again on the candidate's wheels or is named under "What was not
checked", no test fails, no count of equal cells falls and no new difference from Spark
appears. One count is higher than in the third record, the 34 steps of the forced-writer row
where it had 29. It is the label of one snapshot, which the second record has on both tables
too, and the third candidate's wheel gives 34 in a second run.

Four regressions from the batch are open, so by [AGENTS.md](../../AGENTS.md#who-decides) the
promotion is not an agent's to decide. The release owner decided it on December 25, with the
four named: this candidate is promoted. The rule is not changed by that.

What `main` gains: the end of wrong values that it still gives without an error (defects 13,
14, 16 and 19, the nine causes of wrong dates of #1701 and the `LIKE` of #1703), the statement
on S3 that did not end (defect 10), the deadlock of #1704, and the first run of all this code
against Glue and S3 Tables. What it pays: the four regressions above. What it does not gain:
the repairs that are still open, #1705, #1716, #1719 and #1726, and the defects 18 and 20 to 26,
which the published 1.5.13 has and the candidate neither brings nor cures.

The candidate goes by a pull request from a branch that is this record's commit plus a merge of
`main`, merged with a merge commit. The acceptance set of
[the AWS runbook](../tier2-aws.md#10-the-acceptance-set-after-a-promotion) follows on the new
`main`, one run at a time and each once, with the stand-in assumptions leg once. A later record
says how both went.
