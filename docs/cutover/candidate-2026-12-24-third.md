# The third candidate for `main`, checked on December 24

The candidate is `staging` at `416f7a286`. It is 16 merges ahead of `main` (`578f39422`). `main`
has three commits that it lacks: the merge commits of the two promotions and the merge of `main`
into the second candidate's branch. Each has the tree of a commit the candidate holds.

The release owner set the order on December 24: the acceptance runs on the second candidate,
then the `LIMIT` repair (#1711), then these checks, then the promotion and the acceptance set on
the new `main`. [AGENTS.md](../../AGENTS.md#who-decides) lets an agent promote when the
candidate checks of [DEVELOPMENT.md](../../DEVELOPMENT.md#promotion) pass and no regression from
the batch is open. The checks pass. Three regressions of speed from the batch are open, so the
promotion waits for the release owner's word; [the last section](#the-promotion) says why. A
promotion publishes nothing: no release, no tag and no label change follows from it.

This record follows the [second record](candidate-2026-12-24.md) row by row. The product code of
the candidate is that of `0333c31d4`, the merge of #1711; the one commit after it, #1713, changes
tests, twelve lines of the parity matrix's own harness, two documents and the display name of one
workflow job. Rows that ran on the wheel of
`0333c31d4` say so; it is the wheel of that commit's own `smoke` run, SHA-256
`0b1fb3fc9ace5a2ef57ef0a62460da45e9e93ef862f5c5bff14b8047beb879c5`.

## What the candidate adds

| Area | Pull requests |
|---|---|
| Wrong values without an error | #1714 keeps the hash join's dynamic filter off: over Parquet files it dropped NULL keys of `INTERSECT`, `EXCEPT` and null-safe joins. #1715 keeps a limit above a window: pushed below it, a window value under a `LIMIT` without `ORDER BY` lost rows of its frame. #1701 gives Spark's values for nine causes of wrong dates on the Spark door. #1703 answers a `LIKE` whose prefix holds a backslash with Spark's rows on an Iceberg table. |
| Engine | #1704 ends a deadlock of two spilling inputs of one repartition, which hung a test shard. |
| Glue, S3 Tables and S3 | #1688 builds every S3 client in one place with one credential chain, and holds a permit for one request and not for as long as a file is open (defect 10 of the second record). |
| Local catalog | #1693 leaves no file after a write the catalog refuses for certain, and answers a create that races a drop. |
| Reads | #1696 reports what the Iceberg scan did, applies exact filters once in the reader and gives every partition an equal run of row groups. #1711 hands a limit to the scan as a cap on each partition. |
| Where the code lives | #1695 moves the write logic that needs no DataFusion into `repark-iceberg-write` and `repark-iceberg-txn`. #1706 moves the catalog code that needs no engine into the vendored Iceberg crates. |
| Tests | #1713 adds four live cells to the stand-in assumptions leg and repairs its session. |
| CI | #1710 and #1712 build a release wheel for timing on GitHub's runners. |
| Documents | #1699 and #1709. |

## What was run

Spark is 4.1.2 with the Iceberg 1.11.0 runtime, run live on the same machine. Unless a row says
otherwise the RePark build is the debug wheel of the candidate's own `smoke` run, SHA-256
`644434e81f463366dbbbb00188f14c42770a314e3cf816994bcedacfab66a2f3`. That wheel keeps Rust's
overflow checks; a release build does not. A row that names the release build of the candidate
uses the wheel that GitHub's timing workflow built from `0333c31d4` (run 51651369705), SHA-256
`219fa51a8a3fc8a0d71aaee6ae004f22c92a2ea6613ca3eba9ff877a55d206f8`.

| Check | Result |
|---|---|
| Hosted checks on the commit | `CI` run 51654097976, `smoke` run 51654097993 and the spelling check: green on the first attempt. Since #1685 a push runs the tests that its change can reach, and this commit changes tests, the matrix harness, two documents and one line of a workflow. No Rust source file differs from `0333c31d4`, on which `CI` run 51651369723 ran the whole workspace, 9,529 Rust tests, and `Vendored Iceberg` run 51651369717 ran 6,484; all passed on the first attempt. The second record counted 9,570 in the workspace: 69 of those tests are gone and 28 are new. Of the 69, 68 moved with the catalog code into the vendored crates (#1706) and pass there, and one, that S3 goes through OpenDAL, became a test of the new storage crate that S3 goes through `object_store` (#1688). The vendored job ran 6,505 for the second promotion: 226 are gone and 205 are new. The OpenDAL storage crate left with its tests, and [the inventory of #1688](../design/one-storage-layer-2026-12-23.md#7-what-left) names for each group what covers it now. For the 97 tests about the Azure, GCS and OSS backends, 80 in their own modules and 17 elsewhere in the crate, it names nothing, because RePark never built them; the tests of OpenDAL's operator cache have no counterpart either. A pull request into `main` runs every check again on all sixteen merges. |
| A review probe of 278 Iceberg statements and 80 generated ones | All 278 and all 80 answers equal the second candidate's. Against the recording made before the Iceberg code was vendored (#1648), 277 and 68 are equal and the other 13 differ in the snapshots they commit and in nothing else, as in the second record. |
| [Golden metadata](golden-metadata-2026-12-22.md), 67 tables and 1,001 steps | Equal to the committed baseline exactly, and equal to Spark's recording by meaning. |
| Eight writers at once, 79 tables and 1,229 steps | No finding. No summary counter contradicts its manifests. No file is left that no snapshot refers to. Against Spark, by meaning, 24 of 1,218 steps differ, as in the second record. All 24 are in the four write-audit-publish tables, in steps where the summary counters of Spark's snapshot contradict its manifests and RePark's do not. No kind of difference is new. Against the second candidate's run 27 of 1,229 steps differ, in the file layout and in the row ids that eight writers take in the order they commit; the wheel of #1711's head, which has the same product code, differs from this one in 25 steps in the same way. |
| The same with a writer forced for every input partition (`datafusion.optimizer.repartition_file_min_size=1`) | No finding, no contradicted counter, no stray file. The file layout differs from the plain run. With it differ the label of one DELETE, which five steps show (`delete` where the rows to go fill a whole file, `overwrite` where a file is rewritten), and, on six format-version-3 tables, which ids of a commit's range its new rows take, in 22 of 1,474 refs. At two of those refs, both on `refs-plain-v3-cow`, the rows shown differ by those ids and by their order; the second record had no such table among its seven. Row counts, content hashes and the row-lineage checks are equal in every ref. Against the second candidate's forced run 79 of 1,229 steps differ, in the same ways: the DELETE whose label differs there is on another table, where it removed a whole file of 9,870 rows in that run and rewrote a file of 11,870 in this one. In neither run does a snapshot labelled `delete` add a data file. Against Spark, by meaning, 29 of 1,218 steps differ, where the second candidate had 34. |
| [M0 safety cases](../../python/repark-parity/src/repark_parity/safety/map.md), with the [358 branch scripts](branch-refs-2026-12-22.md) | 923 of 923 give the expected verdict: `MATCH` 593, `IMPROVED` 141, `REPARK_REFUSES` 81, `BOTH_REFUSE` 70, `EXPECTED_OVERFLOW` 38, and no `DIFFERS_FROM_SPARK`. Case by case no verdict changed against the second candidate. |
| [Iceberg parity matrix](../../python/repark-parity/src/repark_parity/icematrix/map.md), 983 cells | 827 equal, 1 different, 16 refused and registered, 139 that Spark cannot answer: 827 of the 844 cells that Spark answers. The one is `V3-RL-REWRITE-MANIFESTS`, the row ids after `rewrite_manifests`. No cell moved against the second candidate. |
| Cross-engine: Spark writes 15 tables, the candidate and the second candidate's wheel read them, each writes to its own copy, Spark reads both back | On the wheel of `0333c31d4`. 148 read cells are equal on all three, and 75 that Spark does not answer are equal on the two wheels. The wheels differ in none. In one cell both wheels differ from Spark; it is defect 3 below. After the writes Spark reads the two copies alike in all 44 cells. The table that Spark partitioned by two `DECIMAL(9,2)` columns, which the first candidate could not read, is equal on both wheels. |
| Mixed writers: Spark and RePark take turns on the same tables; two RePark writers and one Spark writer commit to one table; a RePark writer is killed twelve times in the middle of a statement | On the wheel of `0333c31d4`. No difference in any table. All 420 statements of the three writers committed; the table has 421 versions and no leftover file. After the kills all 80 acknowledged statements are present, none is partial and no file is left over. Two more statements are present whole though the writer was killed before it acknowledged them. The second record had none of those. Repeated with 40 kills twice on each wheel, such statements number 3 and 1 on the candidate and 4 and 3 on the second candidate's wheel, with no partial statement and no leftover file in any run. The count differs from run to run on both wheels, which shows no difference between them. |
| Upgrade: tables written by the published 1.5.13, read and changed by the candidate, read by Spark before and after | On the wheel of `0333c31d4`. 15 of 15 answers of 1.5.13 equal the candidate's and Spark's. 25 of 25 answers of the candidate equal Spark's, before and after its 18 statements. |
| The 32 native-door commit cells of card NATIVE-DOOR-POST-PUBLISH-1 | The two tests that assert them, `the_commit_table_d2_rows_and_their_controls_hold_on_the_native_door` and `a_native_change_is_reported_as_committed_when_the_name_refresh_fails_after_it`, pass in `CI` run 51651369723. The card stays open, for the reason the first record gives. |
| Tests that depend on timing, added or changed by these merges | Repeated at the review of each pull request on a build of its head, on ext4 and on tmpfs: the two spill tests of #1704 200 times each, and both fail without its fix; the local catalog's tests 200 times (#1688), and the race tests of #1693 four at a time on both; every schedule-dependent test of #1696, 2,520 runs; the two distributed tests of #1711 200 times, and 304 runs of a stress set on each of 1, 2 and 16 processors. No run failed. The tests of #1715 run each statement ten times; on a build without the fix eight of its nine cases fail on four processors and six on all of them, and all nine passed four times in a row on a build with it. |
| Every row of a limited answer against the unlimited answer, by a measuring unit that wrote none of these merges | On the candidate's own wheel, both doors, 30 runs a cell on four processors and 10 on 16: 16,686 cells and 333,720 runs over windows, aggregates, joins and set operations, sorts, scans of Iceberg tables with position deletes and with deletion vectors, generators, the DataFrame API and rows stored by INSERT, CTAS and MERGE (on the native door by INSERT only: its MERGE cells fail by name and its CTAS cells are refused). The 20 statements that the Spark door refuses by name are left out. No window, join, sort, scan, generator or stored-row cell returned a row that the unlimited statement does not. The only failing cells are the limited aggregation of defect 15, 15 a door on each processor count. The controls fail on the published 1.5.13: the window statements of defect 14 in 9 to 14 of 30 runs, and the rows stored from them in all nine cells. |
| Wheels for Linux aarch64, macOS arm64 and Windows x86-64 | Run 51652582585 on `0333c31d4`: all three built and passed the import smoke. The macOS arm64 build took 88 minutes. |
| Release builds, the last promoted commit against the candidate, runs alternating, two rounds | No regression shown on these workloads, in two legs, each between two builds of one recipe; "What was not checked" says why two. The machine was under load 9 to 46 with two lanes building, so the legs are judged by instructions executed, as in the second record; the times are given beside them, the unfavourable ones too. **Leg 1**, local release builds, the second candidate against `f501cdcc9`, the batch after eight merges: planning of six scan cells within 0.5 %; row-level writes on 15,000,000 rows, each statement changing 300,000 of them, within 0.01 %; TPC-H at scale 10 on Parquet within 0.01 %, with the sum of the queries' best times 2.7 % higher (22.2 and 22.8 seconds; query 9 by 17 %); on Iceberg tables 2.2 % more instructions and 36 % less time, 20.0 seconds for the sum of best times where it was 31.2 (#1696). **Leg 2**, release builds made by GitHub, the product code of `f501cdcc9` against the candidate: planning within 1.1 %; row-level writes within 0.03 %; TPC-H on Parquet 0.25 % more instructions, with the sum of best times 3.0 % lower; on Iceberg tables instructions within 0.01 %, with the sum of best times 21 % higher (21.6 and 26.1 seconds). That last time does not count: a measuring unit ran on the same processors during the leg. So the 22 queries on Iceberg tables were timed again on other processors, the two builds taking turns query by query, five pairs a query: at the geometric mean the candidate takes 0.97 of the time and 1.01 of the processor seconds, the sum of the queries' median times is 0.9 % higher, and the candidate is slower in 48 of 110 pairs. Query 18 scatters most, from 4.5 to 15.7 seconds a sample, and the candidate was slower in 4 of its 5 pairs. It ran in 24 more pairs, both builds reading one set of tables: on the tables the other build wrote the candidate takes 0.97 of the time and is slower in 5 of 12 pairs; on the tables it wrote itself, 1.06 and 7 of 12. In the two sets the three largest tables have the same number of files, and those of `lineitem` the same sizes. Over all 29 pairs the median ratio is 1.03 in time and 1.05 in processor seconds, in a range of 0.71 to 1.82: no difference is shown, and none below about a tenth is excluded. The answers of the planning cells, the counts and sums after the writes and the row counts of all 22 queries are equal on all four builds in every round. |

## What differs from Spark and stays

- The matrix cells counted above: 1 different, 16 refused.
- The steps with eight writers that differ from Spark's recording, where the difference is in
  Spark's counters.
- The Spark door. A replay of the scoreboard corpus on the candidate's own wheel, run twice with
  no cell differing between the runs, has 9,835 of 16,645 cells equal, where the second record's
  replay had 9,506. In 594 RePark answers another value, where it was 874. No cell moved against
  the replay on the head of #1701, which was made before #1711, #1714 and #1715 merged. The
  scoreboard is not filed in the repository.

## Open defects

The second record lists eleven. On this candidate:

1. **A DATE joined with a TIMESTAMP inside a nested type:** open. On the release build of the candidate `DATE '9999-12-31'` inside an array, a struct and a map still becomes
   `1816-03-29 05:56:08`.
2. **A decimal stored into a DOUBLE column:** open. On the same build a cast of the decimal literal
   `-1.2499996875000783` to DOUBLE gives `-1.2499996875000785`, and a cast of the same text gives
   `-1.2499996875000783`.
3. **Version 1 tables that Spark created: open.** The cross-engine check shows it again, in one
   cell.
4. **A table that Spark partitioned by two `DECIMAL(9,2)` columns:** closed in the second
   candidate.
5. **`format_string('%s', x)` and `printf` of a NULL BOOLEAN print `false`:** open.
6. **Planning time of an integer sum doubles with every term:** open. 0.3 seconds at 10 terms, 1.3 at 12
   and 5.3 at 14, on the release build.
7. **Glue and S3 Tables: a write prepared on a table that another session dropped and created
   again:** not measured again. Closed in part by #1664, as the second record says.
8. **A local INSERT whose table is dropped under it:** not measured again.
9. **A process that exits while a cancelled statement still has a writer running:** not
   measured again.
10. **A statement that keeps many S3 files open does not end:** closed by #1688. On the S3
    stand-in the INSERT of 200,000 rows into a table partitioned by `bucket(192, id)` ends in 0.1
    seconds on the release build of the candidate, and with 512 buckets in 0.3. On a release build
    of the second candidate it still does not end in 90 seconds. The measuring kit refuses a debug
    build, so the candidate's own wheel was not used. Not measured on AWS.
11. **A local `CREATE TABLE` that races a drop and a create of the same name:** closed by #1693.
    Its tests ran four at a time on ext4 and on tmpfs at its review.

Found on the second candidate after its promotion, and so on `main`:

12. **A `DELETE` whose condition folds to false through `NOT IN` with a NULL commits an empty
    snapshot: open.** `DELETE FROM t WHERE i NOT IN (1, NULL)` matches no row. Spark commits no
    snapshot and RePark commits one; no row differs. The flat matrix on Glue showed it in two
    of 886 cells, and it is the same on a local catalog. #1677 closed 18 differences of this
    kind and opened this one.

Found while this candidate was built. All four are older than the candidate and are in the
published 1.5.13; none is a regression from this batch:

13. **The hash join's dynamic filter dropped NULL keys: closed** by #1714. Card
    [JOIN-FILTER-NULL-KEYS-1](../../task/roadmap/mid-term/cards-2026-12-24/join-filter-null-keys-1-card-2026-12-24.md).
14. **A window value under a `LIMIT` without `ORDER BY` lost rows of its frame: closed** by
    #1715. Card
    [WINDOW-LIMIT-FRAMES-1](../../task/roadmap/mid-term/cards-2026-12-24/window-limit-frames-1-card-2026-12-24.md).
15. **`GROUP BY ... ORDER BY min(x) ... LIMIT n` drops groups whose minimum or maximum is NULL:
    open.** On the candidate's wheel 12 of 19 cells on the Spark door and 3 of 3 on the native door
    answer other rows than Spark. The repair is in #1705, which is not in this candidate. A session avoids it with
    `SET datafusion.optimizer.enable_topk_aggregation = false`. A grouped `min` or `max` over a
    column with NaN can also change from run to run (card NAN-MINMAX-1, part 2); the same pull
    request repairs it.
16. **A read of an Iceberg table's ORC or Avro files that needs no column fails: open.**
    `SELECT count(*)` on such a table with a row-level delete, a count over a limit and
    `SELECT 1` raise an internal error where Spark answers. Card
    [ICEBERG-EMPTY-PROJECTION-ORC-AVRO-1](../../task/roadmap/mid-term/cards-2026-12-24/iceberg-empty-projection-orc-avro-1-card-2026-12-24.md).

Found after the checks of this record had run, by the independent review of #1705 on the
evening of December 24. It is older than the candidate and is in the published 1.5.13; it is
not a regression from this batch:

17. **A window aggregate over a RANGE frame that lies wholly before or wholly after the current
    row keeps rows of earlier frames: open.** After a frame that holds no row, `sum`, `count`,
    `avg` and `min` keep the rows of the last frame that held one, for the rest of the
    partition, and `max` does so on a descending order key. Over the order keys 1, 2, 10, 11, 12, 30, 31 a
    `sum(x) OVER (... RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)` answers 11, 22 and 52 where
    Spark answers 10, 21 and 30. The candidate's wheel, the published 1.5.13 and `main`'s
    product code give the same answers: 12 of 24 cells are wrong on the Spark door and 11 on
    the native door, which refuses the twelfth. On the candidate an INSERT and a CTAS store
    the wrong sums. The release owner rated
    its card S2 on December 15 on a narrower description, one row with a NULL key. Of 66
    planner and execution settings, set to another value one after another in one session,
    none changed the answer. The
    repair is ordered as the next unit of a building seat. Card
    [WINDOW-RANGE-NULL-ROW-1](../../task/roadmap/mid-term/cards-2026-12-15/window-range-null-row-1-card-2026-12-15.md),
    the append of December 24.

A `RESET` of one of the planner settings that RePark turns off, by its name, returns
DataFusion's default and with it the wrong values of 13 and 14 (card NAN-MINMAX-RESET-1, which
the release owner made a unit of its own on November 16).

Regressions from this batch. All three are of speed, measured on release builds made by
GitHub; no answer changes:

- **#1715 gives up the limited sort below a window**, which is how it closes defect 14. A moving
  sum of three rows under `LIMIT 20` over the 60 million rows of `lineitem` takes 0.67 to 0.72
  seconds and 4.2 to 4.7 GiB where it took 0.12 to 0.13 seconds and 1.3 to 1.4 GiB; over the
  15 million rows of `orders` 0.23 to 0.25 seconds where it took 0.10 to 0.12. These are the
  best of three runs in each of three rounds on the release build of the candidate, at a load
  of 7 to 10; an hour earlier, at a load of 21, the same kit gave 0.64 to 1.25 seconds against
  0.14 to 0.20 for the first statement. The measurement at the review, with its output not
  kept, gave 0.53 to 0.57 seconds against 0.13, and 0.22 to 0.24 against 0.10. Only a
  statement whose limit DataFusion pushed below a window pays this. The narrower cure, which
  keeps the limit and turns off only its copy under the repartition, was measured after the
  merge and is not safe: it returned rows whose window value lost rows in 2 of 3,458 cells of
  a sweep, and in about one run of a hundred of a two-file statement made for it. A second
  setting keeps the limit and leaves the window's input as one partition
  (`repartition_windows = false`). It gave no wrong run in 1,100 runs of that statement and
  takes the time the statement took before the guard, 0.12 to 0.14 seconds. It has not been
  swept, and set for a whole session it would take the parallel sort from every window, so it
  needs a rule that applies it to one statement. Part 2 of the card of defect 14 holds the
  measurements.
- **#1714 gives up the pruning of Parquet files by join keys**, which is how it closes defect
  13. A join of a 60-million-row file that lies in the order of its join key to a thousand
  neighbouring keys reads 232 MB where it read 3.9 MB and takes 0.19 to 0.28 seconds where it
  took 0.05 to 0.06 (three rounds on the release build of the candidate, under a load of 16 to
  20). The same join to keys spread over the whole range reads the same bytes and takes the
  same time. TPC-H at scale 10 over Parquet files takes the same time, 19.4 and 19.5 seconds
  for the sum of the best times. Its query 18 reads more: 279 MB with the filter in every
  round, and 376, 501 and 556 MB without it. Query 9 differs by less than its own scatter, and
  the other 20 read the same. Iceberg tables never had this pruning. The narrower
  cure, which keeps the filter for joins that do not match NULL, is part 2 of the card of
  defect 13.
- **#1711 leaves ten of 78 limited statements slower**, measured at its review: by 0.6 to 10.7
  ms by the best of three rounds. 53 are faster, by 4 to 10 times in the examples with a filter
  beside the limit. A count over a limited subquery is no longer answered from statistics: 4.5
  to 5.0 ms became 5.7 to 8.0. Three small statements on a table with position deletes take 1
  to 5 ms more on 16 processors. A limited filter that cannot fill its limit takes 95 ms where
  it took 85, and 5, 24 and 16 ms more round by round. The Iceberg unit that started on
  December 24 has these ten as its second part. Card
  [ICEBERG-SCAN-LIMIT-FOLLOW-UPS-1](../../task/roadmap/mid-term/cards-2026-12-24/iceberg-scan-limit-follow-ups-1-card-2026-12-24.md).

The squash messages of #1711 and #1715 carry earlier figures: 11 to 16 ms for the limit that
cannot be filled, 0.53 seconds against 0.13 for the moving sum, and run counts whose output was
not kept. The figures above are the ones with stored output.

Three more costs were measured at review. They are named here and not counted as regressions:

- **#1704** writes one file for each batch that a repartition spills. A `GROUP BY` over 12
  million rows that spills took 60 to 65 seconds with it and 73 to 80 without, as its pull
  request measured: the statement is faster.
- **#1688** costs about 10,000 instructions more for each S3 request. Against a stand-in that
  answers at once a scan plan over 10,000 manifests is 1.0 to 2.4 % slower. With 20 ms added
  to every request no statement is slower, and an UPDATE and a MERGE are faster. The cost
  shows only where the store answers at once.
- **#1696** leaves a table of 1,000 files costing about 25 % more processor time for a query
  than the same rows in 16 files; the bar of its unit, 1.2 times, held at a load of 24 to 29
  and not at 71 to 77. That compares two layouts on one build. Against a build that partitions
  as its base does, query 6 on the table of 1,000 files is faster on 1, 4 and 16 processors
  ([the scan-scaling document](../perf/iceberg-scan-scaling-2026-12-23.md)).

Costs that the second record names and that were not measured again: an UPDATE that reads every
data file of the table, and the read-back after a local commit.

## What was not checked

- Anything on AWS. No code of the sixteen merges has run against Glue or S3 Tables, because
  the acceptance workflow runs only from `main`. That includes the seven cells of the stand-in
  assumptions leg, of which #1713 adds four, and the requests and bytes that #1711 saves or
  costs on an object store.
- A release build of the last promoted commit by the recipe of GitHub's timing workflow, and a
  local release build of the candidate. That workflow reached `staging` after the second
  promotion, and both build slots of the measuring machine were taken by lanes. The timing row
  therefore has two legs, each between two builds of one recipe; the commit where the legs meet,
  `f501cdcc9`, has the same product code in both. No pair of builds spans the whole batch.
- Run times on a quiet machine. Every timing ran beside two building lanes.
- A release build on anything but the timing row and defects 1, 2, 5, 6 and 10.
- The CTAS probe and the system-call counts of small statements that the first record has.
- The workload replay, the exposure check and every other measure in STATUS.md that this record
  does not name.

## The promotion

Not done, and on this candidate not an agent's to do. The checks above pass: no test fails, no
count of equal cells falls and no new difference from Spark appears. Three regressions from the
batch are open, all of speed, and [AGENTS.md](../../AGENTS.md#who-decides) lets an agent promote
only when none is.

The same section makes a trade of speed for data safety of up to 3 % on a reference workload an
agent's to make, and #1714 and #1715 are such trades. This record does not rest the promotion on
that sentence. On the statements that pay them the two prices are two to nine times the time, not 3 %,
and neither was measured against the committed baseline of a reference workload. Under the other
reading the two would be decisions already made, and only the ten statements of #1711 would
stand in the way. The release owner's word settles which reading holds, for this candidate and
for the next.

When the release owner set the order, a filter with a small `LIMIT` that #1696 had made 0.14
seconds slower was the reason to wait for #1711. That statement is repaired. The prices of #1714
and #1715 are of the same size or larger, and each buys the end of a wrong value that `main`
still gives. A narrower cure is open for #1714 and not built. For #1715 the one proposed was
measured after the merge and is not safe; a second setting is right and as fast in the runs
made so far, and needs a sweep and a rule of its own before it can replace the guard. The ten
statements of #1711 are with the Iceberg unit that started on December 24. So the release
owner decides whether `main` takes the batch with these prices or waits.

Defect 17 does not weigh on either side: `main` has it today, and the candidate neither
brings it nor cures it. `main` and the published 1.5.13 store wrong sums from it, and no
setting that was tried avoids it. Its repair is a repair of wrong stored data, which is the
agents' to make, and it comes before feature work.

When the candidate goes, it goes by a pull request from a branch that is this record's commit
plus a merge of `main`, merged with a merge commit, and the acceptance set of
[the AWS runbook](../tier2-aws.md#10-the-acceptance-set-after-a-promotion) follows on the new
`main`, with the stand-in assumptions leg once. A later record says how both went.
