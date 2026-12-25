# The second candidate for `main`, checked on December 24

The candidate is `staging` at `e6f3a0eb8`. It is 20 merges ahead of `main` (`6c10871e9`). `main`
has one commit that it lacks: the merge commit of the first promotion, whose tree is the tree of
a commit the candidate holds. The release owner approved the promotion on December 24, on
condition that the checks below passed, so that the AWS acceptance workflow, which runs only
from `main`, can run these merges. Promotion publishes nothing: no release, no tag and no label
change follows from it.

This record says what the candidate adds, what was run on that commit, what differs from Spark
and stays, which defects are open, and what was not checked. The
[first record](candidate-2026-12-23.md) holds the checks of `04e1841b5` and the six acceptance
runs that followed it. [STATUS.md](../../STATUS.md) carries the summary.

## What the candidate adds

| Area | Pull requests |
|---|---|
| Glue and S3 Tables | #1664 asks the catalog for each table once in a statement and lists no tables when a session starts. #1680 answers seven findings of the catalog stand-in as the local catalog and Spark do. #1689 finds a namespace that another session created and registers Glue without a warehouse. #1670 and #1694 add tests. |
| Local catalog | #1673 unpacks only the head of a gzip version file. #1690 refuses a replacement into a version gap before anything of it is written. |
| Writes | #1677: a row-level statement that changes nothing commits what Spark commits, and snapshot labels and the row ids of format version 3 follow Spark. |
| Reads | #1660 reads and writes manifests with a codec of RePark's own. #1674 plans the manifests of a scan on every processor. |
| Vendored Iceberg code | #1682 forbids unsafe code in it and registers the unsafe code that stays. |
| Notebook display | #1671 shows a DataFrame as the repark-dotnet table does. |
| Tests | #1672 and #1679 repair tests that failed now and then. |
| CI and wheels | #1667 and #1685 build the Rust tests once and run what a change can reach. #1678 removes the Intel macOS wheel. |
| Documents | #1681, #1687 and #1692. |

## What was run

Spark is 4.1.2 with the Iceberg 1.11.0 runtime, run live on the same machine. Unless a row says
otherwise the RePark build is the debug wheel of the commit's own `smoke` run, SHA-256
`c7b19577330eb6a7fce934dec6aa0d686284dc2c04e57184c7fc48d8ac13933e`. That wheel keeps Rust's
overflow checks; a release build does not.

| Check | Result |
|---|---|
| Hosted checks on the commit | `CI` run 51474241278, `smoke` run 51474241205 and the spelling check: green on the first attempt. Since #1685 a push runs the tests that its change can reach, and this commit changes one Python test and one document. No Rust source file differs from `e3f459418`, on which `CI` run 51458865560 ran the whole workspace: 9,570 Rust tests ran and passed. The pull request into `main` runs every check again on all twenty merges. |
| A review probe of 278 Iceberg statements and 80 generated ones | 277 and 68 answers equal the recording made before the Iceberg code was vendored (#1648). The other 13 differ in the snapshots they commit and in nothing else: a statement that changes nothing now commits, as in Spark (#1677). The safety cases below find all 13 equal to Spark. |
| [Golden metadata](golden-metadata-2026-12-22.md), 67 tables and 1,001 steps | Equal to the committed baseline exactly, and equal to Spark's recording by meaning. #1677 recorded the baseline again. |
| Eight writers at once, 79 tables and 1,229 steps | No finding. No summary counter contradicts its manifests. No file is left that no snapshot refers to. Against Spark, by meaning, 24 of 1,218 steps differ, where the first candidate had 52. All 24 are in the four write-audit-publish tables, in steps where the summary counters of Spark's snapshot contradict its manifests and RePark's do not. No kind of difference is new. |
| The same with a writer forced for every input partition (`datafusion.optimizer.repartition_file_min_size=1`) | No finding, no contradicted counter, no stray file. The file layout differs from the plain run. With it differ the label of a DELETE in ten steps (`delete` where whole files go, `overwrite` where a file is rewritten) and, on seven format-version-3 tables, which ids of a commit's range its new rows take, in 29 of 1,474 refs. Row counts, content hashes and the row-lineage checks are equal in every ref. |
| [M0 safety cases](../../python/repark-parity/src/repark_parity/safety/map.md), with the [358 branch scripts](branch-refs-2026-12-22.md) | 923 of 923 give the expected verdict: `MATCH` 593, `IMPROVED` 141, `REPARK_REFUSES` 81, `BOTH_REFUSE` 70, `EXPECTED_OVERFLOW` 38, and no `DIFFERS_FROM_SPARK`. Against the first candidate 13 verdicts changed, each from `DIFFERS_FROM_SPARK` to `IMPROVED`. Of the branch scripts 342 give Spark's result and both engines refuse 16. |
| [Iceberg parity matrix](../../python/repark-parity/src/repark_parity/icematrix/map.md), 983 cells | 827 equal, 1 different, 16 refused and registered, 139 that Spark cannot answer: 827 of the 844 cells that Spark answers. The one is `V3-RL-REWRITE-MANIFESTS`, the row ids after `rewrite_manifests`. Against the first candidate 13 cells moved and none left equal: six from different to equal, one from refused to equal, and six nanosecond cells to those that Spark cannot answer. No cell moved against the record of #1677. |
| Cross-engine: Spark writes 15 tables, the candidate and the first candidate's wheel read them, each writes to its own copy, Spark reads both back | 138 read cells are equal on all three, and 72 that Spark does not answer are equal on the two wheels. In 13 the wheels differ, all on the table that Spark partitioned by two `DECIMAL(9,2)` columns: the first candidate's wheel cannot read it, and the candidate gives Spark's answer in the ten cells that Spark answers. In one cell both wheels differ from Spark; it is defect 3 below. After the writes Spark reads the two copies alike in 39 cells. The exceptions are the same table, which only the candidate writes and which Spark then reads with the expected 140 rows, and defect 3. |
| Mixed writers: Spark and RePark take turns on the same tables; two RePark writers and one Spark writer commit to one table; a RePark writer is killed twelve times in the middle of a statement | No difference in any table. All 420 statements of the three writers committed; the table has 421 versions, one for its creation and one for each statement, and no leftover file. After the kills all 84 acknowledged statements are present, none is partial, none that was not acknowledged is present, and no file is left over. |
| Upgrade: tables written by the published 1.5.13, read and changed by the candidate, read by Spark before and after | 15 of 15 answers of 1.5.13 equal the candidate's and Spark's. 25 of 25 answers of the candidate equal Spark's, before and after its 18 statements. |
| The 32 native-door commit cells of card NATIVE-DOOR-POST-PUBLISH-1 | The two tests that assert them pass in `CI` run 51458865560. The card stays open, for the reason the first record gives. |
| Tests that depend on timing, added or changed by these merges | Repeated at the review of each pull request, on ext4 and on tmpfs, on a build of its head: the 32 row-level failure tests and the two re-creation tests 200 times each (#1673), the 63 tests of the local catalog 200 times (#1690), the two-session namespace test 200 times (#1689, and again on the text of #1694). One run failed, on tmpfs; it is defect 11 below. |
| Wheels for Linux aarch64, macOS arm64 and Windows x86-64 | Run 51478732800 on the commit: all three built and passed the import smoke. The macOS arm64 build took 83 minutes. |
| A release build against a release build of the first candidate, both built the same way, runs alternating, two rounds | No regression, and scans plan faster. The machine was under load 32 to 48, so the comparison is by instructions executed. Planning of six scan cells: 64 to 93 % fewer; a count over 10,000 manifests plans in 0.2 to 0.3 seconds, where it took 6.7 to 7.8 (#1660, #1674), with the same answers. Row-level writes on 15,000,000 rows, each statement changing 300,000 of them: within 0.05 % over the whole run, with the same counts and sums. TPC-H at scale 10: within 0.1 % on Parquet and on Iceberg tables, the same row counts in all 22 queries. |

## What differs from Spark and stays

- The matrix cells counted above: 1 different, 16 refused.
- The 24 steps with eight writers, where the difference is in Spark's counters.
- The Spark door. A replay of the scoreboard corpus on `e3f459418`, whose product code the
  candidate shares, has 9,506 of 16,645 cells equal. In 1,837 both engines refuse. In 874 RePark
  answers another value, in 896 another type, and in 1,258 only the nullability flag differs. It
  answers 384 that Spark refuses and refuses 1,890 that Spark answers.

The golden recording equals Spark's by meaning, where the first candidate's differed in 28 steps,
and no branch script differs in its snapshot history, where 13 did.

## Open defects

The first record lists nine. None has a registry row yet, and none is rated. On this candidate:

1. **A DATE joined with a TIMESTAMP inside a nested type: open.** On a release build of the
   candidate `DATE '9999-12-31'` inside an array, a struct and a map still becomes
   `1816-03-29 05:56:08`.
2. **A decimal stored into a DOUBLE column: open.** On the same build a cast of the decimal
   literal `-1.2499996875000783` to DOUBLE gives `-1.2499996875000785`, and a cast of the same
   text gives `-1.2499996875000783`.
3. **Version 1 tables that Spark created: open.** The cross-engine check shows it again.
4. **A table that Spark partitioned by two `DECIMAL(9,2)` columns: closed** by #1660. The
   candidate reads it and writes it, and Spark reads what it wrote.
5. **`format_string('%s', x)` and `printf` of a NULL BOOLEAN print `false`: open.**
6. **Planning time of an integer sum doubles with every term: open.** 0.3 seconds at 10 terms,
   1.3 at 12 and 5.3 at 14, on the release build.
7. **Glue and S3 Tables: a write prepared on a table that another session dropped and created
   again: closed in part** by #1664. A commit now compares the table's location with the one it
   started from. The stand-in can rebuild the table at three moments. After the data files and
   after the first metadata file the new table keeps its own rows. As the update arrives at the
   catalog, the window of one round trip stays open;
   `test_a_table_created_again_meanwhile_keeps_its_own_rows` expects that failure. Not measured
   on AWS.
8. **A local INSERT whose table is dropped under it** and its `Failed to read file`: not measured
   again.
9. **A process that exits while a cancelled statement still has a writer running** can still
   leave an empty data file. #1672 makes the tests look at the table only after the statement's
   calls have ended.

New in this record:

10. **A statement that keeps many S3 files open does not end.** On the S3 stand-in an INSERT of
    200,000 rows into a table partitioned by `bucket(192, id)` did not end in 90 seconds, on a
    release build of the candidate and on one of the first candidate. With 96 buckets it took
    less than two seconds on both. The storage layer allows 64 operations on a bucket at once
    and holds a permit for as long as a file is open. #1688 holds it for one request and ends
    the same statement in 0.2 seconds; it is reviewed and not in this candidate. Not measured on
    AWS or on the published 1.5.13.
11. **A local `CREATE TABLE` that races a drop and a create of the same name** can answer
    `Failed to create directory …: File exists`. Seen twice in about 2,000 runs of one test on
    tmpfs and never on ext4. No row is wrong.

Registered, not a defect of this candidate: S3 Tables creates a table in two calls. Between them
the table is listed and a read is refused with `Table <name> does not have metadata location`
(#1694, under S3T-CTAS-KILL-1). An open session of the first candidate answered that the table
was not found.

Costs, measured on release builds, no wrong answer:

- The gzip cost of the first record is closed by #1673: a lookup unpacks the first 8 KiB.
- An UPDATE that reads every data file of the table, and the read-back after a local commit:
  not measured again.

## What was not checked

- Anything on AWS. No code of the twenty merges has run against Glue or S3 Tables, because the
  acceptance workflow runs only from `main`. That includes the three live cells of #1670 and
  the 42 cases of the commit-unknown drills that #1664 is meant to turn green. The six
  acceptance runs wait for the release owner's word; the nightly run starts by itself.
- The Spark-door scoreboard on this commit itself. The replay above is on `e3f459418`.
- A release build on anything but the timing row and defects 1, 2, 5, 6 and 10.
- The CTAS probe and the system-call counts of small statements that the first record has.
- The workload replay, the exposure check and every other measure in STATUS.md that this record
  does not name.

## The promotion

- #1697 put this record and the summary in STATUS.md on `staging` as `9ec052812`, a
  documents-only commit on top of the candidate.
- #1698 promoted that commit on December 24 at 03:18 UTC with a merge commit, `578f39422`.
  `main` accepts only a branch that holds its newest commit, so the pull request came from
  a branch that is `staging` plus a merge of `main`. That merge changes no file, and the
  tree of `578f39422` equals the tree of `9ec052812`.
- The pull request ran every check on all twenty merges, green on the first attempt: `CI`
  run 51493877792 with the whole workspace in eight partitions, 9,570 Rust tests run and
  passed; `smoke` run 51493877668 with the wheel, ten shards of the Python tests, the
  safety replay and the integrated shadow grid, a step that only a round into `main` runs;
  `Vendored Iceberg` run 51493877595.
- The push round on `main` was green on the first attempt too: `CI` run 51499217612,
  `Vendored Iceberg` run 51499218109 and `smoke` run 51499217583.
- No acceptance run on AWS has run on `578f39422`. The six runs wait for the release
  owner's word; the nightly run starts by itself.
- #1688, the fix of defect 10, merged into `staging` at 03:45 UTC, after the promotion.
  #1693, which leaves no file after a write the local catalog refuses, followed at 06:23
  UTC. `main` holds neither.

## After the promotion: the acceptance runs on `main`

All ran on `578f39422`, on December 24. The nightly run started by itself at 08:44 UTC (run
51548356248) and is green: the acceptance module with the dbt gold models, the cross-release
leg and the commit-unknown drills in all 96 cases. The 42 S3 Tables cases of those drills that
failed on the first candidate pass: #1664 removed the listing that their gate refuses.

The release owner approved six more runs. They were dispatched one at a time between 11:36 and
13:21 UTC. No run was dispatched twice and no job was run again.

| Run | Workflow run | Leg | Catalog | Result | Tests |
|---|---|---|---|---|---|
| 1 | 51576725753 | flat matrix | Glue | red in one of nine groups | 884 of 886 cells pass |
| 2 | 51584065303 | flat matrix | S3 Tables | green | 886 of 886 |
| 3 | 51590137350 | CTAS failure | Glue | green | 8 passed, 1 skipped: its cell is an S3 Tables cell |
| 4 | 51591295901 | CTAS failure | S3 Tables | green | 9 passed |
| 5 | 51592088516 | stale-session append | Glue, then S3 Tables | green | 2 passed |
| 6 | 51593445752 | stand-in assumptions | Glue and S3 Tables | red, and AWS was asked nothing | 2 failed, 1 passed |

No log holds a refusal by IAM.

The two failures of run 1 are one statement on two table layouts:
`DELETE FROM t WHERE i NOT IN (1, NULL)`, which matches no row. Spark commits no snapshot and
RePark commits one; no row differs. Measured again on a local catalog, on three layouts: the
published 1.5.13 differs from Spark in 18 of 36 statements that change no row, and a wheel
with #1677 in these three. So #1677 closed 18 such differences and opened this one. Run 2 has
the same difference in its records and is green, because the matrix does not grade commit
counts on S3 Tables, where the service adds commits of its own. No check of a pull request
holds such a cell. The repair is queued with the next small write unit.

Run 6 failed in 0.64 seconds through a fault of its own test. The module of #1670 opens one
session for all its cells, and the suite stops the active session before every test. The other
live modules switch that off; this one did not. Nothing was created on AWS, and its cleanup
found nothing. #1713 repairs the test, adds four cells and runs the module's own entry against
the stand-in on every pull request. The leg runs once on the first `main` that holds it.
