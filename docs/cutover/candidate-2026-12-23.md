# The candidate for `main`, checked on December 23

The candidate is `staging` at `04e1841b5`. It is 35 commits ahead of `main` (`5342d268c`), and
`main` has no commit that it lacks. The release owner approved its promotion on December 22, on
condition that the checks below passed. Promotion publishes nothing: no release, no tag and no
label change follows from it.

This record says what was run on that commit, what differs from Spark and stays, which defects
were measured and are open, and what was not checked. [STATUS.md](../../STATUS.md) carries the
summary.

## What was run

Spark is 4.1.2 with the Iceberg 1.11.0 runtime, run live on the same machine. Unless a row says
otherwise the RePark build is the debug wheel of the commit's own `smoke` run, SHA-256
`c142c0b21df37ef973f7fff98774761763cfd272f7b55bb7b3b8d00a8831b9a9`. That wheel keeps Rust's
overflow checks; a release build does not.

| Check | Result |
|---|---|
| Hosted checks on the commit | `CI` run 51294108101, `smoke` run 51294108060 and the spelling check: green on the first attempt. 9,539 Rust tests ran and passed. |
| A review probe of 278 Iceberg statements and 80 generated ones | Every answer equals the recording made before the Iceberg code was vendored (#1648). |
| [Golden metadata](golden-metadata-2026-12-22.md), 67 tables and 1,001 steps | Equal to the committed baseline by meaning. Exactly, 6 steps in 4 tables differ: in the files a step removes or leaves, and in the names of the files it adds. No step adds a different number of files. The baseline is older than the write-path changes in this candidate and is being recorded again. |
| Eight writers at once, 79 tables and 1,229 steps | No finding. No summary counter contradicts its manifests. No file is left that no snapshot refers to. Against Spark, by meaning, 52 of 1,218 steps differ, and they are the same steps as before the write-path changes. |
| The same with a writer forced for every input partition (`datafusion.optimizer.repartition_file_min_size=1`) | No finding, no contradicted counter, no stray file. The file layout differs from run to run. With it differ the label of one DELETE (`delete` where whole files go, `overwrite` where a file is rewritten) and, on one format-version-3 table, which ids of the commit's range two rows inserted by a MERGE take. Row counts, content hashes and the row-lineage checks are equal. |
| [M0 safety cases](../../python/repark-parity/src/repark_parity/safety/map.md), with the [358 branch scripts](branch-refs-2026-12-22.md) | 923 of 923 give the expected verdict, and none changed: `MATCH` 593, `IMPROVED` 128, `REPARK_REFUSES` 81, `BOTH_REFUSE` 70, `EXPECTED_OVERFLOW` 38, `DIFFERS_FROM_SPARK` 13. Of the branch scripts 329 match, both engines refuse 16, and 13 differ. |
| [Iceberg parity matrix](../../python/repark-parity/src/repark_parity/icematrix/map.md), 983 cells | 820 equal, 13 different, 16 refused and registered, 1 refused and not registered, 133 that Spark cannot answer: 820 of the 850 cells that Spark answers. The 13 are 12 format-version-3 cells and one of the `extra` family. No cell moved against the record of #1659. |
| Cross-engine: Spark writes 15 tables, the candidate and an earlier `staging` wheel read them, each writes to its own copy, Spark reads both back | 138 read cells are equal on all three, and 75 that Spark does not answer are equal on the two wheels. In 11 both wheels differ from Spark; they are defects 3 and 4 below. In none do the wheels differ. After the writes Spark reads the two copies alike in 44 cells. The exceptions are the same two defects: Spark's read of `manifests` fails on the version 1 table after either wheel, and neither wheel writes to the table it cannot read. |
| Mixed writers: Spark and RePark take turns on the same tables; two RePark writers and one Spark writer commit to one table; a RePark writer is killed twelve times in the middle of a statement | No difference in any table. Of the three writers' 418 statements 408 committed and 10 were refused; the table has 409 versions, one for its creation and one for each committed statement, and no leftover file. After the kills all 68 acknowledged statements are present, none is partial, none that was not acknowledged is present, and no file is left over. |
| Upgrade: tables written by the published 1.5.13, read and changed by the candidate, read by Spark before and after | 15 of 15 answers of 1.5.13 equal the candidate's and Spark's. 25 of 25 answers of the candidate equal Spark's, before and after its 18 statements. |
| The 32 native-door commit cells of card NATIVE-DOOR-POST-PUBLISH-1 | The two tests that assert them pass in the `CI` run. The card stays open; see below. |
| The eleven race, lookup and re-creation tests of #1659 and #1666, repeated on ext4 and on tmpfs, on a build of `0a0df9a52`, which differs from the candidate in two Markdown files | 11,400 runs, no failure. |
| Wheels for Linux aarch64, macOS x86-64, macOS arm64 and Windows x86-64 | Run 51294582954 on the commit: all four built and passed the import smoke. The macOS x86-64 build took 117 of its 120 allowed minutes. |
| A release build against a release build of `main`, both built the same way, runs alternating, two rounds | No regression. The machine was under load and the wall time of one build moved by tens of percent between rounds, so the comparison is by instructions executed. Planning of six scan cells: 0.6 to 1.9 % fewer. Row-level writes on 15,000,000 rows, each statement changing about 1 %: 20 % fewer over the whole run; copy-on-write MERGE, DELETE and UPDATE took 3.1 to 5.5 times less time and the merge-on-read ones 1.9 to 11.6 times less, with the same counts and sums. TPC-H at scale 10: within 0.05 % on Parquet and on Iceberg tables, the same row counts in all 22 queries. A CTAS of 15,000,000 rows: within 0.05 %, 15 files of the same total size. A statement on a local warehouse makes the same two disk syncs as on `main`, one more rename and about 17 more file opens. |

## What differs from Spark and stays

- The matrix cells counted above: 13 different, 17 refused.
- In 13 of the 358 branch scripts the snapshot history differs: an UPDATE or a DELETE that
  matches nothing commits no snapshot, and a merge-on-read MERGE that only adds rows is labelled
  `overwrite` where Spark writes `append`. The rows are equal on every ref. A fix is being built.
- The golden recording differs from Spark's, by meaning, in 28 steps of 4 tables. The count is
  the same as before #1666.

## Open defects

Measured on the candidate. None has a registry row yet, and none is rated. Defects 1, 2 and 6
were measured on the published 1.5.13 as well, and defect 3 is in code that 1.5.13 shares. The
others were not run on 1.5.13.

1. **A DATE joined with a TIMESTAMP inside a nested type.** `CASE`, `if`, `coalesce`,
   `array_union` and `UNION ALL` over an array, struct or map that holds a TIMESTAMP on one side
   and a DATE on the other give a nanosecond TIMESTAMP_NTZ inside. A date outside 1677-09-21 to
   2262-04-11 then wraps on a release build: `DATE '9999-12-31'` becomes `1816-03-29 05:56:08`.
   Of eleven write statements five stored the wrong value or lost a row without a message and six
   were refused; Spark stored the right value in all eleven. A date inside the range gets the
   right value and the wrong type. A debug or `ci` build stops on the overflow instead, which is
   why no check above shows it. The same join without a nested type is right. A scoreboard card
   of November 27 names twelve such cells as a difference between build profiles, not as a defect.
2. **A decimal stored into a DOUBLE column.** A decimal of about 17 or more significant digits
   loses the last digit of the DOUBLE through a filtered UPDATE, both actions of a MERGE and an
   INSERT OVERWRITE: `-1.2499996875000783` where Spark stores `-1.249999687500078`. A cast of a
   decimal literal in a query gives the same digit. An UPDATE without a filter, INSERT INTO and
   a cast of a column, of a text or of a `VALUES` row are right. The
   [design note of #1661](../design/fexpr-decimal-literal-2026-12-22.md) names the cause.
3. **Version 1 tables that Spark created.** After RePark commits to one, Spark can no longer
   read that table's `manifests`, `files` and `entries` tables, and its `rewrite_manifests`
   fails. RePark reads the file counts of the version 1 manifest list under their older names
   only, takes them as unknown and writes them back as null. Data reads and writes keep working
   in both engines. Versions 2 and 3 are not affected. Until it is fixed, do not write with RePark
   to a version 1 table that Spark also maintains.
4. **A table that Spark partitioned by two `DECIMAL(9,2)` columns cannot be read:**
   `Unresolved schema reference: decimal_9_2`. The manifest codec of #1660 reads it; that pull
   request is reviewed and not merged.
5. **`format_string('%s', x)` and `printf` of a NULL BOOLEAN print `false`** where Spark prints
   `null`. A NULL of type INT, STRING or DOUBLE prints `null`.
6. **Planning time of an integer sum doubles with every term:** 21 seconds at 16 terms of
   `i + 1 + 1 + …` before the statement starts to run.
7. **Glue and S3 Tables: a write prepared on a table that another session dropped and created
   again.** Measured on the catalog stand-in of #1662, not on AWS: an INSERT prepared on the
   dropped table is committed into the new one, and a DELETE that matches nothing there reports
   success. A local warehouse refuses both since #1659 and #1666. A fix is approved and waits for
   #1664.
8. **A local INSERT whose table is dropped under it** can fail with `Failed to read file` of a
   manifest where "no such table" would say what happened. No row is wrong.
9. **A process that exits while a cancelled statement still has a writer running** can leave an
   empty data file that no snapshot refers to ([#1663](../perf/iceberg-row-level-writes-2026-12-22.md)).
   One group of tests looks at the table in that moment and fails in about one hosted run in
   twenty; the repair of the tests is in progress.

Costs, measured on release builds, no wrong answer:

- A commit on a local warehouse reads back what it has just written, about 4 million
  instructions for each commit (#1659), and a lookup opens the version file, 0.04 % of a single-row
  INSERT (#1666, [design](../design/drop-table-local-2026-12-22.md)). A table with gzip metadata
  that another engine wrote is unpacked whole at every lookup: 0.23 ms each at 300 snapshots.
  A fix of the gzip case is in progress.
- An UPDATE reads every data file of the table, 1,598 of 1,600 in one count, where a DELETE or
  a MERGE with the same predicate reads one. On an object store each is a request.

Card NATIVE-DOOR-POST-PUBLISH-1 stays open. Its 32 recorded cells now report the commit. Its
closing condition names thirteen call sites, and they still call the refresh that returns an
error. Read in the code, not measured: they pass because a session now registers a provider
that resolves names when they are used (`LiveCatalogProvider`), and for it the refresh returns
at once. Whether a provider of the older kind can still be registered was not checked.

## What was not checked

- Anything on AWS before the promotion. The acceptance workflow runs only from `main`, so no
  code of `staging` had run against Glue or S3 Tables. The six acceptance runs that followed
  are in the last section.
- The Spark-door scoreboard on this commit. Its last replay is on `83881e438`, 9,506 of 16,645
  cells equal; the candidate adds #1666, which changes the local catalog only.
- A release build on anything but the timing row. Defect 1 shows what that leaves out.
- The workload replay, the exposure check and every other measure in STATUS.md that this record
  does not name.

## After the promotion: six acceptance runs on `main`

#1676 merged `staging` at `216a91b77` into `main` on December 23 at 11:49 UTC, with a merge
commit. `main` is `6c10871e9`, and its tree equals the tree of `216a91b77`: the candidate plus
the two documents of this record. Nothing was published.

The six acceptance runs were dispatched on `6c10871e9`, one at a time, between 11:50 and
14:39 UTC. No run was dispatched twice and no job was run again.

| Run | Workflow run | Leg | Catalog | Result | Tests |
|---|---|---|---|---|---|
| 1 | 51325079934 | acceptance | Glue and S3 Tables | red in one leg | acceptance with the dbt gold models: 22 passed. Cross-release leg: passed. Commit-unknown drills: 54 passed, 42 failed |
| 2 | 51334857406 | flat matrix | Glue | green | 886 passed |
| 3 | 51345252244 | flat matrix | S3 Tables | green | 886 passed |
| 4 | 51354652104 | CTAS failure | Glue | green | 8 passed, 1 skipped: its cell is an S3 Tables cell |
| 5 | 51355733660 | CTAS failure | S3 Tables | green | 9 passed |
| 6 | 51356824787 | stale-session append | Glue, then S3 Tables | green | 2 passed |

The 42 failures of run 1 are the S3 Tables cases of
`test_unknown_commit_outcome_resolves_by_id`. The drill sends RePark's requests through a gate
of its own, which lets a table listing through only for the scratch namespace, and a session of
this commit lists the tables of another namespace. The refusal is the gate's, not the
service's. The same 42 cases failed in the nightly run of that morning on the old `main`
(`5342d268c`), so the candidate did not cause them. #1664 removes the listing. It is on
`staging` and reaches `main` with the next promotion. The run was not dispatched again.

AWS denied no request in runs 2 to 6. Open on AWS after the series: the commit-unknown drills
on S3 Tables, and the three live cells of #1670, which run only from `main`.
