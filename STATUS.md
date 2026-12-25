# RePark status

Updated December 25, 2026 · [Product goals](PROJECT.md) · [Roadmap](ROADMAP.md) · [Architecture](ARCHITECTURE.md)

## Current milestone

**M0 is active.** Contain silent wrong writes before migrating a job.
**The format-v2 production label remains withdrawn.** Keep single-writer-per-table.
The original port's milestone one is complete. The private predecessor is bugfix-only.

## Now

**In progress** — the seven
[programs beside the milestones](ROADMAP.md#programs-beside-the-milestones) that the
owner adopted on December 22; free seats fill in the order given there. One seat stays
on Spark compatibility and takes wrong values, lost data and wrong writes only. The
[program slate](briefs/long-horizon-programs-2026-12-22.md) holds each program's scope
and the standing rules; [AGENTS.md](AGENTS.md#who-decides) says who decides what. The
objective below blocks none of them: it waits on the operator, as
[Next decision](#next-decision) says.

**Next engineering objective** — determine whether any run of the scheduled
silver dimensions job was exposed to the known wrong-write paths. Use the
[offline exposure check](docs/cutover/silver-exposure.md). The local DAG variants
default creation to off and the job skips existing tables. Trace the snapshot
back to its original creator. For each candidate run, record the
writer digest, resolved queries and views, DataFrame plans, ANSI settings,
input snapshots and output tables. Classify each run as unaffected, affected
or unknown, with evidence. Identify downstream tables and a recovery route
for every affected or unresolved output. Keep production data out of this repo.

Local runs of both script variants produced null quarter boundaries and
quarter-end flags on every date in the default 2025–2035 range. Both engines
did this. Check the [calendar independently](docs/cutover/silver-exposure.md#calendar-check)
before trusting an equal replay. Actual deployment and historical exposure remain unknown.

**`main` holds the second candidate, `e6f3a0eb8`, since December 24** (#1698). It is
`staging` with the 20 merges since the first candidate, `04e1841b5`, which #1676 promoted
on December 23. The release owner approved this promotion on condition that the
candidate's checks pass, so that the AWS acceptance workflow, which runs only from `main`,
can run these merges. They passed, and the pull request into `main` ran every check again
on all twenty. Nothing is published and no label changes. Both candidates hold the
[branch fix](docs/cutover/branch-merge-2026-12-21.md). The second one's hosted wheel gave
the expected verdict in all 923 M0 cases; of the 358 branch scripts 342 give Spark's
result, both engines refuse 16, and none differs.
The [candidate check](docs/cutover/candidate-2026-12-24.md) records what was run,
what differs from Spark, which defects are open, and the
[acceptance runs on AWS](docs/cutover/candidate-2026-12-24.md#after-the-promotion-the-acceptance-runs-on-main)
on this candidate. The nightly run is green, with the 42 S3 Tables cases of the
commit-unknown drills that failed on the first candidate. Of six more runs four are
green. The flat matrix on Glue is red in two of 886 cells: a `DELETE` that matches no
row commits a snapshot where Spark commits none, and no row differs. The stand-in
assumptions leg failed through a fault of its own test and asked AWS nothing; #1713
repairs it. The [first check](docs/cutover/candidate-2026-12-23.md) records the first
candidate. `7681a8f07` and v1.5.13 can skip branch-only rows
during a copy-on-write MERGE with unmatched-source actions. Keep affected writes
paused or on verified Spark for released builds, including during rollback.

**`staging` holds the third candidate, `416f7a286`, and two changes of product code since;
its promotion waits for the release owner's word.** The candidate adds sixteen merges to `main`.
[Its check](docs/cutover/candidate-2026-12-24-third.md) passes: no test fails, no count of
equal cells falls and no new difference from Spark appears. The merges since are records
(the first, #1717, is the record of that check), a test fix (#1720), and #1718 and #1723; the
wheels of these two moved no cell of the Iceberg matrix or of the Spark-door corpus. Two regressions of speed from the batch are
open, each the price of a fix in the next paragraph. Of the third, the ten limited statements
recorded after #1711 are cured by #1718; its review measured one more that stays slower than
before #1711, a `LIMIT 1` that no row can fill, at 1.2 times (medians of 24 pairs: 80.6 ms
for 66.5 ms on 16 processors). The cost that #1718 brought on tables with many deleted rows
is not such a regression: those statements are still faster than on `main`. #1723 brought one
of error text: the messages of 16 statements changed, and 12 of them now quote the statement
with a `NULLS FIRST` or `NULLS LAST` the user did not write, among them the DEFAULT error of
`ALTER TABLE … ADD COLUMN`, which quoted the user's own text, as Spark's does. Its repair is
ordered.
[AGENTS.md](AGENTS.md#who-decides) lets an agent promote only when none is open.
Until then `main` keeps those wrong values and no code of these merges has met AWS. A
promotion publishes nothing.

**Three shortcuts of the query planner give wrong values without an error, in v1.5.13
and on `main`.** Each is a default of the pinned DataFusion. A hash join dropped NULL
keys of `INTERSECT`, `EXCEPT` and null-safe joins over Parquet files (#1714). A window
value under a `LIMIT` without `ORDER BY` lost rows of its frame, also through
`row_number`, `rank` and `lag` of the DataFrame API, and an `INSERT ... SELECT ... LIMIT`
stored it (#1715). `GROUP BY ... ORDER BY min(x) ... LIMIT n` drops groups whose minimum
or maximum is NULL (#1705, open). The first two are fixed in the third candidate. A check
of limited statements on that candidate (windows, aggregates, joins, sorts, scans, generators
and stored rows; 16,686 cells on both doors) found no other answer with a row that the
unlimited statement lacks. On a
released build, set `datafusion.optimizer.enable_join_dynamic_filter_pushdown`,
`datafusion.optimizer.enable_window_limits` and
`datafusion.optimizer.enable_topk_aggregation` to `false` in every session. The
[cards of December 24](task/roadmap/mid-term/cards-2026-12-24/map.md) hold the
measurements.

**A statement that keeps many S3 files open does not end**, on both earlier candidates
and so on `main`. On the S3 stand-in an INSERT into a table of 192 bucket partitions did not end in
90 seconds; with 96 it took less than two. It is not measured on AWS. #1688 fixes it on
`staging`, where the same INSERT takes 0.2 seconds, and is in the third candidate.

**Keep affected DataFrame decimal filters on Spark for released builds.** With `d` set to
`DECIMAL(10,2) 0.30` or `DOUBLE 0.3`, `F.expr("d = 0.1 + 0.2")` lost the
expected row on an Iceberg write. Independent Spark readback confirmed
the empty result in both ANSI modes on v1.5.13, `7681a8f07` and the local
branch fix. Spark retained the row. The nearby `d IN (0.3, 0.1)` decimal
control matched. [#1661](docs/design/fexpr-decimal-literal-2026-12-22.md) fixes
the defect on `staging` from its merge on. Every released build up to v1.5.13 still
has it. Preserve inputs and replay suspect filters on a separate target.

**Three more defects store wrong values, in v1.5.13, on `main` and on `staging`.** A window
aggregate over a RANGE frame that lies wholly before or wholly after the current row, such
as the sum of the seven days before a row, keeps rows of earlier frames once a frame has
held no row: over the keys 1, 2, 10, 11, 12 a `sum` over `RANGE BETWEEN 2 PRECEDING AND
1 PRECEDING` answers 11 and 22 at the last two rows, where Spark answers 10 and 21. An
INSERT stores it. The owner rated
its [card](task/roadmap/mid-term/cards-2026-12-15/window-range-null-row-1-card-2026-12-15.md)
S2 on Dec 15 on one narrow shape; the measurement of Dec 24 shows it with no NULL, at gaps
in the order key wider than the frame (entry 17 of the
[third check](docs/cutover/candidate-2026-12-24-third.md#open-defects)). None of 66 settings,
set one after another, avoids it; its repair is #1719, in review. A DATE
joined with a TIMESTAMP inside an array, struct or map (`CASE`, `if`, `coalesce`,
`array_union`, `UNION ALL`) becomes a nanosecond timestamp, and on a release build
a date outside 1677 to 2262 wraps: `DATE '9999-12-31'` was stored as 1816-03-29.
A decimal of about 17 or more significant digits stored into a DOUBLE column by a
filtered UPDATE, a MERGE or an INSERT OVERWRITE can be off in its last digit.
#1716, which is open, repairs the first of these two; the second is not fixed. Keep such writes
on Spark. Both are measured in the
[candidate check](docs/cutover/candidate-2026-12-23.md#open-defects).

**Seven more, and one limitation by contract, were measured on December 24 and 25, in v1.5.13 and on the third candidate or
`staging`, each with no error.** The [cards of December 25](task/roadmap/mid-term/cards-2026-12-25/map.md) hold the
measurements. A MERGE evaluates the query in its `USING` clause once for each of its passes, up
to five times, where Spark reads it once for a merge-on-read table. If a later read returns
other rows, a row whose id is already in the target is inserted again, or updates are lost. A
`LIMIT` without `ORDER BY` is such a source on more than one processor. So is a Postgres table
that another connection writes to during the MERGE (right in 0 of 10 runs, 4,334 to 9,000 ids
stored twice in each) and a folder that gains files. A plain Iceberg table as the source is
right. The repair, a source read once and held, is in review (#1726). A MERGE whose source ranks or sorts
by a column that holds a NULL stored other rows than Spark; #1723 repaired it on `staging`. A
MERGE, and an UPDATE or DELETE with a predicate, do not get the rewrites the Spark door gives
other statements: a window in a MERGE with a number as RANGE bound over a DATE key stores other
rows than Spark, and `timestampdiff('DAY', …)` writes where Spark refuses. A
temporary view made by `CREATE TEMP VIEW … AS` whose query holds a `LIMIT` gives a statement
that sorts, filters, counts or joins it more rows than its limit, wherever more than one
partition is read below the limit; an INSERT … SELECT, a CTAS with an ORDER BY or a MERGE from it
stores them. A timestamp column without a zone in seconds or milliseconds, as a Parquet file
from another tool can hold, is read as UTC when it is cast to TIMESTAMP, where Spark reads it in
the session zone; an INSERT stores it. A moving window
frame keeps the residue of a value that has left it: after an extreme value, a NaN or an
infinity, a moving `sum`, `avg`, standard deviation or regression over floats is wrong on every
later row, and a deviation over equal values is not zero; of the 2,256 moving-frame statements
measured, 1,099 hold a row that differs from Spark's by more than one part in a billion, and an
INSERT stores them. A RANGE frame bound of a day counts 24 hours
where Spark counts a calendar day, so it is wrong after a clock change in the session zone.
`ta_stddev`, `ta_var` and the Bollinger bands equal TA-Lib 0.4.0 to the bit, its wrong values
after an extreme value or a NaN included; that is their contract. Until the repairs: cache the
source of a MERGE and run an action on it first, or write it into a table first, unless it is a
plain Iceberg table; write a source that holds a RANGE frame over a date into a table first;
cast a timestamp in seconds or milliseconds to TIMESTAMP_NTZ before TIMESTAMP;
make a view that holds a `LIMIT` with `createOrReplaceTempView` on a
DataFrame; and keep moving statistics over floats that can hold an extreme value, a NaN or an
infinity on Spark.

The [staging review](docs/cutover/staging-review-2026-12-21.md) fixed grouping
and XOR writes in #1645. The follow-up CI-profile wheel passed all 565
[M0 cases](python/repark-parity/src/repark_parity/safety/map.md), including
265 attempted writes. Empty writes now match the four expected snapshot
counts and both failed creates leave their default local targets absent.
RePark alone still refused 43 reads and 38 writes. Those writes preserved
their targets. The [exposure check](docs/cutover/silver-exposure.md)
carries missing consumer lineage forward across snapshot reuse.

The hosted wheel of `9f29821d2` contains the branch fix. It matched Spark's rows
on every ref in all 358 [branch, tag, audit and empty-write scripts](docs/cutover/branch-refs-2026-12-22.md),
now part of the M0 cases. In 13 its snapshot history differs: an UPDATE or a DELETE
that matches nothing commits no snapshot, and a merge-on-read MERGE that only adds
rows is labelled `overwrite` where Spark writes `append`. #1677 closes these
differences and is in the second candidate.
A [golden metadata check](docs/cutover/golden-metadata-2026-12-22.md) now guards
Iceberg write code against unintended changes. #1677 records its baseline again; the
recordings were identical on 4, 26 and 64 processors.

## Next decision

The operator needs to supply deployed plans and run history. Until exposure
is established, retain suspect outputs for comparison. Require an independently
reviewed recovery and rollback procedure and a decision on the exact release
candidate before publishing. Verify the resulting wheel before closing M0.

## Release state

The stable 1.x package [v1.5.13](https://pypi.org/project/repark/1.5.13/)
[shipped December 19](https://github.com/TRO-Wolf/repark/actions/runs/50475002676)
from `1a56a85b7` with the [CONT1 fixes](task/roadmap/mid-term/v1-5-13-release-notes-2026-12-18.md).
It predates [CONT2](https://github.com/TRO-Wolf/repark/pull/1630),
[grouping safeguards](https://github.com/TRO-Wolf/repark/pull/1631) and
[integer negation fixes](https://github.com/TRO-Wolf/repark/pull/1628).
The [earlier staging build](https://github.com/TRO-Wolf/repark/actions/runs/50718293951)
`26433b346` includes them, [streaming CI stabilization](https://github.com/TRO-Wolf/repark/pull/1632)
and the [smoke workflow changes](https://github.com/TRO-Wolf/repark/pull/1638).
Its debug wheel SHA-256 is
`b3c2abb6235f15c97add40d81622fd6d77c2584c8f6dffb0494c39bab241a9e7`.
The two wheels carry the same version string. Identify them by digest.

**Keep affected writes paused or on Spark, including during rollback.**
The released wheel reproduced 69 unsafe write outcomes in the 341-case
suite. The original staging replay observed zero in the completed comparisons,
with 148 RePark-only refusals, two setup failures and two failed creates that
left empty directories. Both succeeded on corrected local retries.
All 104 integer checks matched Spark on staging.
[Evidence, limits and recovery drill](docs/cutover/m0-qualification-2026-12-20.md).
Prior data remains unassessed. No release or label change follows from this run.

## Outcome measures

| Measure | Last evidence and scope | Next measurement |
|---|---|---|
| Scheduled jobs migrated | No verified numerator or agreed denominator yet | Confirm the [inventory](docs/cutover/inventory.md), then qualify one silver job with output, runtime, peak memory and retry evidence. |
| Workload replay | `5f46c4e85` candidate, 2,022/2,510 cells equal | Recheck the release revision. Require stored-row equality and classify every difference. |
| Spark compatibility | 9,835/16,645 equal in a replay of the same corpus on the third candidate (`416f7a286`), December 24, not filed as a scoreboard; 594 cells answer another value. On `e3f459418`, December 23, it was 9,506 and 874. The [December 13 scoreboard](python/repark-parity/src/repark_parity/scoreboard/data/scoreboards/2026-12-13-fa9be10e.md) had 9,408. The 1,397 silent ANSI-on differences were counted December 1. | Remeasure on the same corpus before comparing. |
| Iceberg parity | The third candidate (`416f7a286`) and the second (`e6f3a0eb8`): 827/844 Spark-answerable cells equal out of 983 [matrix](python/repark-parity/src/repark_parity/icematrix/map.md) cells; 1 different, 16 refused; six nanosecond cells moved to the 139 that Spark cannot answer. The first candidate (`04e1841b5`): 820/850; 13 different, 17 refused | Count refusals and Spark-unanswerable cells separately. |
| Owned engine | `c620832cf` bound 28,755/40,150 user statements, excluding 30,051 internal scans. Zero of four statement groups serving results. | Track routing, equality, fallback and latency per group. |

The other three [historical measures](docs/history/delivery-2026-12-18.md) have
not been repeated on the staging wheel.

## Active workstreams

Only **Now** is in progress. Revisit these dependencies when the evidence changes.

| Waiting work | Who unblocks it | Evidence needed |
|---|---|---|
| M1 · Iceberg qualification | Release owner selects a candidate and authorizes private scratch access or runs the live checks | Reconcile G1–G10. The prior 8/10 included G5/G6 on v1.5.11 only. Repeat G5/G6/G8 on the release commit, reassess G9 and seek G10 approval. G8 requires 334 cells per catalog and 2,176 local cells. |
| M3 · S3-SCALAR and B1c-1 | Engine maintainer resumes when safety work clears or depends on external evidence | The [integrated grid](docs/cutover/staging-review-2026-12-21.md#shadow-comparisons) has 148 differences and 547 unjudged cases. Resolve serving type drift and recheck mutations on the candidate. |

## Agent decisions

[AGENTS.md](AGENTS.md#who-decides) lets an agent decide some things and report them here,
each with the rule it used and how to undo it: a fix started, a refusal added, a promotion,
a cleanup, a rule written down, a trade of speed for safety. Routine tests, measurements
and documents are not listed. The last ten stay; older rows are in
[docs/history/agent-decisions.md](docs/history/agent-decisions.md).

| Date | Decision | Rule used | To undo |
|---|---|---|---|
| Dec 24 | The rule `refilling_frame_rescan` (#1719, in review), seated before `scalar_nullable`, evaluates a window aggregate over a RANGE frame wholly before or after the current row. After an empty frame DataFusion kept the last rows; INSERT stored them on both doors, CTAS and MERGE on the Spark door. An empty frame answers as over no rows (native `regr_count` 0, as Spark, DuckDB). Once no value is left, an inexact state starts afresh (`sum` and `avg` with a float state, the variance family, `min`, `bit_xor`), a filtered `max` is rebuilt, exact states keep theirs. F2, O5 stay. Price, 24 release-wheel pairs: at most 1.03 where staging is right and nothing restarts, but FILTER over 5-row partitions 1.060; with a restart DOUBLE `sum` 1.089, `avg` 1.080, `min` 1.067 (staging wrong), `var_pop` 1.070, accepted by the orchestrator on 25 December. | The fix of a measured defect: wrong stored data. | Revert #1719's commits; that brings back those rows in queries and what INSERT, CTAS and MERGE store. |
| Dec 24 | `AGENTS.md` states the title rule and the rule on naming another project's issue. | Writing a rule the owner has stated into the documents. | Delete the two sentences. |
| Dec 24 | The hash join's dynamic filter is off in every session (#1714). Over Parquet files it dropped NULL keys of `INTERSECT`, `EXCEPT` and null-safe joins, and an INSERT stored the result. Price: a join that pruned a 60-million-row file sorted by its key reads 232 MB where it read 4, in 0.19 to 0.28 seconds where it took 0.05; TPC-H takes the same time, and its query 18 reads 376 to 556 MB where it read 279. | The fix of a measured defect: wrong stored data. | Revert `72c87ec10`; a session opts in with `datafusion.optimizer.enable_join_dynamic_filter_pushdown`. |
| Dec 24 | A limit stays above a window in every session (#1715). Pushed below it, a window value under a `LIMIT` without `ORDER BY` lost rows, and an INSERT stored it. Price: a limited moving sum over 60 million rows takes 0.67 to 0.72 seconds and 4.2 to 4.7 GiB where it took 0.12 to 0.13 and 1.3 to 1.4. The cheaper cure that turns off only the copy under the repartition was measured and is not safe. One that keeps the window's input as one partition was swept on Dec 25 and is not safe either: a window over a window gets too few rows, and a window without a limit takes 6.1 to 7.3 times as long. A rule of RePark's own is designed and not built. | The fix of a measured defect: wrong stored data. | Revert `2fc2b6eaa`; a session opts in with `datafusion.optimizer.enable_window_limits`. |
| Dec 24 | In #1705, which is open: the limited aggregation is off in every session; a NaN that its kernels return is the canonical one until comparisons ignore a NaN's sign; with ANSI on, `corr` raises on a zero divisor as Spark does. | The fix of a measured defect, a silent wrong value; a refusal by name where the reference refuses. | Each is one line or one helper of that pull request. |
| Dec 24 | Cleanups: the draft #1505 closed, the merged branch `candidate/2026-12-24` deleted, build folders of merged units removed (67, 20 and 69 GiB). | Cleanup that can be undone. | Reopen it; push `c2f02141a` back to that name; rebuild. |
| Dec 24 | `AGENTS.md` keeps "ask before a change that cannot be undone". It leaves to the owner every change to "Who decides", to the Safety list, to the promotion terms and to what the AWS workflow does in AWS, and every AWS dispatch outside the acceptance set. | Two independent reviews of #1709: the removed sentences left these uncovered. | Delete or loosen the lines under Safety. |
| Dec 25 | #1718 merged with one cost that its review found: on a table whose first data file has 65,536 or more deleted rows, `LIMIT 20` and `LIMIT 100` open four files for one, at up to 2.24 times the processor time after #1711, with the wall time within 4 %; each of these cells is still faster than before #1711. Six choices of its lane are in it: a count over a limit is answered from statistics; a watch on the read metrics opens the gate; the gate's threshold scales with the limit, so a `LIMIT 1` to `LIMIT 15` that cannot be filled waits up to a row group (a `LIMIT 1` that no row fills measured 1.2 times its time before #1711); the position-delete parse appends sorted runs; rows removed by deletes count as rows looked at; each run has a gate of its own. | The fix of a slowdown against a recorded baseline; the order of work inside an adopted program. | Revert `8f1736fda`. The cost has the card ICEBERG-LIMIT-GATE-DELETED-ROWS-1. |
| Dec 25 | Repairs of wrong stored data started or ordered without a ruling: the window frame beside the current row (#1719, in review; the owner rated its card S2 on a narrower shape), the MERGE source that sorts by a column holding a NULL (#1723, merged), the MERGE that reads its source more than once (#1726, in review), the temporary view that loses its `LIMIT` (measured; a sealed plan), the roads that miss the Spark door's rewrites (measured; one shared set of rewrites), and the cast of a wall clock in seconds or milliseconds (carded; with the next round of #1716). #1723 was merged with a cost its review found, the 16 changed error messages named above; a unit of its own repairs them first, by a session setting in place of the rewrite. | The fix of a measured defect: wrong stored data. | Stop the unit; close its pull request; revert `ac6f6498d`. |
| Dec 25 | For moving window frames the repair ordered is a running state that starts afresh, with Spark's digits where they cost at most 3 %. Spark's digits in every frame cost 11 to 19 % on the two float cells of the window benchmark (`sliding_sum` and `sliding_avg` over 100 rows) and 17 times for a sum over 10,000 rows, and are left to the owner. The technical-analysis functions keep their contract, equality with TA-Lib 0.4.0. | The fix of wrong stored data within the 3 % an agent may trade; a larger trade and what the product is are the owner's. | Do not start the unit. |

<!-- closed-campaigns -->

## Known correctness issues

The [grouping protections](python/repark-parity/bench/writepath/grouping-sets-2026-12-19.md)
are temporary. Equivalent keys and alias collisions still need full Spark behavior.
See the [previous issue inventory](docs/history/delivery-2026-12-18.md#known-correctness-issues)
and the registry for current scope. The
[third check](docs/cutover/candidate-2026-12-24-third.md#open-defects) lists seventeen
defects measured on the three candidates and says which are closed; most have no registry
row yet. The [cards of December 25](task/roadmap/mid-term/cards-2026-12-25/map.md) add those
measured since.

| Registry | Scope |
|---|---|
| [Session time zone](docs/spark-sql-iceberg-parity.md) | TZ-8 partially fixed in #100. Check timestamp inputs separately. |
| [Decimal](docs/spark-sql-iceberg-parity.md) | DEC-2 / DEC-6 / DEC-7 / DEC-8 FIXED. Nullability remains a separate question. |
| [Subquery predicates](docs/spark-sql-iceberg-parity.md) | G3-E8-NULL's UPDATE half stays refused. |

## Delivered capabilities

Embedded Rust execution through DataFusion, native SQL and DataFrames, the Spark
facade and Iceberg integration are available. Format-v3 core is rated
**HARDENED-NARROW**. Nanosecond columns and struct writes remain **EXPERIMENTAL**.

## Deferred capabilities

[Later milestones](ROADMAP.md) cover production cutover, routing changes, owned
execution, server and distributed operation. The [release plan](task/roadmap/epic-term/release-roadmap-2026-08-29.md)
retains version-specific commitments.
