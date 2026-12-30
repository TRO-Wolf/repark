# MERGE-SOURCE-READ-TWICE-1 — a MERGE evaluates its source once for each pass, up to five times; a source that changes between two reads stores an id twice or loses updates

**Rating: proposed S1 (the orchestrator; not yet rated by the owner).** A MERGE evaluates the query in its USING
clause once for each of its passes. Where a later evaluation returns other rows than the first, the statement
stores a row whose key is already in the target, or loses updates and deletes, with no error. A live Postgres
table that another connection writes to during the MERGE, a folder of files that grows, and a query with a
`LIMIT` and no order are such sources. The published 1.5.13 has it. Reading Postgres into Iceberg is one of this
project's reference workloads.

**Date:** 2026-12-25. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** the independent review of
#1718, on its own tables. **Measured:** 2026-12-25, first by the orchestrator, then by a design unit that built
nothing (`claude-opus-5-5`), on the 1.5.13 from PyPI, on the hosted wheels of `staging`'s product code before and
after #1718 (`0333c31d4`, `8f1736fda`), against Spark 4.1.2 with the Iceberg 1.11.0 runtime, live. Raw outputs
are outside the tree, in the orchestrator's plan folder (`results/merge-limited-source`, `results/ms0`).

**Status:** open. The cure is designed and its build unit is running.

## The mechanism, counted and read

Counted by the bytes each statement reads, an instrument shown right on control queries first, and by the
statement log of a Postgres source:

| Statement | evaluations of the source |
|---|---|
| upsert into a merge-on-read table | 3 |
| a MERGE with one clause, merge-on-read | 2 |
| a lone `WHEN NOT MATCHED BY SOURCE` clause | 1 |
| each further insert clause | one more |
| upsert into a copy-on-write table | 4 |
| update or delete alone, copy-on-write | 3 |
| `mergeInto` on the DataFrame door | one fewer than the SQL statement |

Two mechanisms follow from it:

- **An id stored twice.** The first evaluation is a bounds query, `SELECT min(key), max(key)` of the source. It
  narrows the scan of the target, which every later pass shares, to that key range. A key that a later evaluation
  returns outside the range finds no target row, so it is inserted again and its matching row is not updated. With
  that pass off (`repark.merge.scan-pruning=false`), and on the DataFrame door, which never runs it, no id was
  stored twice in 110 runs each.
- **Updates and deletes lost.** The remaining passes still disagree with each other when the source changes.

A third wrong value needs no changing source: `current_timestamp()` gives two values in one MERGE, one on the
updated rows and one on the inserted rows (9 to 24 ms apart as a source column, 16 to 96 ms apart in the
assignments), where Spark gives one.

The roadmap intake of 21 August listed the repeated planning as plausible (its M17); it is now measured. Its M18,
that the affected files are resolved against the current snapshot and not a pinned one, is refuted by reading: the
files resolve against the pinned snapshot id.

## The class

Merge-on-read target, five runs a cell. A run is right when no id is in the target twice, no row is inserted on an
id the target held, and updated plus inserted rows equal the source's rows.

| Source | Spark at 16, 4 and 1 processors | RePark at 16, 4 and 1 processors |
|---|---|---|
| a `LIMIT`, ties under a limit, `collect_list`, a `DISTINCT` or a join under a limit | 5 of 5 | at most 1 of 5, at most 1 of 5, 5 of 5 |
| `rand()`, `uuid()`, `row_number()`, `ORDER BY id` | 5 of 5 | 5 of 5 |
| `TABLESAMPLE`, `first`, `any_value` | 5 of 5 | refused by name |

RePark is right on `rand()` only because its unseeded `rand()` returns the same rows on every evaluation and in
every run, which is itself a difference from Spark. With a copy-on-write target Spark stores an id twice itself,
so it is the reference for merge-on-read only.

Sources that change while the statement runs, ten runs each:

| Source | right |
|---|---|
| a Postgres table read through the connector, a second connection committing rows during the MERGE | 0 of 10, with 4,334 to 9,000 ids stored twice in each run |
| a folder of Parquet files that gains files | 0 of 10 |
| an Iceberg table that is committed to during the MERGE | 10 of 10: the passes share one snapshot |

The stored rows of three wrong statements, read back by Spark from the same files, are the same wrong rows. A
later MERGE on those ids raises no cardinality error and leaves the duplicates.

`INSERT … SELECT`, CTAS and the REPLACE forms evaluate their source once. `INSERT OVERWRITE … SELECT` evaluates it
twice; the second is a probe for emptiness, and the stored rows were right in 5 of 5 runs.

## Until it is repaired

Each right in 50 of 50 runs, and the first two in 10 of 10 on the live Postgres source: the source cached and
materialized by an action first; the source written into a table first; `createDataFrame(collect())`;
`localCheckpoint`. A source sorted on a unique key, and a key range, were right in every run of the first
measurement.

## Repair

Decided by the orchestrator on 2026-12-25 from the design unit's four cures: the source is evaluated once for a
statement and held, in memory up to a bound and on disk above it; the key range and the clock are taken from that
one evaluation; a source that provably cannot change (every leaf an Iceberg scan pinned to one snapshot or an
in-memory table, and nothing above them whose rows depend on the evaluation) is not held. Holding every source
measured 1.6 to 1.85 times the wall time with a cached source and 1.09 to 1.21 times with a staged one, on a
plain Iceberg source that is right today, which is why the exemption is part of the repair. Not chosen: a refusal
of such sources by name (42 cells that Spark answers would be refused), and dropping the bounds pass alone (no id
twice, but updates still lost). The memory bound of the hold is a new setting and is reported to the owner, as is
any reference workload that measures more than 3 % slower.

Up: [map.md](map.md).
