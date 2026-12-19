# ICE-MATRIX-1 — the Iceberg parity matrix, its cells, recorded Spark answers and skill, in the repository

**Kind:** measurement tooling, no product change. **Base:** main `a93d0bedc`. **Opened:** 2026-12-10. Since
2026-09-19 the 842-cell matrix measured Spark 4.1.2 + Iceberg 1.11.0 parity from a scratch folder copied forward by
hand, so no record at `main` could reproduce its number. This card closes when its PR merges; later matrices go on
the cards of the units that measure them. It is the matrix half of the ICEBERG-SCOREBOARD-1 follow-up named in
[spark-door-scoreboard-1-card-2026-11-27.md](spark-door-scoreboard-1-card-2026-11-27.md).

## What landed

- The harness, ported with its verdict rules kept:
  [python/repark-parity/src/repark_parity/icematrix/](../../../python/repark-parity/src/repark_parity/icematrix/cli.py)
  (`run`, `compare`, `summary`, `diff`, `agree`, `cells`, `check-corpus`, `ingest`, `checksums`). The registry is
  read from [docs/spark-sql-iceberg-parity.md](../../../docs/spark-sql-iceberg-parity.md) at the checkout.
- The data, 145,330 bytes: the 842 cell definitions as eleven gzipped family sources, the 842 Spark answers of the
  2026-12-10 live run, the 19 overrides each with its ruling and record
  ([overrides.json](../../../python/repark-parity/src/repark_parity/icematrix/data/overrides.json)), and the first
  matrix.
- The procedure: [.agents/skills/ice-parity-matrix/SKILL.md](https://github.com/TRO-Wolf/repark/blob/001729689194107ee15e15350aaa81b59a40ec2c/.agents/skills/ice-parity-matrix/SKILL.md).
- 49 tests that need no JVM and no package, beside the scoreboard's: `python/repark-parity/tests/ice_parity_matrix/`.

## Measured (2026-12-10)

| Matrix | Commit | Profile | EQUAL | of all 842 | of the 710 Spark answers |
|---|---|---|---:|---:|---:|
| [2026-12-10](../../../python/repark-parity/src/repark_parity/icematrix/data/matrices/2026-12-10-a93d0bed.md) | `a93d0bedc` | release-fast | 704 | 83.6 % | 99.2 % |

Counts: EQUAL 704, DIFFERENT 1, REFUSED-REGISTERED 5, SPARK-CANNOT 132; REFUSED-UNREGISTERED and NOT-PARSED 0.

**Port check.** Two RePark replays through `run` against the committed answers gave today's live-run verdicts cell
for cell (842 of 842, reasons included). Their answers were the same on 832 cells, equal after the overrides on 9,
and on `W-MERGE-NON-EQUI` unlike only in file counts (`layout.`), which no verdict reads. A live Spark run of the `proc` and
`edge` families through `run` agreed with the committed answers on 131 of 139 cells raw and on the other 8 after the
overrides; all 8 are among the thirteen cells below.

## Changes from the September sources

- The `P-RTP-*` target prefix lost its machine directory (`/nc-rtp-target/`); it appears in no observation.
- The four `E-TZ-*` cells set `America/Toronto`, which has the same rules as the September zone for every 2024
  instant they use; the live run above agreed raw on all four.
- Answers hold the warehouse root as `<wh>` and the OS user name as `<user>` on both engines, and no wall time.

## Determinism

Thirteen Spark answers changed between the September recording and the 2026-12-10 live run. Twelve compare under
owner rulings already in force (U2: wall-clock ranks, snapshot labels, statistics-file uuids, the staging id; C-3:
partial-progress commit order); [skill section 7](https://github.com/TRO-Wolf/repark/blob/001729689194107ee15e15350aaa81b59a40ec2c/.agents/skills/ice-parity-matrix/SKILL.md) has the
table. The thirteenth is `L-CTAS-SOURCE`.

## Open question for the owner: `L-CTAS-SOURCE`

The one DIFFERENT cell. `INSERT INTO t SELECT id + 100 … FROM t` on a v3 table: rows and the set of `_row_id`s are
equal; which new row gets which id is not. On 2026-12-10, 4 of 5 fresh Spark JVMs gave rows 101..104 the ids
4,5,6,7 and 1 gave 5,6,7,4; RePark gave 5,6,7,4 in 3 of 3 runs, as did the September recording. Ruling C-5 compares
that assignment order-insensitively for `L-INSERT-OVERWRITE` only. Extending it to this cell makes the matrix 705 of
710; the cell stays DIFFERENT until the owner rules.

## What is left

- Cells for the surface the matrix lacks: format version 3 beyond its 22 cells, expression semantics inside DML
  (casts, NaN, case, decimal writes), the catalogs that need a network (Glue, S3 Tables, REST, Hive), concurrency
  and commit retries.
- Three overrides rest on no ruling found in the records: `CAT-EXPLAIN`, `SC-SET-SQL-SNAPSHOT-PROP`,
  `R-METRICS-ALL-TYPES` (their `ruling` and `record` are null). `P-RTP-DEFAULT`'s source also cites a ruling R6 of
  2026-09-23 that no record holds; the spec's U2 covers it.
- SPARK-CANNOT cells compare only that both engines refuse, not the error class.
