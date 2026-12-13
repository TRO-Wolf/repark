---
name: ice-parity-matrix
description: >-
  Measure RePark's Iceberg surface against Spark 4.1.2 with the Iceberg 1.11.0
  runtime on the 842-cell parity matrix: replay a RePark package against the
  recorded Spark answers, give every cell one verdict, print the counts and the
  split by family, and compare two matrices cell by cell to list what moved and
  every cell that left EQUAL. Reach for it to put a measured number on Iceberg
  parity, before and after an Iceberg fix campaign, to check that a branch moves
  no cell off EQUAL, or to re-record the Spark answers live. Do not use it for
  Glue, S3 Tables, REST or Hive catalogs, AWS, performance, concurrency or
  expression semantics inside DML, and do not use it for the Spark door's
  non-Iceberg surface; that is spark-door-scoreboard.
---

# Iceberg parity matrix

A statement-level measurement of the Iceberg surface (reads, each kind of write, DDL, procedures,
metadata tables, time travel, table properties, views, types, catalogs) against Spark 4.1.2 with
the Iceberg 1.11.0 runtime, on local catalogs. The matrix has 842 cells; each runs on both engines
and gets one verdict. A replay runs only the RePark half against the recorded Spark answers, so it
needs a built package but no JVM. The harness is
[python/repark-parity/src/repark_parity/icematrix/](../../../python/repark-parity/src/repark_parity/icematrix/cli.py);
its data (cell sources, Spark answers, overrides, committed matrices) is under its `data/`.

**The matrix JSON is the fact; this skill is the sequence.** Every number below is dated and
points at a committed file. Read the numbers from the file, not from here. First committed
matrix: [2026-12-10 at `a93d0bedc`](../../../python/repark-parity/src/repark_parity/icematrix/data/matrices/2026-12-10-a93d0bed.md).

## 1. Scope

**It measures**, per cell, one statement shape against an empty in-memory catalog `sc` or a
Hadoop catalog `hc`: the rows a query returns, the table metadata after a write (schema, spec,
sort order, properties, refs, snapshot summaries), procedure output, metadata-table rows and
refusals. Spark runs `local[1]`, session zone UTC unless the cell sets one, shuffle partitions 4.

**It does not cover:**

- Catalogs that need a network: Glue, S3 Tables, REST, Hive. Local catalogs only.
- Expression semantics inside DML (casts, NaN, case, decimal writes): one shape per cell, at
  statement level. The open v2 and v3 audit cards sit there.
- Concurrency and commit retries, `migrate` and `snapshot`.
- Surface added or found since 2026-09-19: the cells are the September inventory's
  ([ice-parity-inventory-2026-09-19.md](../../../task/roadmap/mid-term/ice-parity-inventory-2026-09-19.md)).
  Only 22 cells use format version 3.
- Error classes: a SPARK-CANNOT cell checks only that both engines refuse.

## 2. Prerequisites

- **Comparison** (`compare`, `summary`, `diff`, `agree`, `cells`, `check-corpus`): Python 3.12 with
  `python/repark-parity/src` on `PYTHONPATH`. Standard library only: no pyarrow, no JVM, no package.
- **RePark half**: an interpreter where `import repark` loads the package under test:
  `PYTHONPATH=<pkg>:python/repark-parity/src`. Print `repark._native.__file__` once to check.
- **Spark half**: PySpark 4.1.2, Java 17, the runtime jar
  `iceberg-spark-runtime-4.1_2.13-1.11.0.jar` (`--iceberg-jar` or `SPARK_ICEBERG_JAR`),
  `SPARK_LOCAL_IP=127.0.0.1`, `PYSPARK_PYTHON` set to the same interpreter. Measured 2026-12-10:
  about 8 minutes for all 842 cells on one core.
- The package imports no pydantic, because the Spark interpreter has none.

## 3. Commands

`python -m repark_parity.icematrix <command>`:

| Command | Does |
|---|---|
| `run --engine spark\|repark --families F... --out A.jsonl --root DIR` | run the families' cells in one session; answers go to a new JSON-lines file, tables under `DIR/wh/` |
| `compare --repark A.jsonl... [--spark ...] --out M.json.gz --date --commit --profile` | give every cell its verdict; `--spark` defaults to the committed answers |
| `summary M` | counts, EQUAL as a share of all cells and of the cells Spark answers, splits by family, group, surface and format version |
| `diff BASE HEAD` | what moved between two matrices, and every cell that left EQUAL |
| `agree A B [--families F...]` | two answer sets of one engine: the same, equal after the overrides, unlike only in `layout.` keys, or different |
| `cells [--families F...]` | list the cells |
| `check-corpus` | checksums, 842 unique ids, every family, answers bound to their source, overrides, registry rows |
| `ingest A.jsonl... [--replace]` | store a whole Spark recording as the committed answers |
| `checksums` | rewrite `data/checksums.json` after filing a matrix |

A cell family is one stored source, `data/cells/<family>.py.gz`. The Spark answers were recorded in
nine runs, each in its own session: `core` (`ddl read write`), then `proc`, `props`, `misc`, `deep`,
`dfmerge`, `edge`, `extra`, `codec`. Replay in the same nine runs.

## 4. A replay

```bash
export PYTHONPATH=<pkg>:python/repark-parity/src
out=<scratch>/replay; mkdir -p "$out"
for run in "core ddl read write" proc props misc deep dfmerge edge extra codec; do
  set -- $run; name=$1; [ $# -gt 1 ] && shift
  python -m repark_parity.icematrix run --engine repark --families "$@" --out "$out/$name.jsonl" --root "$out"
done
python -m repark_parity.icematrix compare --repark "$out"/*.jsonl --out "$out/matrix.json.gz" \
  --date <UTC date> --commit <sha> --profile <profile>
python -m repark_parity.icematrix diff \
  python/repark-parity/src/repark_parity/icematrix/data/matrices/2026-12-10-a93d0bed.json.gz "$out/matrix.json.gz"
```

The `diff` line `left EQUAL: 0` is the regression check. A cell that left EQUAL is a card line with
the matrix row's `diff` (both answers after normalising) as its evidence. Measured 2026-12-10 on a
release-fast package: two replays gave the same verdict on every cell; `agree` found their answers
the same on 832 cells, equal after the overrides on 9, unlike only in `layout.` keys on 1
(`W-MERGE-NON-EQUI`), different on 0.

## 5. A live Spark recording

Run the same nine runs with `--engine spark` (each in a fresh JVM), then compare each run with the
committed answers: `agree <run>.jsonl python/repark-parity/src/repark_parity/icematrix/data/spark.jsonl.gz --families <its families>`.
Expect differences only in the thirteen cells of section 7, each `normalised` except
`L-CTAS-SOURCE` and `P-RDF-PARTIAL-PROGRESS` when their order flips. Any other cell is a Spark or
cell change: find it before you store anything. To store a whole recording: `ingest --replace`
with all nine files, then `check-corpus`.

## 6. Filing

- **A matrix:** `compare --out data/matrices/<date>-<sha8>.json.gz --markdown data/matrices/<date>-<sha8>.md`,
  then `checksums` and `check-corpus`. The matrix carries its date, commit, package profile, the
  Spark answers' file digest and the registry's and overrides' SHA-256.
- **A changed cell:** edit the family source and store it gzipped; its SHA-256 changes, and
  `compare` and `check-corpus` refuse every answer of that family until it is re-recorded.
- **An override:** an entry in `data/overrides.json` needs `why`, the `ruling` and the `record`
  that holds it (a repository path), and exactly one of `verdict` (EQUAL or SPARK-CANNOT) and
  `normalise`. Only the owner adds one; a builder never does.

## 7. Verdicts and determinism

| Verdict | Meaning |
|---|---|
| EQUAL | both answer and every observation is equal after the cell's normalise rules; `layout.` keys (file counts) may differ |
| DIFFERENT | an observation differs, or RePark answers where Spark refuses |
| REFUSED-REGISTERED | Spark answers, RePark refuses, and a registry row in [docs/spark-sql-iceberg-parity.md](../../../docs/spark-sql-iceberg-parity.md) covers it (named in the error, or a non-FIXED row the cell names) |
| REFUSED-UNREGISTERED | Spark answers, RePark refuses, no open row covers it |
| NOT-PARSED | as above, and RePark's error is a parse error |
| SPARK-CANNOT | Spark refuses (both refuse, or an override) |
| NOT-MEASURED | an answer is missing |

The percentage of the cells Spark answers leaves out SPARK-CANNOT and NOT-MEASURED. The registry is
read from the checkout, so a renamed or closed row moves a REFUSED-REGISTERED cell.

**Thirteen Spark answers change from run to run** (the September recording against the 2026-12-10
live run). The comparison treats them so:

| Cells | What changes | Treatment |
|---|---|---|
| `P-ANCESTORS-OF`, `P-ANCESTORS-OF-ID`, `P-POS-ANCESTORS` | commit wall-clock in epoch ms | `epoch_ms_rank:1`, ruling U2 |
| `P-CHERRYPICK-WAP`, `P-PUBLISH-CHANGES` | raw snapshot id or its `S<n>` label | `snapshot_ref`, ruling U2 |
| `P-TABLE-STATS-*` (3), `P-PART-STATS-*` (2) | the `<snapshot>-<uuid>` of the statistics file | `stats_file`, ruling U2 |
| `P-RTP-DEFAULT` | the `copy-table-staging-` directory id | `staging_id`, ruling U2 |
| `P-RDF-PARTIAL-PROGRESS` | partial-progress commit order | `commit_order`, ruling C-3 |
| `L-CTAS-SOURCE` | which new row gets which `_row_id` | none: it stays DIFFERENT |

`L-CTAS-SOURCE` is the self-read row-id order that ruling C-5 covers for `L-INSERT-OVERWRITE`; on
2026-12-10, 4 of 5 fresh Spark JVMs gave ids 4,5,6,7 to rows 101..104 and 1 gave 5,6,7,4, which is
RePark's answer and the committed one. Whether C-5 extends to it is the owner's decision.

## 8. Pitfalls

- **One session per recording run.** `core` runs `ddl`, `read` and `write` together; replay it the same way.
- **Answers are never overwritten.** `run` refuses an existing `--out`, writes `.partial` and renames
  when whole. It wipes `<root>/wh/<engine>-<name>` at start.
- **Scrubbing.** Answers hold the warehouse root as `<wh>` and the OS user name (the `owner`
  property) as `<user>`, on both engines. `ingest` and `check-corpus` refuse any other absolute
  machine path.
- **Two families differ from the September sources.** The `P-RTP-*` target prefix is `/nc-rtp-target/`,
  a string only; nothing is written there. The four `E-TZ-*` cells set `America/Toronto`, whose
  rules equal the zone recorded in September for every 2024 instant they use. A 2026-12-10 live run
  of both families agreed with the committed answers on all seven edited cells, raw except
  `P-RTP-DEFAULT`, which agreed under its staging-id rule.
- **RePark's file layout varies.** `W-MERGE-NON-EQUI` wrote one or two data files from run to run
  on 2026-12-10; `layout.` keys never decide a verdict, and `agree` lists such cells as `layout`.
- **Timing cells** sleep about one second between commits; a loaded machine slows them but keeps
  their order.
- **Python-side time** is UTC: `run` sets `TZ=UTC` before any session starts.

## 9. Reporting

Quote the matrix file: the counts, EQUAL of all cells and of the cells Spark answers, the date,
commit and package profile, and the `diff` against the last committed matrix. The card for this
harness is [ice-parity-matrix-1-card-2026-12-10.md](../../../task/roadmap/mid-term/ice-parity-matrix-1-card-2026-12-10.md).
