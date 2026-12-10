# map — python/repark-parity/src/repark_parity/icematrix/data

## Purpose

The Iceberg parity matrix's cell sources, recorded Spark answers, overrides and committed matrices.
The cells are the 842-cell September inventory; the Spark answers are the 2026-12-10 live run on
Spark 4.1.2 + Iceberg 1.11.0. Procedure:
[../../../../../../.agents/skills/ice-parity-matrix/SKILL.md](../../../../../../.agents/skills/ice-parity-matrix/SKILL.md).

## Contents

| Path | Holds |
|---|---|
| `cells/<family>.py.gz` | the eleven family sources; 842 cells |
| `spark.jsonl.gz` | 842 Spark 4.1.2 + Iceberg 1.11.0 answers, sorted-key ASCII JSON lines, each with `family` and `source_sha256` |
| `overrides.json` | 19 entries: `verdict` or `normalise`, `why`, `ruling`, `record`, and `registry` where the reason cites a row |
| `matrices/<date>-<sha8>.json.gz` + `.md` | one matrix: every cell's verdict, and its counts and splits |
| `checksums.json` | the SHA-256 of every file above; `check-corpus` fails on a difference; `ingest` and `checksums` rewrite it |

Committed: the first matrix, 2026-12-10 at `a93d0bedc`, release-fast: EQUAL 704, DIFFERENT 1,
REFUSED-REGISTERED 5, SPARK-CANNOT 132 (99.2 % of the 710 cells Spark answers).

## Provenance and the rules applied when it was stored (2026-12-10)

- **Cell sources.** The 2026-10-27 copy of the 2026-09-19 inventory harness, unchanged since the
  September recording except the two edits below.
- **Spark answers.** The 2026-12-10 live run (Spark 4.1.2, Iceberg 1.11.0 runtime, `local[1]`, nine
  runs) at main `a93d0bedc`, converted: wall time dropped, warehouse root to `<wh>`, the `owner`
  property's user name to `<user>`, two step texts cut mid-path at 160 characters scrubbed, titles
  and family added.
- **Edits to the sources.** `proc` — the `P-RTP-*` target prefix is the fixed `/nc-rtp-target/`,
  with no machine directory; `edge` — the four `E-TZ-*` cells set `America/Toronto` (same rules
  for their 2024 instants). A live Spark run of both families on 2026-12-10 through `run` agreed
  with the stored answers on all seven edited cells, raw except `P-RTP-DEFAULT` (equal under its
  U2 staging-id rule).
- **Bytes** (recomputed with `du -b`): cells 43,644 (11 files); `spark.jsonl.gz` 52,696;
  `overrides.json` 8,087; first matrix 35,576 + 3,952; `checksums.json` 1,375; total 145,330.
- **Overrides with no ruling found in the records:** `CAT-EXPLAIN`, `SC-SET-SQL-SNAPSHOT-PROP`,
  `R-METRICS-ALL-TYPES`. `P-RTP-DEFAULT`'s source cited a ruling R6 2026-09-23 that no record
  holds; it rests on U2 in `task/roadmap/mid-term/v1-5-0-remainder-spec-2026-09-23.md`.

## Pointers

- Up: [../map.md](../map.md)
- The registry the verdicts cite: [../../../../../../docs/spark-sql-iceberg-parity.md](../../../../../../docs/spark-sql-iceberg-parity.md)
