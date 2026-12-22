# map — python/repark-parity/src/repark_parity/icematrix/data

## Purpose

The Iceberg parity matrix's cell sources, recorded Spark answers, overrides and committed matrices.
The cells are the 842-cell September inventory and, of 2026-12-22, the 54 `v3` and the 67 `local`
cells. The Spark answers are the 2026-12-10 live run and, for `v3` and `local`, live runs of
2026-12-22, all on Spark 4.1.2 + Iceberg 1.11.0.

## Contents

| Path | Holds |
|---|---|
| `cells/<family>.py.gz` | the thirteen family sources; 963 cells |
| `spark.jsonl.gz` | 963 Spark 4.1.2 + Iceberg 1.11.0 answers, sorted-key ASCII JSON lines, each with `family` and `source_sha256` |
| `overrides.json` | 19 entries: `verdict` or `normalise`, `why`, `ruling`, `record`, and `registry` where the reason cites a row |
| `matrices/<date>-<sha8>.json.gz` + `.md` | one matrix: every cell's verdict, and its counts and splits |
| `checksums.json` | the SHA-256 of every file above; `check-corpus` fails on a difference; `ingest` and `checksums` rewrite it |

Committed: the first matrix, 2026-12-10 at `a93d0bedc`, release-fast: EQUAL 704, DIFFERENT 1,
REFUSED-REGISTERED 5, SPARK-CANNOT 132 (99.2 % of the 710 cells Spark answers).

Committed since: 2026-12-22 at `9f29821d`, the hosted `ci` profile wheel: EQUAL 743, DIFFERENT 13,
REFUSED-UNREGISTERED 2, REFUSED-REGISTERED 5, SPARK-CANNOT 133 (97.4 % of the 763 cells Spark
answers). None of the 842 older cells moved. The share fell because the new cells find more. The
newest matrix must hold every cell. An older one may lack cells that were added after it.

The newest is 2026-12-22 at `dbcfb211`, the hosted `ci` profile wheel of the local-catalog change: EQUAL 804,
DIFFERENT 13, REFUSED-UNREGISTERED 2, REFUSED-REGISTERED 11, SPARK-CANNOT 133 (96.9 % of the 830 cells
Spark answers). None of the 896 older cells moved.

## The `local` family (2026-12-22)

67 cells for a `type=hadoop` catalog over a local directory: 31 statements by name in a session that did not
create the table, 6 lists, 6 cells with two open sessions, 20 damaged directories and 4 creations. A
second session is `newSession()` on both engines, and Spark's has the table cache off, because the
default cache serves old rows for up to 30 seconds. Two live Spark runs in fresh JVMs gave the same
bytes. 61 are EQUAL. Six are refused with a registered reason: `LC-ESCAPE`, `LC-DAMAGED-GAP-WRITE` and
`LC-ABSENT-NAMESPACE` by `HADOOP-LOCAL-DISCOVERY-1`, and the three `LC-NESTED-*` by `NS-2`. The wheel
before the change answered 3 of the 67. A refusal is recorded as its reason, such as `refused: not found`,
because the texts differ between the engines. A `CREATE` or `DROP NAMESPACE` is recorded as `done`, because
RePark's result frame for these statements has one empty row and Spark's has none. The measurements behind
the cells are in [the design](../../../../../../docs/design/local-catalog-discovery.md).

## The `v3` family (2026-12-22)

54 cells for format version 3, which had 22: 29 for deletion vectors, 18 for row lineage and 7 for
nanosecond timestamps. Two live Spark runs in fresh JVMs gave the same answer to every cell. Five
RePark runs did too. No cell has an override. 39 are EQUAL and one is refused by both engines.

| Cells | RePark | Spark |
|---|---|---|
| `V3-DV-DELETE-NO-MATCH`, `V3-DV-DELETE-SAME-ROW` | A row-level DELETE that matches nothing commits no snapshot | Commits an empty `overwrite` |
| `V3-DV-UPDATE-NO-MATCH` | An UPDATE that matches nothing commits no snapshot | Commits an empty `overwrite` |
| `V3-DV-MERGE-ONLY-ADDS` | A merge-on-read MERGE that only adds rows is labelled `overwrite` | `append` |
| `V3-RL-UPGRADE-UPDATE` | After an upgrade from version 2 and an UPDATE, the updated row gets the first row ID | Row IDs follow the order in the file |
| `V3-RL-REWRITE-MANIFESTS` | `rewrite_manifests` keeps every row ID | Gives every row a new ID |
| `V3-RL-BRANCH` | Refuses `_row_id` on a branch (`V3-ROWID-2`) | Answers |
| `V3-RL-FILTER` | Refuses a filter on `_row_id`, `Field _row_id not found in schema` | Answers |
| six `V3-NS-*` cells | Creates, writes and partitions by `timestamp_ns` and `timestamptz_ns` | Refuses the type name |

Rows are the same wherever both engines answer. The nanosecond cells are DIFFERENT because Spark
4.1.2 has no nanosecond type. They record what RePark accepts beyond Spark.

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
- **Bytes on 2026-12-10** (recomputed with `du -b`): cells 43,644 (11 files); `spark.jsonl.gz` 52,696;
  `overrides.json` 8,087; first matrix 35,576 + 3,952; `checksums.json` 1,375; total 145,330.
- **The `v3` answers** joined the stored file through `ingest`, which checked that every older
  answer still matches its source. The 842 older lines are unchanged.
- **Overrides with no ruling found in the records:** `CAT-EXPLAIN`, `SC-SET-SQL-SNAPSHOT-PROP`,
  `R-METRICS-ALL-TYPES`. `P-RTP-DEFAULT`'s source cited a ruling R6 2026-09-23 that no record
  holds; it rests on U2 in `task/roadmap/mid-term/v1-5-0-remainder-spec-2026-09-23.md`.

## Pointers

- Up: [../map.md](../map.md)
- The registry the verdicts cite: [../../../../../../docs/spark-sql-iceberg-parity.md](../../../../../../docs/spark-sql-iceberg-parity.md)
