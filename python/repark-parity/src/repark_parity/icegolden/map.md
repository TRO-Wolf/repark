# Golden Iceberg metadata

Run one fixed script of Iceberg statements on a RePark wheel, record a canonical form of every
file it writes, and compare two recordings exactly. Use it before and after moving Iceberg write
code: a mechanical change must leave the recording equal. It detects change. It does not decide
which engine is right. The [safety suite](../safety/map.md) and the
[parity matrix](../icematrix/map.md) do that, and the committed Spark reference below keeps the
known differences in sight.

The first use, its results and its limits are in the
[December 22 note](../../../../../docs/cutover/golden-metadata-2026-12-22.md).

## Run

`make safety-setup` prepares the locked environment once. Every table is local and disposable.

```sh
export WHEEL=/absolute/path/to/repark-version-platform.whl
make golden-check
make golden-check LEVEL=logical OUT=/absolute/path/to/recording.json.xz
```

The other commands run as
`PYTHONPATH=python/repark-parity/src scratch/safety/venv/bin/python -m repark_parity.icegolden`.

| Command | Result |
|---|---|
| `record --wheel W --out FILE` | Record a wheel. `--only refs,audit` selects tables by name prefix. |
| `compare LEFT RIGHT` | Compare two recordings. Exit 1 on a difference. `--common` compares only the tables that both hold. |
| `check --wheel W` | Record a wheel, list its differences from Spark, then compare it with the baseline. Only the baseline decides the exit code. |
| `record --wheel W --baseline --commit SHA` | Replace the committed baseline. Review every changed step first. |
| `record --engine spark --baseline` | Replace the Spark reference. Needs `SPARK_ICEBERG_JAR` and Java 17 or 21, takes about 5 minutes and runs on one core. |

`--level exact` compares everything. `--level logical` compares the outcome of each step, the
current schema, partition spec and sort order, the kind of each ref, its snapshot operations from
the root, and its rows. Use it for a change that is allowed to write other files.

## Script

[script.py](script.py) holds 67 tables and one recorded step per statement. The names say what
they cover: `write-<layout>-v<format>-<mode>`, `refs`, `audit`, `empty`, `schema`, `spec`,
`maintenance`, `scale`, `replace`, `failure`, `frame` (DataFrame writers), `types`, `settings`,
`lineage` and `native` (the native SQL door). Layouts are unpartitioned, identity, bucket,
truncate, days, and identity with bucket. Modes are copy-on-write and merge-on-read.
`{snap3}` in a statement is the third snapshot of the table.

A changed script needs both committed recordings again. A test compares the recorded statements
with the script.

## What a step records

- the outcome, or the error condition and its first line
- the whole table metadata JSON
- the header, schema and records of each new manifest list and manifest
- the footer of each new Parquet file, a digest of its rows, and the footer of each Puffin file
- for each new delete file, the count and a digest of the rows that it removes from each data file
- the rows visible on every branch and tag, with row IDs and sequence numbers for format version 3
- files that the step removed, files that nothing references, and files that a DROP left

`findings` lists contradictions: a file changed in place, a manifest that miscounts its file, or
an engine read that disagrees with the files. A committed recording may have none.

## Independent decoding

[decode.py](decode.py) reads manifests with fastavro, chosen because it shares no code with
RePark or its Rust Avro library, returns the writer schema with its Iceberg field IDs, and
installs as one locked wheel. PyArrow reads Parquet. Puffin files and deletion vectors are
decoded here, including the checksum. [rows.py](rows.py) builds the rows of a snapshot from those
files alone: it applies position deletes and deletion vectors by sequence number and maps columns
by field ID. The engine's own answer for every ref is then compared with that result.

## Canonical form

| Value | Recorded as |
|---|---|
| Snapshot ID | `S1`, `S2`, by sequence number |
| Table UUID | `U1`, so that a replaced identity shows |
| Data, position delete and deletion vector files, manifests, statistics | `D1`, `P1`, `V1`, `M1`, `X1`, with the partition folder kept |
| Other UUIDs, file counters, warehouse path, user name | `<uuid>`, `<n>`, `<table>`, `<user>` |
| Clocks | whether they repeat the commit time of a snapshot |
| Sizes and offsets | the number for a data file of an append, otherwise whether it agrees with the file |
| Deleted positions | the deleted rows |

Manifest lists, logs, schemas and specs keep their order. Manifest entries are sorted by content,
because the engine orders them, and the rows inside a rewritten file, by random file name.

The recorder uses one partition, one scan and one write task per session. The recording does not
depend on the number of processors. It does not cover concurrent writers.

## Files

| File | Responsibility |
|---|---|
| `script.py` | The tables and statements |
| `record.py` | Run the script on an installed wheel or on Spark |
| `observe.py` | Find what each step added, removed or left, and check it |
| `canon.py` | Ordinals and the canonical form |
| `decode.py`, `rows.py` | Independent readers |
| `compare.py` | Exact and logical comparison and the report |
| `store.py` | Compressed recordings and their digests |
| `cli.py`, `__main__.py` | Commands |
| `data/manifest.json` | Origin and SHA-256 of both committed recordings |
| `data/staging.json.xz` | The baseline |
| `data/spark.json.xz` | The logical form of the same script on Spark 4.1.2 with Iceberg 1.11.0 |
| `__init__.py` | Empty; it makes the directory an importable package |

Tests: [ice_golden](../../../tests/ice_golden/map.md). Up: [package map](../map.md).
