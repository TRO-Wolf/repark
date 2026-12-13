# map — python/repark-parity/src/repark_parity/icematrix

## Purpose

The Iceberg parity matrix harness (ICE-MATRIX-1, 2026-12-10): run the 842 cells on Spark 4.1.2 +
Iceberg 1.11.0 or on a RePark package over local catalogs (`sc` in-memory, `hc` Hadoop), give every
cell one verdict against the recorded Spark answers, print the counts and splits, and compare two
matrices cell by cell. Ported from the 2026-10-27 scratch harness with its verdict rules kept. The
procedure is
[../../../../../.agents/skills/ice-parity-matrix/SKILL.md](../../../../../.agents/skills/ice-parity-matrix/SKILL.md);
the data and its provenance are [data/map.md](data/map.md).

Run it as `PYTHONPATH=python/repark-parity/src python -m repark_parity.icematrix <command>`; the
engine half needs the engine's interpreter on that path too.

## Contents

| File | Role |
|---|---|
| `cli.py`, `__main__.py` | the commands: `run`, `compare`, `summary`, `diff`, `agree`, `cells`, `check-corpus`, `ingest`, `checksums` |
| `cells.py` | the eleven family names, the nine recording runs, loading a stored family source through the `harness.cell` shim (`RegisterCell`), the source SHA-256 |
| `runner.py` | the engine half: the two sessions, `norm`, `err_info`, the `Ctx` handle the cell bodies call, `run_cell`, `run_families` (one session per run, JSON lines, `.partial` then rename) |
| `verdict.py` | the registry read from `docs/spark-sql-iceberg-parity.md`, the six normalise rules, `classify`, `matrix_row`, `check_bound`, `build_matrix` |
| `summary.py` | the percentages, the splits (family, group, surface, format version), `compare_matrices`, `agree` |
| `store.py` | JSON-lines and gzip I/O with a fixed header, the checksum manifest, the machine-path refusal |
| `corpus.py` | `check_corpus`, `override_problems`, `cited_rows`, `ingest` |
| [data/](data/map.md) | the cell sources, the Spark answers, the overrides, the matrices |

## Invariants and reasons

- **The cells are data.** Each family is its September source, gzipped, run through `exec` with a
  `harness` shim; storing them as source keeps every cell body byte-for-byte as recorded, and the
  nested closures and long lines in them never meet the repository's Python gates.
- **The engine imports no pydantic.** `run` executes in the Spark interpreter, which has none; the
  whole package uses the standard library only.
- **Binding.** Every answer carries its family source's SHA-256; `compare`, `ingest` and
  `check-corpus` refuse an answer recorded against another source, so a changed cell forces a
  re-recording of its family.
- **Verdict order** is the source's: verdict override, missing answer, both refuse, RePark accepts
  what Spark refuses, RePark refuses (parse error, then a row in the message, then a non-FIXED row
  the cell names), then observations after normalising; `layout.` keys alone keep a cell EQUAL.
- **Scrubbing.** Answers hold the warehouse root as `<wh>` (also before the 160-character step cut)
  and an exact OS user name as `<user>`, on both engines, so a scrub never changes a verdict.
- **Never overwrite.** `run` and `compare` refuse an existing output; `ingest` needs `--replace`.

## Pointers

- Up: [../map.md](../map.md)
- Tests: [../../../tests/ice_parity_matrix/](../../../tests/ice_parity_matrix/) (linked from
  [../../../map.md](../../../map.md): the tests map is at its line ceiling)
