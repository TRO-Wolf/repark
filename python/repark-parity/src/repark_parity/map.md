# map — python/repark-parity/src/repark_parity

CC-2 slice complete: comments and docstrings condensed; oracle discriminators, pins, mutation payloads, and safety contracts kept byte-exact; history narration deleted.

## Purpose

The `repark_parity` package — the parity comparison core. See [../../map.md](../../map.md).

## Contents

- [date_spine.py](date_spine.py) checks calendar fields independently of either engine.
- [silver.py](silver.py) retains the creator’s final lineage finding on snapshot reuse and compares private Spark exports for the
  [silver dimensions review](../../../../docs/cutover/silver-exposure.md).
- [iceberg_evidence.py](iceberg_evidence.py) checks G8 records offline, including [snapshot counts](../../../../docs/cutover/branch-merge-2026-12-21.md).

- [safety/](safety/map.md) runs M0 against an isolated wheel with independent Iceberg readback.

- `compare.py` — `assert_frames_equal` + `FrameMismatchError` (null-aware, order-insensitive Arrow
  comparison). The schema signature is `(name, type, nullable)` per field — **field nullability is
  part of the parity contract** (Spark's non-null guarantees, e.g. `coalesce` with a non-null
  fallback / `row_number`, are reproduced by the engine; verified empirically to keep every existing
  parity case green — closes the residual that nullability was ignored). **G18:** order-insensitive
  path accepts nested list/struct/map columns via total canonical row keys + map entry
  normalization; flat schemas keep the historical `sort_by` path (no golden re-record).
- `sql.py` — dependency-free, quote-only SQL escaping for standalone parity benchmarks.
- `_hang_guard.py` — the pytest plugin that names, dumps and ends a hung test; see [the CI hang guard](../../../../docs/perf/ci-hang-guard-2026-12-24.md).
- [recorder/](recorder/map.md) — the Spark recorder (engine unit F6a): requests in, answers in the one
  stored form with provenance and a digest, read by `crates/repark-testkit`.
- [scoreboard/](scoreboard/map.md) — the Spark-door scoreboard harness (2026-11-27): replay a package
  against the recorded Spark 4.1.2 answers of the 2026-11-21 audit corpus, score and compare.
- [icematrix/](icematrix/map.md) — the Iceberg parity matrix harness (2026-12-10): run the 842 cells
  on Spark 4.1.2 + Iceberg 1.11.0 or a RePark package over local catalogs, give each cell one
  verdict, compare two matrices.
- [icegolden/](icegolden/map.md) — the golden metadata recorder (2026-12-22): run a fixed Iceberg script
  on a wheel, decode every file without RePark, compare two recordings or check the committed baseline.
- `__init__.py` — public exports, plus a checkout-only `__path__` graft: when a `fixtures/`
  directory exists beside `src/`, it joins the package path so `repark_parity.torture`
  resolves to [../../fixtures/torture/map.md](../../fixtures/torture/map.md). The
  wheel never ships `fixtures/`, so the graft is a no-op there; the card's module path and
  `python -m repark_parity.torture` CLI spelling hold without a `pyproject.toml` edit.
  `py.typed` — typed marker.

## Pointers

- Up: [../../map.md](../../map.md)

## Debug

First checks: `PYTHONPATH=python/repark-parity/src pytest python/repark-parity/tests -q`.
Escalate to: [../../map.md#debug](../../map.md).
