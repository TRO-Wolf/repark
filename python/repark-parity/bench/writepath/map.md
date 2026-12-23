# map — python/repark-parity/bench/writepath

## Purpose

The tracked probes behind [docs/perf/iceberg-write-baseline.md](../../../../docs/perf/iceberg-write-baseline.md).
Round 2 of PERF-ICE-WRITEPATH-1 cited these from an untracked `scratch/` directory, so the numbers
in the baseline could not be re-derived from the tree; the round-2 critic filed that, and this
directory is the answer. The timing probes require an optimized build. The grouping-set comparison measures correctness.

## Contents

- [Integer negation](integer-negation-2026-12-19.md) records the setup and
  [104 Spark comparisons](integer-negation-2026-12-19.tsv) for #1628.

- [probe_grouping_sets.py](probe_grouping_sets.py) — local comparison with independent Spark reads.
  The [December 19 reproduction](grouping-sets-2026-12-19.md) records the inputs and wheel identities.
  The [local candidate](grouping-sets-2026-12-19.md#local-candidate) includes
  [24 comparisons](grouping-sets-candidate-2026-12-19.jsonl) and the
  [341-case replay](grouping-sets-replay-2026-12-19.tsv).

- [gen_bed.py](gen_bed.py) — the 1e6-row seven-column bed (seed 42, zstd, 1e5-row row groups),
  the fixture the analysis' `iceberg_write/1000000/*` cells are measured on. Not committed as data:
  the script writes it.
- [probe_cell.py](probe_cell.py) — one cell in one process with a fresh temp warehouse:
  `ctas`, `ctas_partitioned8` or `df_write_parquet_zstd`, one warm-up then N timed statements
  against a fresh table each, printing a JSON row with samples, median, min, spread, the 1-minute
  load at start and end, the resulting data-file count and, since WRITE-DISTRIBUTION-1
  (2026-09-06), the process's RSS peak (`max_rss_kb`). Since WRITE-ORDER-DIST-1 (2026-09-06)
  it also runs `insert_overwrite` (timed overwrite onto a CTAS-built target) and
  `insert_overwrite_ordered` (the same target after `WRITE ORDERED BY (id)`); the target build
  is an untimed `setup`, so the samples hold only the overwrite.
- [run_cells.sh](run_cells.sh) — three passes of the three cells for one build label, then the
  minimum, the per-pass medians and the floor (the spread of the pass medians).
- [probe_grouping.py](probe_grouping.py) — the round-3 refutation: N v3 CTAS over eight UNEQUAL
  source files at a given `target_partitions`, printing the manifest record-count sequence, a hash
  of the `id`-to-`_row_id` map, and how many distinct ones appeared. This is what showed the file
  GROUPING is not a function of the statement.
- [probe_invariant.py](probe_invariant.py) — the same fixture, asserting instead what survives any
  grouping: the manifest ascends by content, `_row_id` tiles it contiguously, the row set and sums
  are invariant. The shape `test_perf_ice_writepath_1.py`'s ordering pin took.

- [gen_orders.py](gen_orders.py) — the source of the DML cells: 15,000,000 orders-shaped rows from
  a `range` query, the same on every run.
- [probe_dml.py](probe_dml.py) — row-level writes at scale (2026-12-22): create, MERGE, DELETE and
  UPDATE of 1 % of the rows on one engine (`repark` or `spark`) and one layout (`cow`, `mor`, `dv`),
  on new tables, with processor affinity. Prints the median, minimum and spread, the files that
  each snapshot added and removed, and the answer that both engines must agree on. Refuses a debug
  module without `--allow-debug`. Spark needs `SPARK_ICEBERG_JAR`.

## Pointers

- Up: [../map.md](../map.md)
- Numbers: [docs/perf/iceberg-write-baseline.md](../../../../docs/perf/iceberg-write-baseline.md),
  [docs/perf/iceberg-dml-planning-2026-12-22.md](../../../../docs/perf/iceberg-dml-planning-2026-12-22.md)
