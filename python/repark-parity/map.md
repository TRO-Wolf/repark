# map — python/repark-parity

## Purpose

The Spark-parity differential test harness: compares repark output against a reference (recorded
Spark goldens in CI; live PySpark when refreshing them) and fails on any divergence. The comparison
core is pure pyarrow — no Spark, no JVM — so it runs in routine CI.

## Contents

- `pyproject.toml` — hatchling package; `pyarrow>=25.0.1` (in step with the wheel, 2026-10-09) and `pydantic>=2.10,<3`
  (**PYC-4**, 2026-08-22 — harness records are BaseModel; dual-wire stays a
  dataclass because it runs as bare `python3`); `record` extra (`pyspark`) for
  golden refresh; `golden` extra (`fastavro`) for the golden metadata recorder; `live-db` extra (`psycopg[binary]`) for the C-0 live cells.
- `src/repark_parity/` — `compare.py` (the comparison core), `__init__.py`, `py.typed`.
- `tests/` — unit tests for the comparison core **and the dataset generators**; the
  TORTURE-1 both-door suite lives in [tests/torture/](tests/torture/map.md).
  The scoreboard harness tests live in
  [tests/spark_door_scoreboard/](tests/spark_door_scoreboard/map.md) (linked here: the tests map is
  at its line ceiling). The Iceberg matrix tests live in `tests/ice_parity_matrix/`,
  the golden metadata tests in [tests/ice_golden/](tests/ice_golden/map.md).
- `fixtures/` — generated-test fixture sources; the TORTURE-1 generator package
  (`repark_parity.torture`, data never committed except the ruled `data/v3_dv/`
  Spark-written fixture) lives in
  [fixtures/torture/](fixtures/torture/map.md). **Contract:** `src/repark_parity/__init__.py`
  grafts this whole directory onto the package path, so **every directory added here becomes
  importable as `repark_parity.<name>`** — that is the rule, not a special case for `torture`.
  Add a directory here only when you mean it to carry that spelling; anything else belongs in
  `datasets/` or `bench/`.
- `datasets/` — torture-dataset generators (cache-root outputs, data never committed);
  loaded as `repark_datasets`, not part of the hatch package; see [datasets/map.md](datasets/map.md).
- `bench/` — local performance measurement scripts (R-PERF-MEASURE); see [bench/map.md](bench/map.md).
- `compat/` — the Apache `pyspark.sql.tests` census harness (redirect seam + runner) **and the
  report comparator** that turns two census runs into the port's acceptance verdict; see
  [compat/map.md](compat/map.md).

- `record_ta_goldens.py` — standalone PEP-723 script (NOT part of the package): records the
  `repark-ta` bit-exactness goldens (158 series, incl. the T2 batch-1 `min`/`max`/`sum`
  math-operators, the WG1 overlap-MA family `wma`/`dema`/`tema`/`trima` odd+even/`kama`/`t3`
  at two vfactors/`midpoint`/`midprice`, the WG2 simple-momentum batch `mom`/`roc`/`rocp`/
  `rocr`/`rocr100`/`willr`/`cci`/`cmo`/`bop`/`apo`/`ppo` at matype 0 **and matype 7 (MAMA)**/
  `aroon` split/`aroonosc`/`trix`/`ultosc`, the WG3 directional + MACD families `dx`/`adxr`/
  `plus_di`/`minus_di`/`plus_dm`/`minus_dm`/split `macd`/`macdfix`/`macdext` (matype 0 +
  all-MAMA + mixed 7/0/1)/`ma` at matype 0+1, the WG4 split stochastics
  `stoch_slowk`/`_slowd`/`stochf_fastk`/`_fastd`/`stochrsi_fastk`/`_fastd` at the polars_talib
  defaults **and matype 7** (`stoch_type7_*`/`stoch_mixed_7_0_*`/`stochf_type7_*`/`stochrsi_type7_*`),
  and the WG5 sweep-up `natr`/`beta` + the O/H/L/C price transforms
  `avgprice`/`medprice`/`typprice`/`wclprice` (the last four recorded from `polars_talib`'s own
  native Rust, not C TA-Lib — see the crate's `price_transform.rs`), plus the
  flat-plateau guard series `flat_kama_10`, the WG2
  `flat_cmo`/`flat_willr`/`flat_cci`/`flat_bop`/`flat_ultosc`, the WG3
  `flat_dx`/`flat_plus_di`/`flat_minus_di`, the WG4 `flat_stochf_fastk`/`_fastd`, the WG5
  `flat_beta_5`, and the T3 parked four — `mama_mama`/`mama_fama`/`flat_mama_mama`/`flat_mama_fama`,
  `sar`, `sarext`/`sarext_long_offset`/`sarext_short`, `mavp`/`mavp_ema`, `ma_30_type7`, plus the
  `fixture_periods` input series MAVP consumes, plus the TA-3 volume family
  `ad`/`adosc_3_10`/`obv`/`mfi_14` and `flat_ad`/`flat_adosc_3_10`/`flat_obv`/`flat_mfi_14`
  over the additive `fixture_volume` / `fixture_flat_volume` columns — dedicated RNGs
  seed 4242 / 77, never the OHLC RNGs)
  (this map inventories the series; source comments state only the generator invariant)
  from C TA-Lib 0.4.0 via `polars-talib` (pinned in its header; asserts the bundled TA-Lib
  version). Run `uv run python/repark-parity/record_ta_goldens.py`; output lands in
  `crates/repark-ta/tests/goldens/`. TA-CHAIN-1: `prefix_fixture()` + `prefix_cases()` also
  record 13 leading-run series (the walk fixture with leading NaN runs per column, incl. the chain
  `ema(trange(h, l, c), 21)`) into `crates/repark-ta/tests/goldens/prefix/` with their own
  `manifest.json`.

## I want to...

| ...do this | go to |
|---|---|
| Add/adjust the comparison logic | `src/repark_parity/compare.py` (and its tests) |
| Add a parity case for a new op | the corpus (Phase 1+) + a recorded golden fixture |
| Record / extend the TA kernel goldens | `record_ta_goldens.py` → [../../crates/repark-ta/map.md](../../crates/repark-ta/map.md) |
| Run the PySpark-suite compatibility census | [compat/map.md](compat/map.md) / `python -m compat.runner --classic` |
| Compare two census runs (the acceptance gate) | `python -m compat.compare_reports` / [../../docs/port/census.md](../../docs/port/census.md) |
| Follow the recorded census procedure | [../../docs/port/census.md](../../docs/port/census.md) |
| Generate / test torture datasets | [datasets/map.md](datasets/map.md) |
| Generate / run the TORTURE-1 both-door torture suite | [fixtures/torture/map.md](fixtures/torture/map.md) / `make py-test-torture` |
| Record a Spark answer for an engine crate's test | [src/repark_parity/recorder/map.md](src/repark_parity/recorder/map.md); tests in [tests/recorder/](tests/recorder/map.md) |
| Score the whole Spark door against Spark 4.1.2, or compare two scoreboards | [src/repark_parity/scoreboard/map.md](src/repark_parity/scoreboard/map.md) |
| Measure Iceberg parity on the 842-cell matrix, or compare two matrices | [src/repark_parity/icematrix/map.md](src/repark_parity/icematrix/map.md) |
| Prove that a change left every Iceberg file and metadata field alone | [src/repark_parity/icegolden/map.md](src/repark_parity/icegolden/map.md) |

## Pointers

- Up: [../map.md](../map.md)
- Related: the testing contract is [../../docs/testing.md](../../docs/testing.md).
- Audit: [comment compaction ledger](../../task/ledgers/archive/2026-08/2026-08-27-comment-compaction-ledger.md);

### PR-6 note
- The `record` extra is PINNED `pyspark==4.1.2` (was `>=3.5` — the live-oracle drift detector's
  own oracle must not float; the goldens are recorded under 4.1.2). Bump deliberately + re-lock.

## Debug

| Symptom | First check |
|---|---|
| Parity fails on row order | Comparison is order-insensitive by default; pass `order_sensitive=True` only for `ORDER BY` |
| Need to refresh goldens | Install the `record` extra (needs a JVM) and run record mode — only for `live-recorded` corpora, see [../../docs/port/census.md](../../docs/port/census.md) §6 |

First checks: `PYTHONPATH=python/repark-parity/src pytest python/repark-parity/tests -q`
(the `make` wrapper targets arrive with the Makefile wiring). Escalate to:
[../map.md#debug](../map.md).
