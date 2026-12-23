# The two `unsafe` blocks of the vendored Iceberg crates, December 23, 2026

The vendored Iceberg crates held two `unsafe` blocks. Both rebuilt an Arrow array with
`ArrayDataBuilder::build_unchecked` after its type had been relabelled. Both are replaced by the
checked `build()`. The kernels are faster with `unsafe`, by 20% to 20 times, but no workload query
that reaches them shows the difference. The vendored crates now forbid `unsafe` code.

| Use | Function | Reached by |
|---|---|---|
| 1 | `strip_nested_metadata_from_column` in `crates/integrations/datafusion/src/physical_plan/conform.rs` | Every scanned batch with a nested column: the reader's nested fields carry `PARQUET:field_id`, which the scan removes |
| 2 | `relabel_column` in `crates/write/src/writer/write_defaults.rs` | Every written batch whose nested fields lack the table's field ids, or whose time zone is spelled `+00:00` where the table says `UTC` |

## The bar

The owner's rule of 2026-12-22 for `unsafe` code: a safe and an unsafe version both exist, the gain
shows in three builds with different code layout, it is at least 15% on the kernel benchmark and
visible on a workload query, and the safe version stays as the reference for tests. Both uses pass
the kernel part and fail the workload part.

## Kernel

A standalone crate held both versions of both functions, copied from the vendored files, with
`arrow-*` 58.4.2 and every other package at the version of RePark's `Cargo.lock`. Each column has
8,192 rows, 5% of them null, lists of 0 to 8 values and strings of 4 to 24 characters. Use 1 strips
field ids from nested fields; use 2 adds them. Rust 1.96.0, generic x86-64, one core of an AMD
Threadripper 3970X pinned with `taskset`, 15 repetitions; the table gives the median nanoseconds per
row. Instructions are `perf stat -e instructions:u`, less a run that only builds the input. The
machine was shared: the one-minute load was 44 to 49.

- Build A: RePark's release profile, thin LTO and one codegen unit.
- Build B: A with one unrelated function before the kernels. Every kernel starts 32 bytes later.
- Build C: A with 16 codegen units. Every kernel moved.

| Use | Column | Unsafe, A / B / C | Safe, A / B / C | Safe slower by, A / B / C | Instructions per row, unsafe / safe |
|---|---|---:|---:|---:|---:|
| 1 | `string` (not nested) | 0.002 / 0.002 / 0.002 | 0.002 / 0.002 / 0.002 | +5% / -5% / +0% | 0.01 / 0.01 |
| 1 | `struct<int, string>` | 0.166 / 0.167 / 0.167 | 0.208 / 0.203 / 0.213 | +26% / +21% / +27% | 0.89 / 1.19 |
| 1 | `list<int>` | 0.100 / 0.078 / 0.102 | 1.735 / 1.446 / 2.127 | +1631% / +1763% / +1977% | 0.55 / 17.83 |
| 1 | `list<string>` | 0.109 / 0.085 / 0.112 | 1.733 / 1.247 / 2.180 | +1484% / +1371% / +1853% | 0.58 / 17.88 |
| 1 | `map<string, long>` | 0.395 / 0.399 / 0.400 | 2.095 / 2.026 / 2.526 | +431% / +407% / +532% | 2.13 / 19.66 |
| 1 | `list<struct<int, string>>` | 0.397 / 0.394 / 0.407 | 2.111 / 2.085 / 2.556 | +432% / +430% / +529% | 2.14 / 19.66 |
| 1 | `struct<list<string>, map<string, string>>` | 0.989 / 1.040 / 1.025 | 3.757 / 4.415 / 4.780 | +280% / +325% / +366% | 5.34 / 40.75 |
| 2 | `string` (not nested) | 0.002 / 0.002 / 0.002 | 0.002 / 0.002 / 0.002 | -6% / -5% / +0% | 0.01 / 0.01 |
| 2 | `struct<int, string>` | 0.127 / 0.176 / 0.133 | 0.210 / 0.221 / 0.159 | +65% / +25% / +20% | 0.93 / 1.23 |
| 2 | `list<int>` | 0.103 / 0.104 / 0.105 | 1.702 / 1.749 / 1.780 | +1556% / +1574% / +1591% | 0.58 / 17.86 |
| 2 | `list<string>` | 0.115 / 0.116 / 0.114 | 1.796 / 1.780 / 2.172 | +1467% / +1434% / +1812% | 0.61 / 17.91 |
| 2 | `map<string, long>` | 0.405 / 0.411 / 0.413 | 2.086 / 2.104 / 2.539 | +416% / +413% / +515% | 2.22 / 19.74 |
| 2 | `list<struct<int, string>>` | 0.413 / 0.394 / 0.416 | 2.133 / 2.085 / 2.536 | +416% / +429% / +510% | 2.21 / 19.74 |
| 2 | `struct<list<string>, map<string, string>>` | 1.017 / 0.895 / 1.028 | 4.551 / 3.388 / 5.426 | +348% / +278% / +428% | 5.45 / 40.88 |
| 2 | `timestamptz`, zone `+00:00` to `UTC` | 0.036 / 0.037 / 0.037 | 0.062 / 0.062 / 0.061 | +70% / +69% / +66% | 0.19 / 0.39 |
| 2 | `list<int>`, element required | 0.103 / 0.105 / 0.105 | 1.752 / 1.743 / 2.147 | +1596% / +1562% / +1935% | 0.58 / 17.86 |
| 2 | `list<int>`, element required, nulls under null rows | 17.349 / 16.313 / 16.059 | 63.390 / 64.103 / 59.112 | +265% / +293% / +268% | 85.20 / 396.86 |

The three builds agree. A column that is not nested never reaches the build: both versions return
it as it is. The checked build validates every offset of a list or map, so it costs about 1.7 ns
and 17 instructions per row of each nested level. The unchecked build costs the same whatever the
number of rows. The last row is the rare case the safe version of use 2 compacts (below).

The spread is the fastest and the slowest of the 15 repetitions, in nanoseconds per row. The load is
the one-minute load of each run, given as "unsafe,safe" where the two runs differ.

| Use | Column | Unsafe, A / B / C | Safe, A / B / C | Load, A / B / C |
|---|---|---|---|---|
| 1 | `string` | 0.002–0.002 / 0.002–0.002 / 0.002–0.002 | 0.002–0.003 / 0.002–0.002 / 0.002–0.003 | 47 / 47,49 / 48 |
| 1 | `struct<int, string>` | 0.159–0.222 / 0.126–0.169 / 0.156–0.203 | 0.207–0.243 / 0.179–0.211 / 0.209–0.272 | 47 / 47 / 48 |
| 1 | `list<int>` | 0.090–0.147 / 0.076–0.102 / 0.099–0.123 | 1.694–1.865 / 1.379–1.646 / 2.087–2.249 | 47 / 47 / 48 |
| 1 | `list<string>` | 0.104–0.233 / 0.084–0.110 / 0.108–0.112 | 1.652–1.844 / 1.210–1.507 / 2.113–2.300 | 47 / 47 / 48 |
| 1 | `map<string, long>` | 0.376–0.466 / 0.385–0.453 / 0.393–0.449 | 2.057–2.299 / 1.487–2.181 / 2.395–2.608 | 47 / 45,47 / 48 |
| 1 | `list<struct<int, string>>` | 0.382–0.455 / 0.378–0.415 / 0.378–0.455 | 2.030–2.147 / 1.963–2.162 / 2.450–2.635 | 46 / 45 / 49,48 |
| 1 | `struct<list<string>, map<string, string>>` | 0.947–1.034 / 0.984–1.091 / 0.977–1.131 | 3.277–4.326 / 4.263–4.582 / 4.063–5.400 | 46 / 48,47 / 49 |
| 2 | `string` | 0.002–0.002 / 0.002–0.004 / 0.002–0.003 | 0.002–0.002 / 0.002–0.004 / 0.002–0.002 | 44 / 48 / 47 |
| 2 | `struct<int, string>` | 0.127–0.173 / 0.166–0.177 / 0.133–0.173 | 0.164–0.219 / 0.210–0.268 / 0.158–0.218 | 44 / 48 / 47 |
| 2 | `list<int>` | 0.075–0.112 / 0.101–0.106 / 0.089–0.107 | 1.602–1.759 / 1.703–1.858 / 1.470–2.197 | 44 / 48 / 46,47 |
| 2 | `list<string>` | 0.090–0.116 / 0.102–0.117 / 0.109–0.159 | 1.651–1.847 / 1.724–1.879 / 2.115–2.271 | 44 / 48 / 46 |
| 2 | `map<string, long>` | 0.378–0.450 / 0.389–0.436 / 0.366–0.480 | 2.035–2.165 / 2.074–2.216 / 2.461–2.676 | 46 / 48 / 46 |
| 2 | `list<struct<int, string>>` | 0.391–0.482 / 0.328–0.422 / 0.408–0.454 | 2.042–2.215 / 1.932–2.184 / 2.405–2.648 | 46 / 48 / 46 |
| 2 | `struct<list<string>, map<string, string>>` | 0.978–1.061 / 0.746–1.028 / 1.016–1.093 | 4.410–4.652 / 3.143–4.403 / 5.287–5.708 | 48 / 48,46 / 47 |
| 2 | `timestamptz`, `+00:00` to `UTC` | 0.035–0.042 / 0.034–0.044 / 0.035–0.043 | 0.060–0.067 / 0.056–0.068 / 0.056–0.066 | 48 / 46 / 47,48 |
| 2 | `list<int>`, element required | 0.095–0.104 / 0.100–0.152 / 0.093–0.106 | 1.667–1.817 / 1.647–1.816 / 2.056–2.218 | 49 / 46 / 48 |
| 2 | `list<int>`, element required, hidden nulls | 16.998–22.114 / 15.860–18.897 / 15.680–16.490 | 58.198–67.300 / 61.999–70.652 / 51.055–62.872 | 49 / 48,46 / 48 |

The ranges of `struct<int, string>` overlap at the edges in build A of use 1 and in builds A and C
of use 2. Every other row's ranges are apart in all three builds.

## Workload

A DataFusion driver over the vendored `IcebergCatalogProvider`, built with RePark's release profile
and lockfile versions in three variants: both blocks `unsafe` (as on `staging`), only use 1 safe, and
only use 2 safe. The table is an Iceberg v3 table in a local warehouse, with `id`, `n`,
`tags list<string>`, `attrs map<string, int>`, `info struct<a int, b string>` and a string `d` with a
write default. 2,000,000 rows, 8 cores pinned, 8 partitions, 8,192-row batches. The variants
alternated round by round. A breakpoint count under `gdb` on a 20,000-row table confirmed the
path: the scan called `strip_nested_metadata_from_column` 27 times, the `INSERT` called
`relabel_column` 36 times.

| Query | Variant | Runs | Median (s) | Interquartile range (s) | Instructions per query (G) | Load |
|---|---|---:|---:|---:|---:|---:|
| `SELECT tags, attrs, info FROM t` | unsafe | 30 | 0.2628 | 0.2534 to 0.2824 | 7.499 | 20 to 24 |
| | use 1 safe | 30 | 0.2641 | 0.2554 to 0.2725 | 7.570 | |
| `INSERT INTO t (id, n, tags, attrs, info) SELECT * FROM src` | unsafe | 12 | 3.17 | 2.72 to 4.14 | 34.876 | 22 to 28 |
| | use 2 safe | 12 | 3.42 | 2.65 to 5.07 | 34.947 | |

- The scan with the safe use 1 takes 0.5% longer at the median, 1.3 ms against an interquartile
  range of 17 to 29 ms, and runs 0.94% more instructions.
- The `INSERT` with the safe use 2 runs 0.20% more instructions per process, which includes
  generating the rows. Its time is set by syncing the new files: single runs took 1.9 to 6.0 s, so
  the 0.24 s between the medians is noise.
- Neither difference is visible, so neither use passes the bar.

A copy-on-write `UPDATE t SET n = n + 1` was measured first and dropped: it reaches neither block.
Its scan reads the table schema with field ids, so the rewritten batches already match the table
and `apply_write_defaults` returns them as they are. Use 2 is reached when the written rows come
from outside the table, as in this `INSERT`; other statements were not counted.

## Behaviour

Use 1 relabels without changing nullability, so the checked build accepts every array the scan
produces. Use 2 accepts a column whose required list element or map entry has null values under
null or sliced-away rows, which the existing tests
`null_elements_inside_null_parent_rows_are_accepted` and
`null_elements_outside_the_sliced_offsets_are_accepted` pin. Arrow's checked build refuses that
column, and `validate_full` refuses the array the unchecked build made of it: the unsafe version
broke the contract of `build_unchecked` there. The safe version runs the same checks as before on
the column as it came, builds it with a nullable element, drops the hidden values with `take`, and
then builds the required type.

A differential run over 60,000 random columns per use (three seeds; types nested up to three levels,
null rates from 0 to 60%, slices, values under null rows, random required fields and zone spellings):

| Use | Both accept, same values and type | Of these, same buffers | Both refuse with the same message | Different | Unsafe output fails `validate_full` |
|---|---:|---:|---:|---:|---:|
| 1 | 60,000 | 60,000 | 0 | 0 | 0 |
| 2 | 48,582 | 48,369 | 11,418 | 0 | 213 |

The 213 columns of use 2 with other buffers are those the safe version compacted, the same columns
whose unsafe output fails validation. A checked build without the compaction refuses all 213.

The tests that stay: `physical_plan/conform_relabel_tests.rs` and
`writer/write_defaults_relabel_tests.rs` check on generated columns that the safe versions return
the target type over the input's own buffers and a valid array, and that the compaction keeps every
row. `a_hidden_entry_that_breaks_a_required_field_is_still_refused` pins the order of the checks: a
compaction before them would accept a column that both versions refuse.
