# Iceberg scan metrics, exact filters and balanced partitions, December 23, 2026

The Iceberg scan did not say what it did, applied every pushed filter a second time above the
reader, kept decimal comparisons out of the reader, and gave whole files to partitions, so one
file left fifteen of sixteen processors idle. This document measures each of those, gives the
change, and gives the numbers after it.

| Item | Value |
|---|---|
| Base | `a29524b2b` on `staging` |
| Base wheel | release profile, `repark-1.5.13-cp312-abi3-manylinux_2_39_x86_64.whl`, SHA-256 `3880456e9ec30e52d5bde1cef098872c2300a52a1eb67f1323ec6f3537591ba0` |
| Changed wheels | release profile of this branch: `56aee269c`, the final code, SHA-256 `4f8f2daf75d2b34cac1a6d09bf8090b8ae7fc839acc9172210ad7e3cfa72b748`; and the commit before it, SHA-256 `26777e0a3b938e93b5029609d50d7a8728f6c653f37121855504f988aff1b00b`, which differs only in float filters and in the batch of a scan that reads no column (section 8). Each figure names its wheel when it is the earlier one |
| Host | AMD Ryzen Threadripper 3970X, 32 cores, 64 hardware threads, local NVMe, shared with other lanes. The one-minute load is beside every figure and ran from 15 to 80 |
| Processors | 16 to 31 by affinity: one hardware thread of each of sixteen cores. "4 processors" is 16 to 19, "1 processor" is 16 |
| Data | TPC-H lineitem at scale 10, 59,986,052 rows, zstd, row groups of 1,048,576 rows |
| DuckDB | 1.3.2, over one Parquet file of the same rows (zstd, 60 row groups of about 1 M rows), in the same minute as every RePark figure |
| Runs | best of 5 warm repeats per cell, two rounds in alternating order, the best of both |

The layouts are written by [scan_layouts.py](../../python/repark-parity/bench/icescan/scan_layouts.py)
and timed by [scan_cells.py](../../python/repark-parity/bench/icescan/scan_cells.py):

| Layout | Data files | Bytes |
|---|---:|---:|
| `l1` | 1 | 1.6 GB |
| `l16` | 16 | 1.6 GB |
| `l1000` | 1,138 | 2.0 GB |
| `l20000` | 20,006 | 2.3 GB |
| `mor_pos`, v2, position deletes of every order with `l_orderkey % 100 = 7` | 52 | 1.6 GB |
| `mor_dv`, v3, deletion vectors of the same rows | 26 | 1.6 GB |
| `mor_eqk`, v2, one equality-delete file of the 60 order keys with `l_orderkey % 1000000 = 7` | 32 | 1.6 GB |
| `mor_eq`, v2, one equality-delete file of the 150,000 keys with `l_orderkey % 100 = 7`, timed once (section 6) | 27 | 1.6 GB |

`mor_pos` and `mor_dv` answer `count(*)` with 59,385,802 rows and `sum(l_orderkey)` with
1,781,474,546,579,673, on the base and on the change, the same as `l16` filtered by
`l_orderkey % 100 <> 7`; `mor_eqk` answers 59,985,802 rows and 1,799,458,168,418,373 on both, the
same as `l16` filtered by `l_orderkey % 1000000 <> 7`. The equality deletes are written by the ignored test
`crates/repark-iceberg/tests/equality_delete_bed.rs`.

The cells:

| Cell | Query |
|---|---|
| `count` | `SELECT count(*) FROM lineitem` |
| `sum1` | `SELECT sum(l_extendedprice) FROM lineitem` |
| `sum4` | `sum(l_extendedprice), sum(l_discount), sum(l_quantity), max(l_shipdate)` |
| `decode` | `count` of the same four columns |
| `order_point` | `count(*), sum(l_extendedprice) WHERE l_orderkey = 30000000` |
| `q06`, `q01` | TPC-H Q6 and Q1 |

## 1. What the scan reports

`IcebergTableScan` reports these metrics in `EXPLAIN ANALYZE` on the native door and on the Spark
door, and through `ExecutionPlan::metrics` to a test. They are DataFusion counters and times, one
per output partition. The reader counts into `ReadMetrics` (`crates/read/src/arrow/read_metrics.rs`),
which names no DataFusion type; the scan node copies the counts into its metrics set when a
partition's stream ends or is dropped. A counter that stayed at zero is not reported.

| Metric | What it counts |
|---|---|
| `manifests_considered`, `manifests_skipped_partition` | data manifests planned, and those the partition summaries pruned |
| `files_considered`, `files_skipped_partition`, `files_skipped_statistics` | data files planned, and those pruned by partition values or by column statistics |
| `files_opened` | file reads started: a file split over partitions counts once per piece |
| `row_groups_considered`, `row_groups_skipped_statistics`, `row_groups_skipped_page_index` | row groups in the pieces read, those statistics pruned, and those the page index left with no row |
| `pages_considered`, `pages_skipped_page_index` | data pages of the projected columns in the row groups read, and those the page index skipped |
| `rows_considered`, `rows_skipped_statistics`, `rows_skipped_page_index` | rows in the pieces read, and those not decoded because of statistics or the page index |
| `rows_removed_position_deletes`, `rows_removed_deletion_vectors` | rows the delete files or deletion vectors removed before decoding |
| `rows_decoded` | rows decoded |
| `rows_removed_row_filter`, `rows_removed_residual` | rows the predicate removed inside the Parquet row filter, or after decoding |
| `rows_removed_equality_deletes` | rows equality deletes removed |
| `rows_emitted`, `batches_emitted` | rows and batches passed on |
| `bytes_read`, `requests` | bytes and range requests read from storage, footers included |
| `time_opening` | opening data files: the footer and the page index. Delete files load beside it and are not in it |
| `time_decoding` | polling the Parquet stream: decompression, decoding and the row filter |
| `time_filtering` | evaluating the predicate, in the row filter (also inside `time_decoding`) or after decoding |
| `time_busy`, `time_waiting`, `time_downstream` | per partition: polls that returned a batch, polls that waited for one, and time between a batch and the next poll |

The rows add up, and the [metrics test](../../vendor/iceberg-rust/crates/integrations/datafusion/tests/scan_metrics_report.rs)
holds both sums on a v2 table with a position delete and an equality delete, and on a v3 table
with a deletion vector and an equality delete:

```text
rows_considered = rows_skipped_statistics + rows_skipped_page_index
                + rows_removed_position_deletes + rows_removed_deletion_vectors + rows_decoded
rows_decoded    = rows_removed_row_filter + rows_removed_residual
                + rows_removed_equality_deletes + rows_emitted
```

The door tests
([native](../../crates/repark-core/src/session/tests/scan_metrics.rs),
[Spark](../../crates/repark-spark/tests/unit/scan_metrics.rs)) read the same counts from the
text of `EXPLAIN ANALYZE`.

## 2. Which filters reach the reader

[filter_reach.py](../../python/repark-parity/bench/icescan/filter_reach.py) explains one filter of
each form on each column of a probe table, on both doors, and reads the plan. A cell holds:

- `R`: the filter reaches the scan's predicate, so it prunes files and row groups by statistics
  and the reader applies it;
- `P`: the predicate can also prune pages by the page index;
- `E`: no `FilterExec` above the scan applies it a second time;
- `–`: the filter stays above the scan and the reader does not see it.

The columns are `b` boolean, `i` int, `l` long, `f` float, `d` double, `dec` decimal(15,2),
`dec_int` the same decimal compared with an integer literal, `dt` date, `ts` timestamp, `s`
string and `bin` binary. `<>` and `NOT IN` cannot prune pages, so they show `R` without `P`.

### Before, both doors

| column | = | literal = | <> | < | literal < | <= | > | >= | IN | NOT IN | IS NULL | IS NOT NULL | BETWEEN | AND | OR | NOT | cast | LIKE 'prefix%' | NOT LIKE 'prefix%' |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `b` | RP | RP | RP | RP | RP | RP | RP | RP | – | RP | RP | RP | RP | RP | – | RP | – |  |  |
| `i` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | RP |  |  |
| `l` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |
| `f` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | RP |  |  |
| `d` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |
| `dec` | – | – | – | – | – | – | – | – | – | – | RP | RP | – | – | – | – | – |  |  |
| `dec_int` | – | – | – | – | – | – | – | – | – | – | RP | RP | – | – | – | – | – |  |  |
| `dt` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |
| `ts` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |
| `s` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | RP | RP | R |
| `bin` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |

Every pushed filter was applied twice, decimals reached the reader only through `IS NULL` and
`IS NOT NULL`, so Q6's `l_discount BETWEEN 0.05 AND 0.07` read every row group, and
`b IN (true, false)` and `b OR NOT b` stayed above the scan.

### After, Spark door

| column | = | literal = | <> | < | literal < | <= | > | >= | IN | NOT IN | IS NULL | IS NOT NULL | BETWEEN | AND | OR | NOT | cast | LIKE 'prefix%' | NOT LIKE 'prefix%' |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `b` | RPE | RPE | RPE | RPE | RPE | RPE | RPE | RPE | RPE | RPE | RPE | RPE | RPE | RPE | RPE | RPE | – |  |  |
| `i` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | RPE |  |  |
| `l` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | – |  |  |
| `f` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | RP |  |  |
| `d` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |
| `dec` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | RPE |  |  |
| `dec_int` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | RPE |  |  |
| `dt` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | – |  |  |
| `ts` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |
| `s` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RE |
| `bin` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |

Measured on the final wheel. The float rows are the base's: the filter reaches the reader with its
page pruning and stays above the scan. The native door is the same except one cell: `CAST(dec AS DOUBLE) = 24` stays above the scan
there, because only the Spark door rewrites the cast into a decimal range.

Where a cell has no `E`, the reader still applies the filter but the plan keeps it above the scan
too:

| Column or form | Why the filter stays above the scan |
|---|---|
| `f`, `d` | Spark and DataFusion order NaN above every number and treat `-0.0` as `0.0`. The statistics leave NaN out, and the reader's float comparisons do not follow those rules, so a float filter cannot be exact |
| `ts` | Left off the exact list. The reader converts timestamp literals between units and zones (`timestamp`, `timestamptz`, nanoseconds), and the differential covers only `timestamp` in microseconds, so no exact answer is claimed |
| `bin` | Not covered by the differential |
| a column promoted in an older schema, or added with a default | Older files hold the narrower type or no column at all, so the reader's answer for those files is not proven equal |
| casts of a column to another type | Never reach the reader |

### What changed

- **Decimal comparisons reach the reader.** The conversion accepts decimal literals of any
  precision and scale and aligns them to the column's scale, exactly or not at all (an aligned
  literal that would round, or would not fit the column's precision, is refused). Q6 now prunes by `l_discount` too.
- **A filter the reader applies exactly is not applied again.** The scan answers DataFusion's
  physical filter pushdown with `Yes` for a filter it applies with SQL's meaning. A filter is
  exact when every column is boolean, int, long, date, decimal or string, has had that type in
  every schema of the table and has no default; when the whole filter converts; and when it
  binds without changing meaning. The reader's predicate is then rewritten to select only rows
  where SQL's filter is `TRUE`: Iceberg's reader treats `NULL < 5`, `NULL <> 5` and
  `NOT (NULL = 5)` as true, so each such leaf gets `IS NOT NULL`, and so does a comparison with a
  literal outside the column's type. DataFusion's `FilterPushdown` rule then drops the conjunct, or
  the whole `FilterExec`. A filter it cannot prove stays above the scan.
- **NaN rows and statistics, unchanged.** Statistics bounds leave NaN out, so `d > 2.5` prunes a
  file whose numbers all lie at or below 2.5 together with its NaN rows, which DataFusion's own
  filter would keep. Iceberg Java prunes the same way, and Spark 4.1.2 with Iceberg 1.11.0
  answers the same rows: [the recorded answers](../../python/repark/tests/iceberg/test_ice_nan_pushdown_1.py)
  hold it for `d BETWEEN 1.0 AND NaN`. The Spark door follows that measured answer, so the scan
  keeps it. The differential accepts exactly these rows and counts them (section 7).
- **`IN` with a literal outside the column's type failed.** `i NOT IN (13, 3000000000)` on an int
  column made the reader fail. Binding `IN` and `NOT IN` now drops such literals, as Java's
  `bindInOperation` does.

## 3. Every processor works until the scan ends

### The cause

A scan read by `T` partitions planned its tasks with `plan_tasks`, which packs whole files and
byte ranges into bins of the split size, and then dealt the bins out round robin. The file of
`l1`, 58 row groups, became 30 ranges. A range holding no row group's middle byte reads nothing,
and the round robin gave some partitions two large ranges and others none: at 16 processors the
rows of `sum1` per partition ran from 0 to 5.24 M on `l1`, and from 2.90 M to 6.10 M on `l16`,
where 16 files of 3 or 4 row groups were dealt to 16 partitions as 31 ranges.

### The change

When `T > 1`, the scan applies its predicate (not a DML scan), the projection is not empty and
neither `_pos` nor `_row_id` is projected, `plan_partition_work` takes the tasks of `plan_files`
in planner order and:

1. splits each whole Parquet file whose `split_offsets` are ascending and inside the file into one
   piece per row group, `[0, o1), [o1, o2), …, [on, length)`. Any other task stays whole: a byte
   range, an Avro file, a file whose offsets cannot be trusted;
2. weighs each piece as the planner does: its bytes plus its delete files' bytes, or the cost of
   opening it and its delete files if that is larger;
3. gives each piece to the partition its weighted midpoint falls in, so each partition gets one
   contiguous run of about `1/T` of the weight, in planner order;
4. gives a file whose pieces all fell in one partition its original task back, and merges the
   adjacent pieces of one file inside a partition into one task.

Otherwise the old path runs. A piece selects its row groups by the reader's midpoint rule, so a
file is read exactly once across its pieces. Each piece keeps its file's delete files, deletion
vector, partition, sequence numbers and first row id.
[balance_tests.rs](../../vendor/iceberg-rust/crates/scan/src/scan/balance_tests.rs) holds the
cover (every row group once), the run order, the merge, the fallbacks and the deletes, and a
generated test checks 300 layouts: every partition's weight is at most the fair share plus the
largest piece.

### Measured

`partitions.py` runs each cell four times in one process and reads the scan's per-partition
metrics from `EXPLAIN ANALYZE VERBOSE`. "Before" is the metrics-only wheel, which partitions as
the base does; "after" is the branch. Rows passed on per partition, and the best wall time:

| Layout | Cell | Processors | Before: N, rows per partition min to max, wall s | After: N, rows per partition min to max, wall s | Load |
|---|---|---:|---|---|---|
| `l1` | `decode` | 1 | 1, 59.99 M to 59.99 M, 1.265 | 1, 59.99 M to 59.99 M, 1.236 | 52–80 |
| `l1` | `decode` | 4 | 4, 12.58 M to 16.99 M, 0.449 | 4, 14.68 M to 15.73 M, 0.454 | 31–35 |
| `l1` | `decode` | 16 | 16, 0.00 M to 5.24 M, 0.245 | 16, 3.15 M to 4.19 M, 0.223 | 26–29 |
| `l1` | `q06` | 1 | 1, 1.14 M to 1.14 M, 2.070 | 1, 1.14 M to 1.14 M, 1.510 | 53–75 |
| `l1` | `q06` | 4 | 4, 0.24 M to 0.32 M, 0.799 | 4, 0.28 M to 0.30 M, 0.431 | 31–35 |
| `l1` | `q06` | 16 | 16, 0.00 M to 0.10 M, 0.497 | 16, 0.06 M to 0.08 M, 0.314 | 25–29 |
| `l1` | `sum1` | 1 | 1, 59.99 M to 59.99 M, 0.727 | 1, 59.99 M to 59.99 M, 0.732 | 51–78 |
| `l1` | `sum1` | 4 | 4, 12.58 M to 16.99 M, 0.237 | 4, 14.68 M to 15.73 M, 0.256 | 31–35 |
| `l1` | `sum1` | 16 | 16, 0.00 M to 5.24 M, 0.113 | 16, 3.15 M to 4.19 M, 0.101 | 26–29 |
| `l16` | `decode` | 1 | 1, 59.99 M to 59.99 M, 1.259 | 1, 59.99 M to 59.99 M, 1.458 | 58–75 |
| `l16` | `decode` | 4 | 4, 12.02 M to 16.88 M, 0.439 | 4, 14.92 M to 15.02 M, 0.355 | 31–34 |
| `l16` | `decode` | 16 | 16, 2.90 M to 6.10 M, 0.298 | 16, 3.15 M to 4.01 M, 0.242 | 25–30 |
| `l16` | `q06` | 1 | 1, 1.14 M to 1.14 M, 2.159 | 1, 1.14 M to 1.14 M, 1.843 | 55–71 |
| `l16` | `q06` | 4 | 4, 0.23 M to 0.32 M, 0.805 | 4, 0.28 M to 0.29 M, 0.432 | 31–34 |
| `l16` | `q06` | 16 | 16, 0.06 M to 0.12 M, 0.521 | 16, 0.06 M to 0.08 M, 0.231 | 25–30 |
| `l16` | `sum1` | 1 | 1, 59.99 M to 59.99 M, 0.721 | 1, 59.99 M to 59.99 M, 0.742 | 58–77 |
| `l16` | `sum1` | 4 | 4, 12.02 M to 16.88 M, 0.227 | 4, 14.92 M to 15.02 M, 0.204 | 31–35 |
| `l16` | `sum1` | 16 | 16, 2.90 M to 6.10 M, 0.186 | 16, 3.15 M to 4.01 M, 0.133 | 25–30 |
| `l1000` | `decode` | 1 | 1, 59.99 M to 59.99 M, 1.445 | 1, 59.99 M to 59.99 M, 1.473 | 62–71 |
| `l1000` | `decode` | 4 | 4, 14.44 M to 15.20 M, 0.559 | 4, 14.97 M to 15.02 M, 0.452 | 33–36 |
| `l1000` | `decode` | 16 | 16, 3.35 M to 5.07 M, 0.275 | 16, 3.73 M to 3.80 M, 0.198 | 27–32 |
| `l1000` | `q06` | 1 | 1, 1.14 M to 1.14 M, 2.067 | 1, 1.14 M to 1.14 M, 1.761 | 69–71 |
| `l1000` | `q06` | 4 | 4, 0.27 M to 0.29 M, 1.083 | 4, 0.28 M to 0.29 M, 0.600 | 32–38 |
| `l1000` | `q06` | 16 | 16, 0.06 M to 0.10 M, 0.538 | 16, 0.07 M to 0.07 M, 0.327 | 27–31 |
| `l1000` | `sum1` | 1 | 1, 59.99 M to 59.99 M, 1.053 | 1, 59.99 M to 59.99 M, 0.936 | 53–69 |
| `l1000` | `sum1` | 4 | 4, 14.44 M to 15.20 M, 0.286 | 4, 14.97 M to 15.02 M, 0.282 | 33–34 |
| `l1000` | `sum1` | 16 | 16, 3.35 M to 5.07 M, 0.157 | 16, 3.73 M to 3.80 M, 0.117 | 27–32 |
| `l20000` | `decode` | 1 | 1, 59.99 M to 59.99 M, 5.383 | 1, 59.99 M to 59.99 M, 5.544 | 67–80 |
| `l20000` | `decode` | 4 | 4, 14.97 M to 15.07 M, 2.341 | 4, 15.00 M to 15.00 M, 1.995 | 35–47 |
| `l20000` | `decode` | 16 | 16, 3.74 M to 3.84 M, 0.989 | 16, 3.75 M to 3.75 M, 1.054 | 30–31 |
| `l20000` | `q06` | 1 | 1, 1.14 M to 1.14 M, 7.831 | 1, 1.14 M to 1.14 M, 7.260 | 64–75 |
| `l20000` | `q06` | 4 | 4, 0.28 M to 0.29 M, 4.056 | 4, 0.28 M to 0.29 M, 2.570 | 35–54 |
| `l20000` | `q06` | 16 | 16, 0.07 M to 0.07 M, 1.327 | 16, 0.07 M to 0.07 M, 1.464 | 29–31 |
| `l20000` | `sum1` | 1 | 1, 59.99 M to 59.99 M, 4.098 | 1, 59.99 M to 59.99 M, 4.068 | 68–69 |
| `l20000` | `sum1` | 4 | 4, 14.97 M to 15.07 M, 1.882 | 4, 15.00 M to 15.00 M, 1.500 | 32–44 |
| `l20000` | `sum1` | 16 | 16, 3.74 M to 3.84 M, 0.871 | 16, 3.75 M to 3.75 M, 0.840 | 27–31 |

At 16 processors, the spread across partitions of bytes read, row groups, busy time
(`elapsed_compute`) and time waiting for the consumer, and the user and system time of the whole
query:

| Layout | Cell | Wheel | Bytes per partition, MB | Row groups | Busy s | Waiting s | Wall s | User s | System s |
|---|---|---|---|---|---|---|---:|---:|---:|
| `l1` | `decode` | before | 0–36 | 0–5 | 0.001–0.201 | 0.000–0.049 | 0.245 | 2.57 | 0.31 |
| `l1` | `decode` | after | 22–29 | 3–4 | 0.105–0.165 | 0.029–0.059 | 0.223 | 1.62 | 0.30 |
| `l1` | `q06` | before | 0–36 | 0–5 | 0.002–0.897 | 0.001–0.110 | 0.497 | 5.67 | 0.45 |
| `l1` | `q06` | after | 22–29 | 3–4 | 0.108–0.216 | 0.040–0.117 | 0.314 | 2.00 | 0.35 |
| `l1` | `sum1` | before | 0–18 | 0–5 | 0.000–0.098 | 0.000–0.013 | 0.113 | 1.12 | 0.07 |
| `l1` | `sum1` | after | 11–15 | 3–4 | 0.044–0.075 | 0.007–0.020 | 0.101 | 0.84 | 0.11 |
| `l16` | `decode` | before | 20–42 | 3–6 | 0.128–0.242 | 0.022–0.044 | 0.298 | 2.85 | 0.34 |
| `l16` | `decode` | after | 22–28 | 3–4 | 0.119–0.202 | 0.035–0.073 | 0.242 | 1.63 | 0.35 |
| `l16` | `q06` | before | 20–42 | 3–6 | 0.292–0.454 | 0.019–0.038 | 0.521 | 4.65 | 0.94 |
| `l16` | `q06` | after | 22–28 | 3–4 | 0.087–0.153 | 0.020–0.030 | 0.231 | 1.94 | 0.29 |
| `l16` | `sum1` | before | 10–21 | 3–6 | 0.067–0.157 | 0.011–0.053 | 0.186 | 1.35 | 0.19 |
| `l16` | `sum1` | after | 11–14 | 3–4 | 0.054–0.102 | 0.029–0.055 | 0.133 | 0.97 | 0.13 |
| `l1000` | `decode` | before | 29–43 | 64–96 | 0.155–0.217 | 0.041–0.054 | 0.275 | 2.67 | 0.28 |
| `l1000` | `decode` | after | 32–32 | 71–72 | 0.144–0.200 | 0.053–0.102 | 0.198 | 1.89 | 0.21 |
| `l1000` | `q06` | before | 45–69 | 64–96 | 0.446–0.599 | 0.113–0.198 | 0.538 | 5.38 | 0.70 |
| `l1000` | `q06` | after | 32–32 | 71–72 | 0.151–0.191 | 0.039–0.067 | 0.327 | 2.58 | 0.32 |
| `l1000` | `sum1` | before | 17–25 | 64–96 | 0.068–0.107 | 0.020–0.027 | 0.157 | 1.34 | 0.14 |
| `l1000` | `sum1` | after | 19–19 | 71–72 | 0.066–0.077 | 0.020–0.028 | 0.117 | 1.10 | 0.14 |
| `l20000` | `decode` | before | 181–186 | 1250–1280 | 0.370–0.405 | 0.181–0.194 | 0.989 | 6.15 | 1.38 |
| `l20000` | `decode` | after | 182–182 | 1250–1250 | 0.421–0.459 | 0.245–0.259 | 1.054 | 6.78 | 1.55 |
| `l20000` | `q06` | before | 199–204 | 1250–1280 | 0.638–0.710 | 0.277–0.289 | 1.327 | 10.11 | 1.80 |
| `l20000` | `q06` | after | 182–182 | 1250–1250 | 0.563–0.623 | 0.268–0.280 | 1.464 | 9.72 | 1.58 |
| `l20000` | `sum1` | before | 164–168 | 1250–1280 | 0.299–0.327 | 0.176–0.182 | 0.871 | 4.90 | 1.32 |
| `l20000` | `sum1` | after | 164–164 | 1250–1250 | 0.356–0.385 | 0.195–0.204 | 0.840 | 5.01 | 1.60 |

Every layout now gives each partition the same share to within one row group. On `l20000` the
work was already even, 1,250 files of one row group each, and the wall time is not spent in the
partitions: they are busy 0.4 to 0.7 s of a 0.9 to 1.5 s query. Planning 20,000 files and opening
each one is the remainder, and it is the same before and after. In six alternations at 16
processors (load 37 to 50), Q6 took 1.120 s before and 1.088 s after, sum4 0.902 s and 0.895 s;
the instructions per query are equal for sum4 (26.66 G and 26.72 G) and 7 % higher for Q6
(33.32 G and 35.77 G), whose decimal leaves now reach the reader, for 5 % fewer cycles. Q6 on `l1`
and `l1000` is within 1.2 times `l16` (section 5).

### What still holds

- **Every row once.** The pieces of a file cover its bytes once, and the midpoint rule gives each
  row group to one piece. The differential (section 7) reads split tables against one unsplit read.
- **Deletes.** Each piece carries all of its file's deletes. Position deletes and deletion vectors
  are positions in the file, and the reader maps them through the selected row groups; the
  differential's third plant breaks exactly that mapping and is caught.
- **`_pos`, `_file` and row lineage.** A scan projecting `_pos` or `_row_id` keeps whole files,
  because those columns count positions from the start of the file. `_file` and
  `_last_updated_sequence_number` are per file and every piece keeps them.
- **Open files and memory.** `N <= T` still. The per-partition file concurrency `P = ceil(L / N)`
  of `scan_knobs.rs` is unchanged, so at most `L` files are open, and a piece holds no more than
  its file did.
- **`LIMIT`.** With `N > 1` the scan carries no limit of its own, as before; the limit above it
  stops pulling and drops the streams. `SELECT * … LIMIT 10` on 16 processors, two runs each:
  on `l1` the metrics-only wheel read 352 and 409 MB and opened 26 and 28 ranges, the branch read
  58 and 230 MB from 2 and 8 pieces; on `l16` 259 and 173 MB before, 134 and 321 MB after; on
  `l20000` 1.70 and 0.57 MB before, 0.34 MB after. How far each partition gets before the limit
  stops it depends on the schedule.
- **Row order.** The scan declares no output ordering, before or after. One partition reads in
  planner order and a partition reads its run in planner order. `_pos` and `_row_id` reads keep
  the physical order of each file, and `N = 1` keeps the single stream.

## 4. Where processor time goes

User-mode instructions and cycles per query come from `perf stat -e instructions:u,cycles:u`
over one process that runs the query once and then five more times, minus one that runs it once;
`perf_event_paranoid` is 2, so kernel time is not counted. The pins are processor 16, 16 to 19 and
16 to 31; the host load is beside each row.

| cell | pins | engine | instructions G / query | cycles G / query | IPC | processor s / query | load |
|---|---|---|---:|---:|---:|---:|---|
| q01 | 16 | base | 80.76 | 26.69 | 3.03 | 7.49 | 43.28–46.22 |
| q01 | 16 | DuckDB | 45.27 | 17.15 | 2.64 | 4.80 | 48.24–47.66 |
| q01 | 16 | branch | 80.34 | 28.86 | 2.78 | 8.10 | 43.49–42.56 |
| q01 | 16-19 | base | 80.78 | 29.48 | 2.74 | 8.30 | 50.02–48.98 |
| q01 | 16-19 | DuckDB | 45.52 | 17.37 | 2.62 | 4.89 | 51.46–51.46 |
| q01 | 16-19 | branch | 82.17 | 24.86 | 3.31 | 6.94 | 56.78–56.78 |
| q01 | 16-31 | base | 80.81 | 38.60 | 2.09 | 11.02 | 56.37–56.37 |
| q01 | 16-31 | DuckDB | 45.86 | 18.96 | 2.42 | 5.36 | 56.32–56.32 |
| q01 | 16-31 | branch | 82.17 | 27.15 | 3.03 | 7.66 | 58.78–58.78 |
| q06 | 16 | base | 15.17 | 7.75 | 1.96 | 2.25 | 45.45–45.45 |
| q06 | 16 | DuckDB | 12.40 | 5.09 | 2.44 | 1.49 | 45.03–44.95 |
| q06 | 16 | branch | 14.70 | 5.91 | 2.49 | 1.74 | 43.27–43.27 |
| q06 | 16-19 | base | 15.16 | 10.08 | 1.50 | 2.96 | 44.66–44.66 |
| q06 | 16-19 | DuckDB | 12.47 | 5.35 | 2.33 | 1.58 | 48.89–48.89 |
| q06 | 16-19 | branch | 15.27 | 5.78 | 2.64 | 1.70 | 47.49–47.49 |
| q06 | 16-31 | base | 15.17 | 15.99 | 0.95 | 4.81 | 48.66–48.66 |
| q06 | 16-31 | DuckDB | 12.50 | 5.77 | 2.17 | 1.73 | 45.81–45.81 |
| q06 | 16-31 | branch | 15.27 | 5.96 | 2.56 | 1.83 | 48.66–45.81 |
| sum4 | 16 | base | 12.56 | 5.46 | 2.30 | 1.60 | 45.81–43.82 |
| sum4 | 16 | DuckDB | 14.06 | 5.16 | 2.72 | 1.50 | 43.20–43.20 |
| sum4 | 16 | branch | 12.56 | 4.73 | 2.66 | 1.38 | 47.21–47.21 |
| sum4 | 16-19 | base | 12.56 | 6.71 | 1.87 | 2.00 | 46.42–46.42 |
| sum4 | 16-19 | DuckDB | 14.10 | 5.23 | 2.70 | 1.53 | 44.35–44.35 |
| sum4 | 16-19 | branch | 12.92 | 4.91 | 2.63 | 1.46 | 46.39–46.39 |
| sum4 | 16-31 | base | 12.57 | 9.30 | 1.35 | 2.85 | 44.35–44.35 |
| sum4 | 16-31 | DuckDB | 14.19 | 5.92 | 2.40 | 1.75 | 43.28–43.28 |
| sum4 | 16-31 | branch | 12.92 | 5.18 | 2.49 | 1.59 | 43.28–43.28 |

`perf record -e cycles:u` over the same five runs gives the share of each symbol, and each symbol
goes to one bucket by name (decompression: zstd; decoding: the Parquet readers and decoders;
row filter: comparisons inside the reader; `FilterExec`: Arrow's filter kernels above the scan;
aggregate: accumulators and arithmetic; allocation: mimalloc; copying: `memcpy`, `memset` and
concatenation; scheduling: tokio, futures and locks; planning: Python, the SQL parser and the
optimizer). Cycles per query in G, the share times the cycles above:

| Cell | Processors | Wheel | Cycles G / query | decompress | decode | row filter | FilterExec | aggregate | alloc | copy | schedule | planning | other |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| q06 | 1 | base | 7.75 | 2.21 | 2.57 | 0.36 | 0.96 | 0.03 | 0.10 | 0.98 | 0.01 | 0.05 | 0.36 |
| q06 | 1 | branch | 5.91 | 2.14 | 1.87 | 0.67 | 0.07 | 0.02 | 0.11 | 0.57 | 0.02 | 0.05 | 0.25 |
| q06 | 4 | base | 10.08 | 1.85 | 3.73 | 0.36 | 1.56 | 0.04 | 0.11 | 1.88 | 0.01 | 0.03 | 0.29 |
| q06 | 4 | branch | 5.78 | 2.10 | 1.62 | 0.69 | 0.05 | 0.04 | 0.20 | 0.54 | 0.03 | 0.05 | 0.35 |
| q06 | 16 | base | 15.99 | 2.25 | 5.98 | 0.54 | 2.65 | 0.06 | 0.21 | 3.47 | 0.03 | 0.03 | 0.40 |
| q06 | 16 | branch | 5.96 | 2.13 | 1.63 | 0.71 | 0.05 | 0.05 | 0.24 | 0.56 | 0.04 | 0.05 | 0.36 |
| sum4 | 1 | base | 5.46 | 2.22 | 1.89 | 0.01 | 0.00 | 0.32 | 0.09 | 0.54 | 0.02 | 0.05 | 0.25 |
| sum4 | 1 | branch | 4.73 | 1.97 | 1.63 | 0.00 | 0.00 | 0.29 | 0.07 | 0.42 | 0.01 | 0.05 | 0.21 |
| sum4 | 4 | base | 6.71 | 2.17 | 2.44 | 0.01 | 0.00 | 0.51 | 0.11 | 1.01 | 0.03 | 0.04 | 0.26 |
| sum4 | 4 | branch | 4.91 | 1.99 | 1.50 | 0.00 | 0.00 | 0.27 | 0.13 | 0.48 | 0.03 | 0.05 | 0.36 |
| sum4 | 16 | base | 9.30 | 1.89 | 4.02 | 0.01 | 0.00 | 0.83 | 0.17 | 1.95 | 0.03 | 0.03 | 0.21 |
| sum4 | 16 | branch | 5.18 | 2.07 | 1.55 | 0.01 | 0.00 | 0.28 | 0.14 | 0.62 | 0.04 | 0.04 | 0.34 |
| q01 | 1 | base | 26.69 | 2.14 | 6.49 | 0.19 | 0.08 | 9.31 | 0.29 | 2.59 | 0.03 | 0.03 | 5.15 |
| q01 | 1 | branch | 28.86 | 2.34 | 6.87 | 0.12 | 0.06 | 10.16 | 0.35 | 2.83 | 0.03 | 0.03 | 5.66 |
| q01 | 4 | base | 29.48 | 2.15 | 7.25 | 0.21 | 0.06 | 10.41 | 0.38 | 3.30 | 0.03 | 0.03 | 5.22 |
| q01 | 4 | branch | 24.86 | 2.14 | 5.44 | 0.12 | 0.07 | 8.85 | 0.62 | 1.74 | 0.02 | 0.02 | 5.49 |
| q01 | 16 | base | 38.60 | 2.20 | 9.65 | 0.19 | 0.08 | 14.47 | 0.58 | 5.40 | 0.04 | 0.04 | 5.33 |
| q01 | 16 | branch | 27.15 | 2.20 | 5.59 | 0.14 | 0.05 | 10.15 | 1.03 | 1.98 | 0.05 | 0.03 | 5.54 |

What the branch removed, at 16 processors:

- **Decoding and copying** fell from 5.98 G and 3.47 G to 1.63 G and 0.56 G on Q6, and from 4.02 G
  and 1.95 G to 1.55 G and 0.62 G on sum4. The base decoded 65,536-row batches on 16 partitions at
  once and its Parquet predicate cache copied every cached row; the post-decode path and the
  4,096-row batch (section 8) take that away, and the cycles per instruction fall with it.
- **`FilterExec`** fell from 2.65 G to 0.05 G on Q6: the filter is exact and applied once.
- **The row filter** grew from 0.54 G to 0.71 G on Q6, because the decimal leaves now run in the
  reader instead of above it.

What is left. Decompression is about 2.1 G per query on every wheel and every processor count,
and is now 36 to 41 % of the branch's cycles on Q6 and sum4: the files are zstd, and the reader
does not decompress them faster. Decoding is about 1.6 G. DuckDB's Q6 takes 5.77 G at 16
processors against the branch's 5.96 G.

Measured above the scan and not changed: Q1's aggregate, `DecimalSumGroups` and
`DecimalAvgGroups` with their arithmetic, takes 10.2 G at one processor and 10.2 G at 16 on the
branch; on the base it grows from 9.3 G at one processor to 14.5 G at 16. It is a third of Q1's
cycles; sum4's `sum_decimal::exact_total` takes 0.3 G. Q1 at one processor reads 8 % more cycles on
the branch at load 43 for the same instructions (80.34 G against 80.76 G); earlier rounds at load
35 to 39 had it equal (7.727 s and 7.658 s).

## 5. Targets

`l16`, best of 5 in two alternating rounds, DuckDB in the same rounds. Three runs: the final wheel
at load 47 to 75, the earlier wheel at load 30 to 43, and the earlier wheel at load 15 to 17 for
the 16-processor cells. Seconds.

| Cell | Target | Base | Branch | DuckDB | Load | Met |
|---|---|---:|---:|---:|---|---|
| Q6, 16 processors, wall | ≤ 0.20 | 0.555 | 0.166 | 0.142 | 47–75 | yes |
| | | 0.441 | 0.149 | 0.153 | 30–43 | yes |
| | | 0.574 | 0.169 | 0.161 | 15–17 | yes |
| Q6, 16 processors, user + system | ≤ 2.4 | 4.36 | 1.83 | 1.68 | 47–75 | yes |
| | | 3.83 | 1.75 | 1.66 | 30–43 | yes |
| Q6, 1 processor | ≤ 1.8 | 2.135 | 1.500 | 1.362 | 46–73 | yes |
| | | 2.033 | 1.780 | 1.277 | 31–44 | yes |
| sum4, 16 processors, wall | ≤ 0.18 | 0.346 | 0.188 | 0.144 | 47–75 | no |
| | | 0.318 | 0.184 | 0.126 | 30–43 | no |
| | | 0.354 | 0.159 | 0.143 | 15–17 | yes |
| decode, 16 processors, user | ≤ 1.5 | 2.41 | 1.37 | – | 47–75 | yes |
| | | 2.00 | 1.36 | – | 30–43 | yes |
| order point lookup, 16 processors | within 5 % at the median | 0.016 | 0.015 | 0.028 | 47–75 | yes |
| order point lookup, 1 processor | within 5 % | 0.013 | 0.012 | 0.022 | 46–70 | yes |
| `count(*)`, 16 processors | within 5 % | 0.007 | 0.007 | 0.002 | 48–75 | yes |
| Q1, 16 processors | measure | 1.260 | 0.742 | 0.449 | 47–75 | – |
| Q1, 1 processor | measure | 7.069 | 6.863 | 4.657 | 46–74 | – |

DuckDB answers `decode`, the counts of four columns, from the file's statistics.

sum4 at 16 processors meets 0.18 s only on a quiet host. At load 30 and above it reads 0.184 to
0.188 s, 1.3 to 1.5 times DuckDB in the same rounds; its cycles per query are 5.18 G against
DuckDB's 5.92 G (section 4), so the gap is wall time under contention, not work.

Q6 on `l1` and `l1000` against `l16` at 16 processors, three alternations of the final wheel in
the same minute, and the earlier rounds (the layouts round's `l1000` cells overlapped another test run
on the same host and were rerun):

| Run | Load | `l16` | `l1` | `l1000` | `l1` / `l16` | `l1000` / `l16` |
|---|---|---:|---:|---:|---:|---:|
| final wheel, alternation 1 | 71–74 | 0.166 | 0.199 | 0.249 | 1.20 | 1.50 |
| final wheel, alternation 2 | 74–76 | 0.162 | 0.178 | 0.206 | 1.10 | 1.27 |
| final wheel, alternation 3 | 76–77 | 0.181 | 0.208 | 0.265 | 1.15 | 1.46 |
| earlier wheel, layouts round | 17–53 | 0.153 | 0.169 | – | 1.10 | – |
| earlier wheel, `l1000` rerun | 24–29 | 0.190 | – | 0.207 | – | 1.09 |
| earlier wheel, partition run | 25–31 | 0.231 | 0.314 | 0.327 | 1.36 | 1.42 |

The target holds for `l1` and fails for `l1000` on a loaded host. `l1000` costs more processor
time per query: 17.0 G instructions and 7.7 G cycles against 15.3 G and 6.1 G for `l16`, 2.33 s
against 1.86 s at load 72 to 74. The extra 1.6 G cycles are dictionary decoding (each of the 1,138
files carries its own dictionaries, +0.17 G), copying and zeroing (+0.28 G), allocation (+0.26 G),
scheduling (+0.18 G) and per-file setup in the reader: field-id maps, schema filtering, the
`INT96` visitor and hashing (about +0.2 G). With 25 % more work, the 16-processor wall time cannot
stay within 1.2 times once the processors are contended. This is not fixed here (section 9).

## 6. Merge-on-read and memory

Three merge-on-read copies of `l16`: `mor_pos` (format 2, position deletes of the rows with
`l_orderkey % 100 = 7`, 26 data files and 26 delete files), `mor_dv` (format 3, the same rows as
deletion vectors), and `mor_eqk` (format 2, 32 data files, one equality-delete file of 60 order
keys, `l_orderkey % 1000000 = 7`, written by
[equality_delete_bed.rs](../../crates/repark-iceberg/tests/equality_delete_bed.rs)). Best of 5 in
two alternating rounds, seconds; `count(*)` on the final wheel, the other cells on the wheel
before the batch-size change of section 8, which they do not reach.

| Table | Cell | 1 processor, base → branch | 4 processors | 16 processors | Load |
|---|---|---|---|---|---|
| `mor_pos` | `count(*)` | 0.083 → 0.083 | 0.041 → 0.037 | 0.027 → 0.025 | 43–44 |
| `mor_pos` | Q6 | 2.292 → 1.707 | 0.849 → 0.485 | 0.452 → 0.183 | 18–24 |
| `mor_pos` | sum4 | 1.561 → 1.589 | 0.554 → 0.461 | 0.307 → 0.169 | 18–24 |
| `mor_dv` | `count(*)` | 0.041 → 0.043 | 0.022 → 0.021 | 0.022 → 0.024 | 44–45 |
| `mor_dv` | Q6 | 2.255 → 1.689 | 0.829 → 0.470 | 0.485 → 0.206 | 17–21 |
| `mor_dv` | sum4 | 1.561 → 1.527 | 0.534 → 0.417 | 0.329 → 0.167 | 17–21 |
| `mor_eqk` | `count(*)` | 2.486 → 2.591 | 0.706 → 0.726 | 0.263 → 0.261 | 42–50 |
| `mor_eqk` | Q6 | 4.511 → 3.953 | 1.398 → 1.145 | 0.607 → 0.372 | 23–32 |
| `mor_eqk` | sum4 | 3.789 → 3.786 | 1.165 → 1.085 | 0.497 → 0.334 | 23–32 |

The cells where the branch reads slower are within the noise of these loads. At one processor the
instructions and cycles per `count(*)` are equal: 33.375 G and 33.390 G instructions on `mor_eqk`,
0.305 G and 0.307 G on `mor_dv`, 0.564 G and 0.566 G on `mor_pos`, with cycles within 2 % either
way. Six more alternations of `mor_dv` `count(*)` at 16 processors give a median of 0.0213 s
before and 0.0188 s after. The first branch wheel did read `count(*)` slower at 16 processors,
0.027 s against 0.022 s on `mor_pos`: a scan that reads no column decoded 4,096-row batches, and
base with 4,096-row batches read the same 0.025 s. Section 8 keeps the session batch for such
scans.

**Equality deletes cost rows × keys when the key is not read.** A first bed deleted one order in
a hundred, 150,000 keys. A `count(*)`, Q6 or sum4 does not project `l_orderkey`, so the reader
cannot use its key-set path and ANDs one `l_orderkey <> k` leaf per key into the row filter. No
`count(*)` finished in 300 s, on base or on the branch. A bed of 600 keys took 3.5 s on 8
processors, 23 s of processor time. This is unchanged by this branch and is left for the owner
(section 9).

Memory, peak resident set of one process running one cell three times, 16 processors, load 54 to 71:

| Table | Cell | Base MB | Branch MB |
|---|---|---:|---:|
| `l16` | `count(*)` | 169 | 175 |
| `l16` | sum4 | 638 | 578 |
| `l16` | Q6 | 1,115 | 574 |
| `l16` | Q1 | 892 | 701 |
| `l20000` | `count(*)` | 539 | 542 |
| `l20000` | sum4 | 939 | 994 |
| `l20000` | Q6 | 1,009 | 943 |
| `l20000` | Q1 | 1,098 | 925 |
| `mor_pos` | Q6, 16 processors | 1,394 | 823 |
| `mor_eqk` | Q6, 16 processors | 1,315 | 787 |

Smaller batches and the post-decode path lower the peak on every filtered cell. `l20000` sum4 rises
6 %. In the ten timing processes of each wheel that ran sum4 on `l20000` at 16 processors, beside
Q6, the peaks span 872 to 1,108 MB on base and 966 to 1,089 MB on the branch, so the rise is inside
the run-to-run spread.

## 7. The differential

[scan_differential.rs](../../vendor/iceberg-rust/crates/integrations/datafusion/tests/scan_differential.rs)
runs in the vendored crates' workflow on every pull request. For each seed it builds a table in
a memory catalog: v2 or v3, two to four appends of generated rows in files of small row groups,
a schema change (int to long, float to double, decimal(9,2) to decimal(18,2), an added column,
a renamed column), one to three more appends, position deletes or deletion vectors, equality
deletes, and a new partition spec with more rows. Columns are long, int, float, double, decimal,
date, timestamp, string, boolean and a struct, from small sets of values so that filters match:
nulls in every nullable column, NaN, `-0.0` and `0.0` among the floats, and the empty string and
shared prefixes among the strings.

It then reads the table three ways and compares every row:

1. once, unpushed and on one partition, into a memory table that DataFusion filters (the
   reference);
2. `SELECT *` with the filter, on 3 to 8 partitions, pushed into the reader, split by
   `balance.rs` where it can;
3. `SELECT id, <the filter's columns>` with the filter, the narrow form that takes the
   post-decode path, and `count(*)` with the filter.

A pushed read may lack only rows holding NaN in a float column the filter names, which statistics
pruning drops as Iceberg Java drops them (section 2); any other missing row, and any extra row,
fails the run, and the summary counts the NaN rows so accepted.

Filters are generated trees of depth two over comparisons with the literal on either side,
`IN`, `NOT IN`, `IS NULL`, `IS NOT NULL`, `BETWEEN`, `NOT BETWEEN`, `LIKE 'prefix%'`,
`NOT LIKE`, `isnan`, a cast to `BIGINT`, `NOT`, `AND` and `OR`. Literals include NaN and `-0.0`,
decimals of another scale and integers against decimals, and ±3,000,000,000 against int
columns. The run fails if no filter was applied only by the reader,
or if no table read on more partitions than files was split. `SCAN_DIFFERENTIAL_SEED`,
`SCAN_DIFFERENTIAL_TABLES` and `SCAN_DIFFERENTIAL_FILTERS` widen it.

On the final code the default run, seeds 1 to 12, built 12 tables of 62 data files, applied 480
filters, 138 of them only in the reader, and compared 4,587,550 rows; 3,501 rows were NaN rows lost
to statistics pruning, and 6 of the 6 tables read with more partitions than files had a file split.
A wide run, `SCAN_DIFFERENTIAL_SEED=13 SCAN_DIFFERENTIAL_TABLES=100 SCAN_DIFFERENTIAL_FILTERS=40`,
built 100 tables of 500 data files, applied 4,000 filters, 1,234 of them only in the reader, and
compared 38,270,968 rows, 6,682 of them NaN rows lost to pruning; 55 of the 55 tables read with
more partitions than files had a file split.

Three defects planted one at a time, each caught at seed 1 within a second of reading:

| Plant | Where | First failure |
|---|---|---|
| Drop the `IS NOT NULL` guard of a negated leaf | `sql_exact.rs` | `NOT ((NOT (st['a'] < 5)) AND …)`: 6,316 rows against 6,251 |
| Double each piece's length | `balance.rs` | 14,162 rows against 10,127, the pushed read has an extra row |
| Do not advance the row-group base before skipping a row group | `reader.rs`, position deletes | 10,196 rows against 10,199, the pushed read lacks a live row |

## 8. The read batch size

The reader decoded batches of the session batch size, 65,536 rows by default
(`spark.sql.execution.arrow.maxRecordsPerBatch`, alias `repark.batch.size`). On the base, Q6 at
16 processors spent 14.0 G cycles per query with that batch, 10.9 G with 8,192 rows and 7.8 G with
4,096, for about the same instructions (15.2 G to 15.6 G). The cycles fall and the instructions do
not, so the likely cause is the caches: sixteen partitions holding 65,536 rows of four columns each. At one processor the small batch costs: sum1 and sum4
run 1.5 % and 2.8 % more instructions at 4,096 rows.

So the new setting `iceberg.read_batch_size` defaults to `0`: the session batch size when the scan
has one partition, and at most 4,096 rows when it has more and reads a column or a filter. A
`count(*)` over a table with deletes reads neither, and at 4,096 rows it ran 5 to 6 ms slower at 16
processors (section 6), so it keeps the session batch. A positive value is used as it is.
`scan_tests.rs` holds the rule.

Measured with `perf stat`, per query, one processor, the same minute (load 31 to 34):

| Cell | Base, instructions | This branch, instructions | Base, cycles | This branch, cycles |
|---|---:|---:|---:|---:|
| `sum1` | 8.487 G | 8.488 G | 2.52 to 2.80 G | 2.45 to 2.48 G |
| `sum4` | 12.563 G | 12.564 G | 4.68 to 5.35 G | 4.50 to 4.66 G |

This is also the cost of the metrics when nobody asks for them: 0.01 % of the instructions. The
counters are per file and per row group, and the clocks are read once per batch and per file, never
per row.

## 9. Left for the owner

- **`iceberg.*` options in RePark sessions.** A RePark session does not register
  `IcebergScanOptions`, so `iceberg.read_batch_size`, `iceberg.multi_partition_scan`,
  `iceberg.data_file_concurrency` and `iceberg.row_selection_enabled` are accepted by `SET` and
  `conf.set` and have no effect; a RePark session runs the defaults. This was so before this
  branch for the three older keys.
- **NaN rows and statistics pruning.** Kept as Spark 4.1.2 with Iceberg 1.11.0 answers them
  (section 2). DataFusion's own filter would keep those rows; the native door follows the same
  scan.
- **Float, double, timestamp and binary filters** still run twice, in the reader and above it.
- **Equality deletes whose key is not projected** cost rows × keys (section 6): the reader ANDs
  one leaf per key into its row filter instead of reading the key column and probing its key set.
- **`l1000` against `l16`** (section 5): per-file costs in the reader.
- **`repark-distributed`** replaces the scan with a plain Parquet read of its file groups; it now
  applies the scan's exact filters, and, as before this branch, it does not apply deletes.


## 10. A limit reaches the scan, December 24

After section 3, a `LIMIT` still stopped above the scan. On one partition the reader gathered a
whole batch or row group of matching rows before the limit above it could stop it, and a filtered
`LIMIT 10` became 1.6 to 5.6 times slower than before this document's change. On several partitions
the scan dropped the limit, every partition started, and a plain `LIMIT 10` on 16 processors read up
to 400 MB where one processor read 29 MB.

| Item | Value |
|---|---|
| Base | `91c9a0f39`, `staging` before section 3's change; release wheel SHA-256 `a1d7cfc1d4cdf7cbbd68a02beed8e97a0e7b027788f9432d4985c40002cd8943` |
| Staging | `b62344770`; release wheel SHA-256 `9e3a9c1cf85610bc0bf0da8d33f18d9e858dc53cf8496feefdc296d0b6a7a2e1` |
| Change | `1294c7022`; release wheel SHA-256 `2232ac1323b2cbde9f56a48a7e8c1580d7fadee22a26b928178aec381f0a2e94` |
| Host | as above; one processor is 16, sixteen are 16 to 31 |
| Table | `l16` |
| Runs | three rounds in alternating order, best of 15 samples (9 for the display cells); megabytes are `rchar` of the best sample |

### How a limit reaches a leaf

DataFusion 54.1.0's `LimitPushdown` hands a leaf `with_fetch(skip + fetch)` when only nodes that
keep every row stand between it and the limit (`CooperativeExec`, `ProjectionExec`, `UnionExec`), and
gives a merging node such as `CoalescePartitionsExec` the same fetch, so the leaf's fetch is a cap on
each of its partitions and the node above keeps the total. Its own Parquet scan works the same way:
one count per file stream. The scan had no `fetch`, so the rule put `LocalLimitExec` and
`GlobalLimitExec` above it and the reader never knew the limit.

### The change

- **The scan takes the fetch** (`fetch`, `with_fetch`) as a cap on each partition, and its line in
  `EXPLAIN` ends `fetch=<cap>`. The reader wraps each partition's stream in a counter that stops after
  the cap, after every delete and filter the scan applies. It hands the cap to the Parquet reader
  only when no row is removed after decoding: a pushed row filter, position deletes and deletion
  vectors are applied inside the reader, while the predicate applied after decoding, equality deletes
  with their key projected, Avro and ORC files, and `_pos`, `_row_id` and `_deleted` remove rows
  later, so there the counter alone stops the partition.
- **The page index stays** for a capped read whose cap reaches the Parquet reader, so it fetches only
  the pages its first rows lie in. Before, a filter whose page index kept every row (`l_quantity = 7`)
  stripped the index, and the read fetched whole column chunks.
- **A scan for a write refuses a cap**: the scan builder, the partition work and the plan node each
  refuse a cap on a file-prune-only scan, so `DELETE`, `UPDATE` and `MERGE` read every row of the files
  they rewrite.
- **The first partition runs alone.** DuckDB and Polars share one count across their threads (an
  atomic counter in the streaming limit, a stop token from the slice node), and plan a limit from row
  counts only when nothing removes rows; neither keeps a filtered scan from starting every thread.
  Here the partitions of one execution share a gate. The first partition polled runs; the others wait
  until it either fills the cap, and then end without opening a file, or falls short: it returns
  fewer rows than the cap, looks at 65,536 rows without filling it, ends or is dropped, and then they
  read as before. Ending without rows is exact because the node above holds the cap on the union of
  the partitions, which the first one has already filled. The gate lives on the plan node for one
  execution, as DataFusion's `DataSourceExec` keeps its sibling state; a new gate starts once every
  stream of the last is gone, and `reset_state` starts one too.
- **`repark-distributed`** carries the limit in the scan spec (codec version 3) and puts it over the
  Parquet read that replaces the scan.

### Measured

| Cell | Processors | Base s | Staging s | Change s | Base MB | Staging MB | Change MB |
|---|---:|---:|---:|---:|---:|---:|---:|
| `SELECT * … WHERE l_quantity = 7 LIMIT 10` | 1 | 0.031 | 0.172 | 0.017 | 28.8 | 29.6 | 6.5 |
| `SELECT * … WHERE l_quantity = 1 AND l_discount = 0.10 AND l_tax = 0.08 LIMIT 3` | 1 | 0.031 | 0.096 | 0.018 | 28.8 | 30.5 | 6.5 |
| `SELECT * … WHERE l_quantity < 24 LIMIT 10` | 1 | 0.032 | 0.055 | 0.017 | 28.8 | 29.6 | 6.5 |
| `SELECT l_orderkey … WHERE l_partkey = 155190 LIMIT 1` | 1 | 0.024 | 0.048 | 0.010 | 5.1 | 9.6 | 5.1 |
| `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 LIMIT 10` | 1 | 0.008 | 0.020 | 0.007 | 2.3 | 2.3 | 0.9 |
| `SELECT l_quantity … WHERE l_quantity = 7 LIMIT 10` | 1 | 0.004 | 0.011 | 0.004 | 0.8 | 1.5 | 0.8 |
| `SELECT l_partkey … WHERE l_partkey = 155190 LIMIT 1` | 1 | 0.021 | 0.034 | 0.007 | 4.0 | 7.5 | 4.0 |
| `SELECT l_partkey, l_quantity … WHERE l_partkey = 155190 AND l_quantity > 0 LIMIT 1` | 1 | 0.022 | 0.042 | 0.009 | 4.8 | 9.0 | 4.8 |
| `SELECT * … LIMIT 10` | 1 | 0.030 | 0.029 | 0.016 | 28.8 | 28.8 | 5.7 |
| `SELECT * … LIMIT 1000` | 1 | 0.037 | 0.037 | 0.023 | 28.8 | 28.8 | 5.7 |
| `SELECT * … WHERE l_quantity = 7 LIMIT 10` | 16 | 0.066 | 0.120 | 0.018 | 258.9 | 64.2 | 6.5 |
| `SELECT * … WHERE l_quantity = 1 AND l_discount = 0.10 AND l_tax = 0.08 LIMIT 3` | 16 | 0.064 | 0.148 | 0.025 | 287.7 | 416.9 | 6.5 |
| `SELECT * … WHERE l_quantity < 24 LIMIT 10` | 16 | 0.069 | 0.078 | 0.018 | 402.8 | 246.0 | 6.3 |
| `SELECT l_orderkey … WHERE l_partkey = 155190 LIMIT 1` | 16 | 0.031 | 0.033 | 0.016 | 101.2 | 126.3 | 23.9 |
| `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 LIMIT 10` | 16 | 0.010 | 0.034 | 0.007 | 38.0 | 23.1 | 0.8 |
| `SELECT l_quantity … WHERE l_quantity = 7 LIMIT 10` | 16 | 0.005 | 0.006 | 0.005 | 12.7 | 11.5 | 0.8 |
| `SELECT l_partkey … WHERE l_partkey = 155190 LIMIT 100` (25 rows) | 16 | 0.127 | 0.090 | 0.107 | 230.0 | 230.0 | 230.0 |
| `SELECT * … LIMIT 10` | 16 | 0.063 | 0.045 | 0.014 | 230.2 | 24.5 | 5.7 |
| `SELECT * … LIMIT 1000` | 16 | 0.069 | 0.052 | 0.026 | 460.3 | 268.2 | 5.7 |
| `show()` of 20 rows | 1 | 9.137 | 9.149 | 9.061 | 1,679.0 | 1,679.0 | 1,656.0 |
| `show()` of 20 rows | 16 | 1.517 | 1.051 | 1.064 | 2,110.6 | 2,071.5 | 1,655.9 |
| `limit(10).toPandas()` | 16 | 0.075 | 0.052 | 0.016 | 460.3 | 334.9 | 5.1 |
| `take(5)` | 16 | 0.067 | 0.049 | 0.019 | 402.7 | 200.9 | 5.1 |

Load 15 to 79. On 16 processors a `LIMIT 10` now reads what it reads on one, with a filter or
without, and takes the same time. The 16-processor megabytes of base and staging move with the
schedule from run to run; the change's do not, because the other partitions do not start. The cold
first run of a process reads 40 to 75 MB more than a warm one on every build (metadata and footers);
one round's best sample of the 25-row cell was its cold one, so the table takes the warm samples,
which read 230.0 MB on all three builds.

The first partition is worth what it saves; what it costs falls on filters that match few rows,
whose other partitions wait for one step of the first. Nine warm samples, two rounds, the best:

| Statement | Processors | Without the first partition alone s | With it s | Without MB | With MB |
|---|---:|---:|---:|---:|---:|
| `SELECT * … WHERE l_quantity = 7.5 LIMIT 10`, no row | 16 | 0.064 | 0.061 | 45.3 | 45.3 |
| `SELECT l_orderkey … WHERE l_partkey = 155190 LIMIT 1` | 16 | 0.016 | 0.014 | 39.2 | 4.4 |
| `SELECT * … LIMIT 10` | 16 | 0.024 | 0.018 | 45.4 | 5.1 |

`EXPLAIN ANALYZE` of `SELECT * … WHERE l_quantity = 7 LIMIT 10` on 16 processors, the scan line:

    IcebergTableScan … predicate:[l_quantity = 7.00] N=16 fetch=10, metrics=[output_rows=10, …
      bytes_read=6.29 M, files_opened=1, requests=9, row_groups_considered=1, rows_emitted=10, …]

and of `SELECT * … LIMIT 10`: `N=16 fetch=10`, `bytes_read=5.12 M`, `files_opened=1`, `requests=7`.
On one processor the scan emits 10 rows from 7.02 MB and 5.70 MB. On staging the limit stood above
the scan (`GlobalLimitExec` on one partition, `CoalescePartitionsExec: fetch=10` over
`LocalLimitExec` on sixteen): on one processor the scan emitted 21,110 rows from 30.10 MB and
65,536 rows from 28.79 MB; on sixteen it emitted 4,096 rows in both, and the plain limit read
392.5 MB from 15 files.

Section 3's cells by user-mode instructions per query, `perf stat`, (runs of 6 − runs of 1) / 5,
the least of two rounds, staging against the change:

| Table | Cell | Processors | Staging G | Change G | Change |
|---|---|---:|---:|---:|---:|
| `l16` | `q06` | 1 | 14.698 | 14.698 | 0.00 % |
| `l16` | `q06` | 16 | 15.277 | 15.325 | +0.32 % |
| `l16` | `sum4` | 1 | 12.564 | 12.564 | 0.00 % |
| `l16` | `sum4` | 16 | 12.991 | 12.907 | −0.65 % |
| `l16` | `q01` | 1 | 80.343 | 80.343 | 0.00 % |
| `l16` | `q01` | 16 | 82.169 | 82.178 | +0.01 % |
| `l16` | `count` | 1 | 0.026 | 0.026 | +0.37 % |
| `l16` | `order_point` | 1 | 0.076 | 0.075 | −0.45 % |
| `mor_pos` | `q06` | 1 | 16.050 | 16.049 | −0.01 % |
| `mor_pos` | `q06` | 16 | 17.004 | 17.027 | +0.13 % |
| `mor_pos` | `count` | 1 | 0.573 | 0.573 | +0.04 % |

The small cells on 16 processors, again with runs of 21 against runs of 1, three rounds: `order_point`
0.074 against 0.074 G (−0.89 %), `mor_pos` `count` 0.889 against 0.910 G (+2.38 %). `l16` `count`
costs 0.02 to 0.04 G on 16 processors and changes sign from one measurement to the next (−94 %, then
+127 %): it is answered from the table's metadata and starts sixteen idle workers, whose own
instructions are all there is to count. None of these cells has a limit, so none takes a cap or the
gate.

### TPC-H

All 22 queries at scale 10 over Iceberg tables written by the base wheel into one warehouse that
both wheels read, so the files are the same. The run used release wheels of staging `b62344770` (base)
and of this change, 16 processors, four alternating rounds of three runs each, the best of the
twelve, at a load of 11 to 18. The answers are equal for all 22 queries, both exactly and after
rounding to nine digits. `EXPLAIN` of the 22 queries on this change shows 87 Iceberg scans and none
with a `fetch`: no TPC-H query has a limit that reaches a scan, so the cap and the first partition
running alone never run there.

| Query | Base s | This change s | Ratio |
|---|---:|---:|---:|
| Q01 | 0.555 | 0.552 | 1.00 |
| Q02 | 0.470 | 0.481 | 1.02 |
| Q03 | 0.460 | 0.480 | 1.05 |
| Q04 | 0.238 | 0.238 | 1.00 |
| Q05 | 0.682 | 0.682 | 1.00 |
| Q06 | 0.154 | 0.149 | 0.97 |
| Q07 | 1.804 | 1.777 | 0.98 |
| Q08 | 0.799 | 0.805 | 1.01 |
| Q09 | 1.274 | 1.286 | 1.01 |
| Q10 | 1.107 | 1.028 | 0.93 |
| Q11 | 0.271 | 0.291 | 1.08 |
| Q12 | 0.507 | 0.498 | 0.98 |
| Q13 | 0.467 | 0.481 | 1.03 |
| Q14 | 0.276 | 0.276 | 1.00 |
| Q15 | 0.759 | 0.770 | 1.01 |
| Q16 | 0.529 | 0.504 | 0.95 |
| Q17 | 1.331 | 1.319 | 0.99 |
| Q18 | 2.970 | 3.018 | 1.02 |
| Q19 | 0.472 | 0.471 | 1.00 |
| Q20 | 0.699 | 0.661 | 0.95 |
| Q21 | 2.153 | 1.973 | 0.92 |
| Q22 | 0.315 | 0.304 | 0.96 |
| sum | 18.294 | 18.046 | 0.99 |

Q11 was rerun alone, nine runs a round over four alternating rounds, and came out at 0.270 against
0.271 s (1.00); Q03 at 0.462 against 0.465 s (1.01). Two earlier runs used a warehouse written by
each wheel, two alternating rounds each. The first ran beside a build and the second at a load of 8
to 26. Their sums were 0.89 and 1.00, but the queries above 1.05 differed from run to run: nine in
the first and five in the second (Q02, Q18, Q19, Q20, Q21), and only Q20 and Q21 were above 1.05 in
both. Neither Q20 nor Q21 is above 1.00 here.

### Correctness

`tests/scan_limit_differential.rs` writes tables of small row groups in format 2 and 3 with schema
evolution, one Avro and one ORC file each, position deletes or deletion vectors, two equality
deletes (one of the first rows in planner order) and partition evolution, and runs `LIMIT` from 0 to
past the row count, with and without `OFFSET`, under exact and inexact filters, on 1 and 16
partitions. Every answer has `min(limit, qualifying − offset)` rows, every row qualifies, no row is
deleted, and on one partition the rows are the first in planner order. Default: seeds 1 to 4, 31
files, 28 filters, 2,352 limited queries, 4,423,940 rows; 360 scans capped on each partition count.
Four planted defects are each caught at the first seed: the cap counted before an equality delete,
the cap counted before the filter applied after decoding, a partition that stops one row early, and
a first partition that ends the others after any batch.

### Left

- **An offset is still skipped above the scan**: the scan reads `skip + fetch` rows.
- **A capped read whose filter covers its projection** (the predicate applied after decoding) still
  decodes whole row groups of those columns; the cap cannot reach the Parquet reader there.
- **One plan executed twice at once** would share one gate, as two concurrent executions of one
  `DataSourceExec` share its file queue. Nothing in the tree does it; a plan executed again after
  the last has ended gets a new gate.

## 11. Winning back what the scan limit cost, December 24

Section 10's limit left ten statements slower than before it (the card
ICEBERG-SCAN-LIMIT-FOLLOW-UPS-1 of 24 December), and a read that needs no column failed on ORC and
Avro data files (the card ICEBERG-EMPTY-PROJECTION-ORC-AVRO-1). The reasons below are why each
change of #1718 is shaped as it is.

### A read that needs no column, on ORC and Avro

The Parquet reader returns batches with no columns and a row count when a statement needs no column
(`SELECT count(*)`, `SELECT 1`). The ORC and Avro readers built their batches with
`RecordBatch::try_new`, which refuses a batch with neither a column nor a row count, so every such
statement on those formats failed. Both now build the batch with the row count given, on every path
that reaches them: the whole-file read, the deletes and the residual applied after it, and the cap.

### A count over a limit is answered from statistics again

`AggregateStatistics` answers `count(*)` from an exact row count and runs before `LimitPushdown`.
The provider's `scan` received the limit and the scan, holding it, reported its row count as
unknown, so the count over a limit lost its constant plan. The provider now leaves the limit that
arrives through `scan` off the scan: the scan reports the table's exact count, `GlobalLimitExec`
turns it into `min(rows - skip, fetch)` through `Statistics::with_fetch`, the count is answered
without a scan, and `LimitPushdown` still hands the scan its cap through `with_fetch` where a scan
runs. On one processor, where the scan has one partition, the count is a constant too; before #1711
it scanned there (`GlobalLimitExec` over a scan of `N=1`). Two nodes had relied on the limit
arriving through `scan`: the held conform node over a session table now passes a limit through to
the scan below it (`supports_limit_pushdown`), and the distributed scan spec now applies its limit
with `with_fetch`.

### A limit that cannot be filled does not wait

The other partitions started once the first had looked at 65,536 rows without filling the cap, but
the gate checked that only when the first partition returned `Pending`. A read that filters after
decoding loops inside one poll until it has a batch, so it returned `Pending` about once a row
group, and a limit that could not be filled waited most of a row group. The first partition's read
metrics now carry a watch: the poll that adds the rows that reach the threshold opens the gate at
once.

Opening at 65,536 rows for every cap then started the others on statements that the first partition
fills after a longer look. On `l16` the key 155190 appears 25 times in 59,986,052 rows; in four of
the 16 files its first row lies inside the first row group of 1,048,576 rows, at 111,915 to 704,361.
A `LIMIT 1` on it read 42 MB where it had read 4 MB after #1711 and took 1.15 times as long on 16
processors. So the rows the first partition may look at alone scale with the cap: 1,048,576, the
rows of a row group of the default size, divided by the cap, and never fewer than 65,536. A `LIMIT
1` waits for one row group, as it did after #1711; a cap of 16 or more waits for 65,536 rows, so a
`LIMIT 100` that cannot be filled starts the others almost at once. What is given up: a `LIMIT 1` to
`LIMIT 15` that cannot be filled still waits for up to one row group of the first partition, as
after #1711.

### The fixed cost on a table with deletes

On the table with position deletes, the first partition of a small limit spent its time loading its
position deletes: inflating the delete files and inserting each position into the data file's bitmap
one at a time. The parse now collects each run of rows that name one data file, sorts and dedups it,
and appends it in one call, then joins it to what the file already has.

### Rows that a delete removes are rows looked at

Rows removed by a position delete, a deletion vector or an equality delete now count toward the
threshold. The Avro and ORC reads and the Parquet read that projects `_pos` now record what the
deletes and the residual remove, each row once, by the first thing that removed it. The Parquet read
counts a file's position deletes when it opens the file, for the whole task; a first partition whose
task has as many deleted rows as its threshold, 65,536 at a cap of 16 or more, therefore opens the
gate when it opens that file, even if its first batch would have filled the cap. No file of the
timing tables has more than 40,280.

### What the small-limit test pins

The test that pinned `files_opened == 1` pinned the gate's schedule. Its replacement pins what a
user is promised, exactly the rows asked for and each a distinct row of the table, and two bounds of
the gate that hold under any schedule: no partition of one run returns more than the cap, and the
run opens no more files than it has partitions (1 to 8 of 16 files on eight partitions).

### One gate for each run

The gate lived on the plan node, so two runs of one physical plan at the same time shared it, and
the first partition of one run could fill its cap and end every partition of the other with no rows.
The slot now keeps one gate for each run, found by the task context the run executes its partitions
with (`Arc::ptr_eq`, held weakly, pruned when either is gone). Partitions executed with different
task contexts each lead a gate of their own and read as a scan without a gate does. Through SQL, two
concurrent `collect` calls of one plan returned every row even before the change, because local
reads finish inside a partition's first poll and each partition then leads a fresh gate; the loss
shows when one plan's partitions are executed for two runs at once, which the test does. Its cost,
in user instructions a statement on 16 processors, is within what an ungated count varies by: +0.009
% on `SELECT * … LIMIT 10`, +0.03 % on a filtered `LIMIT 10`, +0.0002 % on the limit that cannot be
filled, against +0.02 % on `count(*)` of the table with deletes.

### Measured

| Item | Value |
|---|---|
| Before #1711 | `staging` `72c87ec10`, artifact `timing-wheel-manylinux-x86_64` of run 51637233694, SHA-256 `ae3e7916d1a807403e3e092fee7d2d8f2ed2fe74ed0ff1d7f9adc7fecbc85db7` |
| After #1711 | `0333c31d4`, the same artifact of run 51651369705, SHA-256 `219fa51a8a3fc8a0d71aaee6ae004f22c92a2ea6613ca3eba9ff877a55d206f8` |
| Now | `702fa77b6` merged with `staging` `8186612f0` as `7c1da69b4`, the same artifact of run 51697103633, SHA-256 `197833d22ab7ae20be3feb4bd232670261c6ebf84980726112ef8547abcf9e04` |
| Host | as above; one processor is 16, sixteen are 16 to 31 |
| Tables | `l1`, `l16`, `mor_pos`, `mor_dv` and `mor_eq`, the layouts of the table at the top of this document |
| Runs | one process for each wheel, every statement run once in each before it is timed; then adjacent pairs, the order of the two wheels alternating from pair to pair. Each side of a pair is the best of three runs (one for `show()`), and its megabytes are `rchar` of that run. A ratio is the median of the pairs' ratios; a time or a size is the median over the pairs, and the time now is that of the pairs against before. 12 pairs a statement, 24 for the fifteen timed again |
| Load | 9.1 to 18.9 on sixteen processors, 3.6 to 18.2 on one |

The card's ten statements, on the processor count the card names and on the other:

| Statement | Processors | Before ms | After ms | Now ms | Now / before | Now / after | Before MB | After MB | Now MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `SELECT count(*) FROM (SELECT * FROM t LIMIT 100)`, table of one file | 1 | 5.04 | 5.03 | 4.76 | 0.941 | 0.946 | 0.00 | 0.00 | 0.00 |
| `SELECT count(*) FROM (SELECT * FROM t LIMIT 100)`, table of one file (card) | 16 | 7.48 | 8.28 | 7.39 | 0.983 | 0.883 | 0.00 | 0.00 | 0.00 |
| `SELECT _pos, l_orderkey … LIMIT 10` (card) | 1 | 5.15 | 5.17 | 5.14 | 1.004 | 1.003 | 1.08 | 1.08 | 1.08 |
| `SELECT _pos, l_orderkey … LIMIT 10` | 16 | 9.65 | 9.78 | 8.64 | 0.948 | 0.988 | 17.18 | 17.18 | 17.18 |
| `SELECT count(*) FROM (SELECT * FROM t LIMIT 10)` | 1 | 5.11 | 5.14 | 4.83 | 0.939 | 0.946 | 0.00 | 0.00 | 0.00 |
| `SELECT count(*) FROM (SELECT * FROM t LIMIT 10)` (card) | 16 | 4.80 | 7.15 | 4.80 | 1.000 | 0.787 | 0.00 | 0.00 | 0.00 |
| `SELECT count(*) FROM (SELECT * FROM t LIMIT 100)` | 1 | 5.11 | 5.14 | 4.83 | 0.948 | 0.944 | 0.00 | 0.00 | 0.00 |
| `SELECT count(*) FROM (SELECT * FROM t LIMIT 100)` (card) | 16 | 7.50 | 8.30 | 7.42 | 0.976 | 0.892 | 0.00 | 0.00 | 0.00 |
| `limit(100).count()` | 1 | 2.96 | 3.03 | 2.75 | 0.925 | 0.917 | 0.00 | 0.00 | 0.00 |
| `limit(100).count()` (card) | 16 | 4.33 | 5.26 | 4.22 | 0.995 | 0.821 | 0.00 | 0.00 | 0.00 |
| `SELECT count(*)` | 1 | 2.77 | 2.81 | 2.75 | 0.986 | 0.982 | 0.00 | 0.00 | 0.00 |
| `SELECT count(*)` (card) | 16 | 4.28 | 4.26 | 4.25 | 0.993 | 1.004 | 0.00 | 0.00 | 0.00 |
| `SELECT l_partkey … WHERE l_partkey = 155190 LIMIT 100` (25 rows) | 1 | 917.49 | 917.45 | 920.62 | 1.003 | 1.001 | 230.04 | 230.04 | 230.04 |
| `SELECT l_partkey … WHERE l_partkey = 155190 LIMIT 100` (25 rows) (card) | 16 | 95.55 | 109.27 | 95.76 | 0.998 | 0.869 | 230.04 | 230.04 | 230.04 |
| `SELECT count(*)`, table with position deletes | 1 | 71.84 | 72.16 | 53.77 | 0.746 | 0.745 | 1.68 | 1.68 | 1.68 |
| `SELECT count(*)`, table with position deletes (card) | 16 | 20.65 | 21.49 | 17.29 | 0.813 | 0.859 | 2.25 | 2.25 | 2.25 |
| `SELECT l_orderkey … LIMIT 10`, table with position deletes | 1 | 8.49 | 7.91 | 6.37 | 0.746 | 0.805 | 1.13 | 0.25 | 0.25 |
| `SELECT l_orderkey … LIMIT 10`, table with position deletes (card) | 16 | 11.83 | 11.63 | 10.08 | 0.869 | 0.878 | 14.87 | 0.21 | 0.21 |
| `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 AND l_discount >= 0.05 LIMIT 5000`, table with position deletes | 1 | 29.76 | 25.41 | 24.04 | 0.807 | 0.944 | 2.16 | 2.16 | 2.16 |
| `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 AND l_discount >= 0.05 LIMIT 5000`, table with position deletes (card) | 16 | 26.69 | 28.73 | 25.69 | 0.956 | 0.969 | 36.97 | 36.97 | 36.97 |

Every one is at or under 1.05 times its time before #1711 and reads no more. The count over a limit
is a constant again, as before #1711. The limit that cannot be filled takes its time of before #1711
and reads the same 230.04 MB. The three statements on the table with position deletes take 0.75 to
0.96 times their time before #1711, most of it from the parse of the delete files: on point 3's own
wheel, in 24 pairs on sixteen processors, `count(*)` took 0.771 and `LIMIT 10` 0.801 times their
time before #1711.

All 78 statements, the card's and the 53 that #1711 made faster among them:

| Against | Statements | Faster | Within 5 % | Slower |
|---|---:|---:|---:|---:|
| before #1711 | 78 | 61 | 17 | 0 |
| after #1711 | 78 | 36 | 42 | 0 |
| after #1711, the 53 it made faster | 53 | | | 0 |

Every pair's two answers are equal. The first fifteen statements on sixteen processors ran beside an
unpinned build, so they were timed again in 24 pairs, and the second run is the one in these tables.

What is slower, though by less than 5 %: against after #1711, `show()` of 20 rows on sixteen
processors (1.037 on `l16`, 1.036 on `mor_pos`), `SELECT * … LIMIT 10` on `mor_eq` (1.032) and the
count over a limit on `mor_dv` (1.024) on sixteen; against before it, `show()` on one processor
(1.017 on `mor_pos`, 1.012 on `l16`). No statement reads more than after #1711 but by the schedule:
the small limits on `mor_pos` read 5.18 or 5.77 MB by which file the first partition opens, on both
builds, so the median of `take(5)` is 5.46 MB after and 5.74 MB now.

Every statement, on one processor and then on sixteen; Set marks the card's ten and the 53 that
#1711 made faster:

| Table | Statement | Processors | Before ms | After ms | Now ms | Now / before | Now / after | Before MB | After MB | Now MB | Set |
|---|---|---:|---:|---:|---:|---|---|---:|---:|---:|---|
| `l16` | `SELECT * … WHERE l_quantity < 24 LIMIT 10` | 1 | 54.02 | 17.18 | 17.07 | 0.316, faster | 0.993, within 5 % | 29.58 | 6.50 | 6.50 | #1711 faster |
| `l16` | `SELECT * … WHERE l_quantity = 7 LIMIT 10` | 1 | 171.09 | 17.04 | 16.95 | 0.099, faster | 1.001, within 5 % | 29.58 | 6.50 | 6.50 | #1711 faster |
| `l16` | `SELECT * … WHERE l_quantity = 1 AND l_discount = 0.10 AND l_tax = 0.08 LIMIT 3` | 1 | 96.14 | 18.04 | 17.97 | 0.188, faster | 0.996, within 5 % | 30.47 | 6.50 | 6.50 | #1711 faster |
| `l16` | `SELECT l_orderkey … WHERE l_partkey = 155190 LIMIT 1` | 1 | 48.07 | 9.67 | 9.61 | 0.200, faster | 0.999, within 5 % | 9.62 | 5.09 | 5.09 | #1711 faster |
| `l16` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 LIMIT 10` | 1 | 20.79 | 6.70 | 6.58 | 0.319, faster | 1.000, within 5 % | 2.33 | 0.94 | 0.94 | #1711 faster |
| `l16` | `SELECT l_quantity … WHERE l_quantity = 7 LIMIT 10` | 1 | 10.98 | 4.14 | 4.05 | 0.373, faster | 0.990, within 5 % | 1.48 | 0.79 | 0.79 | #1711 faster |
| `l16` | `SELECT l_partkey … WHERE l_partkey = 155190 LIMIT 1` | 1 | 34.13 | 7.28 | 7.25 | 0.213, faster | 1.002, within 5 % | 7.52 | 4.01 | 4.01 | #1711 faster |
| `l16` | `SELECT l_partkey, l_quantity … WHERE l_partkey = 155190 AND l_quantity > 0 LIMIT 1` | 1 | 41.80 | 8.45 | 8.48 | 0.202, faster | 1.005, within 5 % | 8.99 | 4.80 | 4.80 | #1711 faster |
| `l16` | `SELECT l_partkey … WHERE l_partkey = 155190 LIMIT 100` | 1 | 917.49 | 917.45 | 920.62 | 1.003, within 5 % | 1.001, within 5 % | 230.04 | 230.04 | 230.04 |  |
| `l16` | `SELECT l_quantity … WHERE l_quantity < 24 LIMIT 10` | 1 | 5.20 | 4.35 | 4.17 | 0.825, faster | 1.003, within 5 % | 0.79 | 0.79 | 0.79 | #1711 faster |
| `l16` | `SELECT * … LIMIT 10` | 1 | 29.19 | 16.06 | 15.98 | 0.548, faster | 0.996, within 5 % | 28.79 | 5.71 | 5.71 | #1711 faster |
| `l16` | `SELECT * … LIMIT 10` | 1 | 29.28 | 15.86 | 15.96 | 0.547, faster | 1.012, within 5 % | 28.79 | 5.71 | 5.71 | #1711 faster |
| `l16` | `SELECT l_orderkey … LIMIT 10` | 1 | 4.92 | 4.28 | 4.21 | 0.852, faster | 1.011, within 5 % | 1.08 | 0.14 | 0.14 | #1711 faster |
| `l16` | `SELECT * … LIMIT 1000` | 1 | 36.68 | 23.65 | 23.69 | 0.644, faster | 0.999, within 5 % | 28.79 | 5.71 | 5.71 | #1711 faster |
| `l16` | `show()` of 20 rows | 1 | 9,118.59 | 9,477.93 | 9,168.43 | 1.012, within 5 % | 0.969, within 5 % | 1,679.05 | 1,655.96 | 1,655.96 |  |
| `l16` | `limit(10).toPandas()` | 1 | 28.14 | 15.16 | 15.20 | 0.540, faster | 1.001, within 5 % | 28.79 | 5.71 | 5.71 | #1711 faster |
| `l16` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 LIMIT 10` | 1 | 20.48 | 6.56 | 6.52 | 0.319, faster | 0.998, within 5 % | 2.33 | 0.94 | 0.94 | #1711 faster |
| `l16` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 AND l_discount >= 0.05 LIMIT 5000` | 1 | 24.21 | 21.29 | 21.16 | 0.874, faster | 0.996, within 5 % | 2.33 | 2.33 | 2.33 | #1711 faster |
| `l16` | `take(5)` | 1 | 27.13 | 14.52 | 14.50 | 0.535, faster | 0.997, within 5 % | 28.79 | 5.71 | 5.71 | #1711 faster |
| `l16` | `SELECT count(*) …` | 1 | 2.77 | 2.81 | 2.75 | 0.986, within 5 % | 0.982, within 5 % | 0.00 | 0.00 | 0.00 |  |
| `mor_pos` | `SELECT * … LIMIT 10` | 1 | 32.69 | 19.46 | 17.91 | 0.549, faster | 0.923, faster | 24.00 | 5.24 | 5.24 | #1711 faster |
| `mor_pos` | `SELECT l_orderkey … LIMIT 10` | 1 | 8.49 | 7.91 | 6.37 | 0.746, faster | 0.805, faster | 1.13 | 0.25 | 0.25 | #1711 faster |
| `mor_pos` | `SELECT * … LIMIT 1000` | 1 | 39.93 | 27.04 | 25.55 | 0.639, faster | 0.946, faster | 24.00 | 5.24 | 5.24 | #1711 faster |
| `mor_pos` | `show()` of 20 rows | 1 | 9,919.58 | 10,409.34 | 10,122.02 | 1.017, within 5 % | 0.969, within 5 % | 1,677.37 | 1,658.60 | 1,658.60 |  |
| `mor_pos` | `limit(10).toPandas()` | 1 | 33.75 | 19.75 | 17.93 | 0.535, faster | 0.904, faster | 24.00 | 5.24 | 5.24 | #1711 faster |
| `mor_pos` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 LIMIT 10` | 1 | 33.39 | 11.44 | 9.67 | 0.289, faster | 0.860, faster | 2.16 | 0.91 | 0.91 | #1711 faster |
| `mor_pos` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 AND l_discount >= 0.05 LIMIT 5000` | 1 | 29.76 | 25.41 | 24.04 | 0.807, faster | 0.944, faster | 2.16 | 2.16 | 2.16 | #1711 faster |
| `mor_pos` | `take(5)` | 1 | 32.17 | 18.76 | 16.84 | 0.521, faster | 0.901, faster | 24.00 | 5.24 | 5.24 | #1711 faster |
| `mor_pos` | `SELECT count(*) …` | 1 | 71.84 | 72.16 | 53.77 | 0.746, faster | 0.745, faster | 1.68 | 1.68 | 1.68 |  |
| `l16` | `SELECT count(*) FROM (SELECT * … LIMIT 100)` | 1 | 5.11 | 5.14 | 4.83 | 0.948, faster | 0.944, faster | 0.00 | 0.00 | 0.00 |  |
| `l16` | `limit(100).count()` | 1 | 2.96 | 3.03 | 2.75 | 0.925, faster | 0.917, faster | 0.00 | 0.00 | 0.00 |  |
| `l16` | `SELECT count(*) FROM (SELECT * … LIMIT 10)` | 1 | 5.11 | 5.14 | 4.83 | 0.939, faster | 0.946, faster | 0.00 | 0.00 | 0.00 |  |
| `l16` | `SELECT _pos, l_orderkey … LIMIT 10` | 1 | 5.15 | 5.17 | 5.14 | 1.004, within 5 % | 1.003, within 5 % | 1.08 | 1.08 | 1.08 | card |
| `mor_dv` | `SELECT * … WHERE l_quantity < 24 LIMIT 10` | 1 | 82.71 | 18.81 | 18.63 | 0.225, faster | 0.995, within 5 % | 24.58 | 5.82 | 5.82 | #1711 faster |
| `mor_dv` | `SELECT * … LIMIT 10` | 1 | 31.09 | 17.12 | 17.05 | 0.547, faster | 1.003, within 5 % | 23.93 | 5.17 | 5.17 | #1711 faster |
| `mor_pos` | `SELECT * … LIMIT 10` | 1 | 33.16 | 19.56 | 18.14 | 0.550, faster | 0.927, faster | 24.00 | 5.24 | 5.24 | #1711 faster |
| `mor_eq` | `SELECT * … LIMIT 10` | 1 | 185.90 | 189.65 | 186.06 | 1.002, within 5 % | 0.991, within 5 % | 30.77 | 30.77 | 30.77 |  |
| `mor_dv` | `SELECT count(*) FROM (SELECT * … LIMIT 100)` | 1 | 6.24 | 6.28 | 6.23 | 0.998, within 5 % | 1.008, within 5 % | 0.04 | 0.04 | 0.04 |  |
| `l1` | `SELECT count(*) FROM (SELECT * … LIMIT 100)` | 1 | 5.04 | 5.03 | 4.76 | 0.941, faster | 0.946, faster | 0.00 | 0.00 | 0.00 |  |
| `l16` | `SELECT * … WHERE l_quantity < 24 LIMIT 10` | 16 | 80.64 | 25.20 | 22.33 | 0.284, faster | 0.972, within 5 % | 296.23 | 6.48 | 6.48 | #1711 faster |
| `l16` | `SELECT * … WHERE l_quantity = 7 LIMIT 10` | 16 | 115.90 | 24.89 | 23.78 | 0.201, faster | 0.932, faster | 432.75 | 6.48 | 6.48 | #1711 faster |
| `l16` | `SELECT * … WHERE l_quantity = 1 AND l_discount = 0.10 AND l_tax = 0.08 LIMIT 3` | 16 | 150.16 | 25.94 | 23.58 | 0.154, faster | 0.862, faster | 445.69 | 6.48 | 6.48 | #1711 faster |
| `l16` | `SELECT l_orderkey … WHERE l_partkey = 155190 LIMIT 1` | 16 | 31.51 | 18.85 | 18.03 | 0.529, faster | 0.922, faster | 116.11 | 5.09 | 5.09 | #1711 faster |
| `l16` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 LIMIT 10` | 16 | 33.09 | 8.32 | 8.23 | 0.248, faster | 0.982, within 5 % | 28.79 | 0.94 | 0.94 | #1711 faster |
| `l16` | `SELECT l_quantity … WHERE l_quantity = 7 LIMIT 10` | 16 | 7.39 | 5.53 | 5.38 | 0.713, faster | 0.986, within 5 % | 11.52 | 0.80 | 0.80 | #1711 faster |
| `l16` | `SELECT l_partkey … WHERE l_partkey = 155190 LIMIT 1` | 16 | 23.04 | 14.01 | 12.36 | 0.555, faster | 0.891, faster | 92.83 | 4.01 | 4.01 | #1711 faster |
| `l16` | `SELECT l_partkey, l_quantity … WHERE l_partkey = 155190 AND l_quantity > 0 LIMIT 1` | 16 | 27.05 | 14.66 | 13.26 | 0.493, faster | 0.983, within 5 % | 108.67 | 4.80 | 4.80 | #1711 faster |
| `l16` | `SELECT l_partkey … WHERE l_partkey = 155190 LIMIT 100` | 16 | 95.55 | 109.27 | 95.76 | 0.998, within 5 % | 0.869, faster | 230.04 | 230.04 | 230.04 | card |
| `l16` | `SELECT l_quantity … WHERE l_quantity < 24 LIMIT 10` | 16 | 6.35 | 5.56 | 5.46 | 0.878, faster | 0.972, within 5 % | 10.73 | 0.80 | 0.80 | #1711 faster |
| `l16` | `SELECT * … LIMIT 10` | 16 | 52.89 | 22.86 | 21.41 | 0.401, faster | 0.925, faster | 337.38 | 5.69 | 5.69 | #1711 faster |
| `l16` | `SELECT * … LIMIT 10` | 16 | 51.11 | 22.68 | 21.33 | 0.398, faster | 0.896, faster | 320.57 | 5.69 | 5.69 | #1711 faster |
| `l16` | `SELECT l_orderkey … LIMIT 10` | 16 | 7.79 | 6.33 | 6.33 | 0.784, faster | 1.005, within 5 % | 16.70 | 0.14 | 0.14 | #1711 faster |
| `l16` | `SELECT * … LIMIT 1000` | 16 | 60.54 | 36.05 | 30.77 | 0.510, faster | 0.889, faster | 421.23 | 5.69 | 5.68 | #1711 faster |
| `l16` | `show()` of 20 rows | 16 | 1,214.01 | 1,172.49 | 1,176.09 | 0.957, within 5 % | 1.037, within 5 % | 2,071.49 | 1,655.94 | 1,655.94 |  |
| `l16` | `limit(10).toPandas()` | 16 | 53.18 | 23.53 | 21.04 | 0.404, faster | 0.821, faster | 380.53 | 5.69 | 5.68 | #1711 faster |
| `l16` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 LIMIT 10` | 16 | 33.35 | 8.45 | 7.92 | 0.237, faster | 0.955, within 5 % | 25.18 | 0.94 | 0.94 | #1711 faster |
| `l16` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 AND l_discount >= 0.05 LIMIT 5000` | 16 | 23.75 | 23.53 | 23.34 | 0.978, within 5 % | 0.978, within 5 % | 34.95 | 34.95 | 34.95 |  |
| `l16` | `take(5)` | 16 | 51.28 | 23.45 | 20.04 | 0.408, faster | 0.796, faster | 330.31 | 5.69 | 5.69 | #1711 faster |
| `l16` | `SELECT count(*) …` | 16 | 4.28 | 4.26 | 4.25 | 0.993, within 5 % | 1.004, within 5 % | 0.00 | 0.00 | 0.00 | card |
| `mor_pos` | `SELECT * … LIMIT 10` | 16 | 57.14 | 28.68 | 22.91 | 0.408, faster | 0.771, faster | 296.83 | 5.75 | 5.77 | #1711 faster |
| `mor_pos` | `SELECT l_orderkey … LIMIT 10` | 16 | 11.83 | 11.63 | 10.08 | 0.869, faster | 0.878, faster | 14.87 | 0.21 | 0.21 | card |
| `mor_pos` | `SELECT * … LIMIT 1000` | 16 | 62.50 | 42.04 | 38.44 | 0.603, faster | 0.785, faster | 438.24 | 5.77 | 5.77 | #1711 faster |
| `mor_pos` | `show()` of 20 rows | 16 | 1,436.71 | 1,385.72 | 1,386.46 | 0.972, within 5 % | 1.036, within 5 % | 2,092.80 | 1,660.31 | 1,660.31 |  |
| `mor_pos` | `limit(10).toPandas()` | 16 | 56.78 | 29.33 | 23.13 | 0.388, faster | 0.815, faster | 339.99 | 5.77 | 5.76 | #1711 faster |
| `mor_pos` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 LIMIT 10` | 16 | 64.01 | 14.19 | 12.18 | 0.190, faster | 0.836, faster | 17.36 | 1.02 | 0.92 | #1711 faster |
| `mor_pos` | `SELECT l_quantity, l_discount, l_orderkey … WHERE l_quantity < 24 AND l_discount >= 0.05 LIMIT 5000` | 16 | 26.69 | 28.73 | 25.69 | 0.956, within 5 % | 0.969, within 5 % | 36.97 | 36.97 | 36.97 | card |
| `mor_pos` | `take(5)` | 16 | 54.87 | 26.33 | 21.87 | 0.390, faster | 0.838, faster | 323.17 | 5.46 | 5.74 | #1711 faster |
| `mor_pos` | `SELECT count(*) …` | 16 | 20.65 | 21.49 | 17.29 | 0.813, faster | 0.859, faster | 2.25 | 2.25 | 2.25 | card |
| `l16` | `SELECT count(*) FROM (SELECT * … LIMIT 100)` | 16 | 7.50 | 8.30 | 7.42 | 0.976, within 5 % | 0.892, faster | 0.00 | 0.00 | 0.00 | card |
| `l16` | `limit(100).count()` | 16 | 4.33 | 5.26 | 4.22 | 0.995, within 5 % | 0.821, faster | 0.00 | 0.00 | 0.00 | card |
| `l16` | `SELECT count(*) FROM (SELECT * … LIMIT 10)` | 16 | 4.80 | 7.15 | 4.80 | 1.000, within 5 % | 0.787, faster | 0.00 | 0.00 | 0.00 | card |
| `l16` | `SELECT _pos, l_orderkey … LIMIT 10` | 16 | 9.65 | 9.78 | 8.64 | 0.948, faster | 0.988, within 5 % | 17.18 | 17.18 | 17.18 | #1711 faster |
| `mor_dv` | `SELECT * … WHERE l_quantity < 24 LIMIT 10` | 16 | 156.70 | 28.08 | 26.08 | 0.164, faster | 0.975, within 5 % | 401.75 | 6.51 | 6.51 | #1711 faster |
| `mor_dv` | `SELECT * … LIMIT 10` | 16 | 53.40 | 25.72 | 21.76 | 0.411, faster | 0.834, faster | 283.59 | 5.72 | 5.71 | #1711 faster |
| `mor_pos` | `SELECT * … LIMIT 10` | 16 | 56.43 | 28.98 | 23.67 | 0.407, faster | 0.813, faster | 298.66 | 5.48 | 5.46 | #1711 faster |
| `mor_eq` | `SELECT * … LIMIT 10` | 16 | 436.95 | 241.79 | 244.49 | 0.544, faster | 1.032, within 5 % | 389.50 | 30.77 | 30.77 | #1711 faster |
| `mor_dv` | `SELECT count(*) FROM (SELECT * … LIMIT 100)` | 16 | 10.88 | 9.80 | 9.85 | 0.899, faster | 1.024, within 5 % | 0.70 | 0.03 | 0.03 |  |
| `l1` | `SELECT count(*) FROM (SELECT * … LIMIT 100)` | 16 | 7.48 | 8.28 | 7.39 | 0.983, within 5 % | 0.883, faster | 0.00 | 0.00 | 0.00 | card |

The plans on sixteen processors, before #1711, after it and now:

- `SELECT count(*) FROM (SELECT * FROM l16 LIMIT 100)`: before, `ProjectionExec: expr=[100 as
  count(*)]` over `PlaceholderRowExec`; after, `AggregateExec` over `CoalescePartitionsExec:
  fetch=100` over `IcebergTableScan projection:[] predicate:[] N=15 fetch=100`, which reads 1.05 MB;
  now as before.
- `SELECT l_partkey … WHERE l_partkey = 155190 LIMIT 100`, 25 rows: `N=16` with no fetch, then `N=16
  fetch=100` after and now; `EXPLAIN ANALYZE` shows `files_opened=24`, `rows_decoded=59.99 M` and
  `rows_emitted=25` on all three, and `bytes_read` of 238.4, 236.3 and 238.4 M.
- `SELECT l_orderkey FROM mor_pos LIMIT 10`: before, `N=16` with no fetch, 9 files, 14.27 MB, 4,096
  rows emitted, 171.0 K rows removed by position deletes; after, `N=16 fetch=10`, one file, 656.8
  KB, 10 rows, 21.18 K removed; now, `N=16 fetch=10`, one file, 657.9 KB, 10 rows, 29.43 K removed.
  The file after and now differ by the schedule, as the megabytes above do.
- The plans of all 33 distinct statements are the same now as on the wheel of the first commit of
  part B.

### TPC-H

All 22 queries at scale 10 over Iceberg tables written by the wheel of after #1711 into one
warehouse that both wheels read, on processors 16 to 31 and 48 to 63, five adjacent pairs a query
whose order alternates; a time is the median over the pairs, a ratio the median of the pairs'
ratios, the processor ratio the same for the process's processor seconds. Load 13.9 to 30.1.

| Query | After s | Now s | Ratio | Processor ratio | Rows |
|---|---:|---:|---:|---:|---:|
| Q01 | 0.614 | 0.591 | 0.963 | 0.990 | 4 |
| Q02 | 0.827 | 0.826 | 1.011 | 0.969 | 100 |
| Q03 | 0.566 | 0.622 | 1.098 | 1.024 | 10 |
| Q04 | 0.360 | 0.258 | 0.694 | 0.948 | 5 |
| Q05 | 0.891 | 0.895 | 1.030 | 1.000 | 5 |
| Q06 | 0.188 | 0.181 | 0.965 | 0.884 | 1 |
| Q07 | 3.260 | 3.201 | 1.053 | 1.019 | 4 |
| Q08 | 1.170 | 1.119 | 0.957 | 1.008 | 2 |
| Q09 | 1.608 | 1.605 | 1.089 | 1.009 | 175 |
| Q10 | 1.389 | 1.383 | 1.007 | 0.975 | 20 |
| Q11 | 0.387 | 0.455 | 1.266 | 1.071 | 0 |
| Q12 | 0.694 | 0.581 | 0.800 | 0.965 | 2 |
| Q13 | 0.677 | 0.752 | 1.184 | 1.037 | 45 |
| Q14 | 0.347 | 0.294 | 0.821 | 0.945 | 1 |
| Q15 | 0.914 | 0.934 | 1.032 | 1.009 | 1 |
| Q16 | 0.692 | 0.705 | 1.073 | 0.951 | 27,840 |
| Q17 | 1.837 | 1.905 | 0.943 | 0.972 | 1 |
| Q18 | 7.267 | 7.777 | 1.042 | 1.002 | 100 |
| Q19 | 0.522 | 0.535 | 0.920 | 0.974 | 1 |
| Q20 | 0.810 | 0.795 | 0.965 | 1.005 | 1,804 |
| Q21 | 2.730 | 2.715 | 1.009 | 0.996 | 100 |
| Q22 | 0.898 | 0.801 | 0.847 | 0.953 | 7 |
| geometric mean of the ratios | | | 0.981 | | |
| sum of the medians | 28.65 | 28.93 | 1.010 | | |

The geometric mean is 0.981 and every query returns the same number of rows on both wheels. Q11 and
Q13 were above 1.10, so they were run again in 12 pairs at a load of 13.2 to 15.8: Q11 1.097 (0.393
against 0.411 s), Q13 1.080 (0.542 against 0.568 s), with processor ratios of 0.999 and 1.006. The
plans of all 22 queries are the same on both wheels, 87 Iceberg scans and none with a fetch: no
TPC-H query has a limit that reaches a scan, and none reads a table with deletes. Q11's text keeps
the fraction 0.0001 of scale 1, so it returns no row at scale 10 on either wheel.

### Correctness

- **The limit differential** (`tests/scan_limit_differential.rs`) at its default seeds: seeds 1 to
  5, 4 tables of 71 data files with one Avro and one ORC file each and position deletes or deletion
  vectors and equality deletes in every table, 28 filters, 4,328 limited queries and 5,434,069 rows
  checked, 880 capped scans on each partition count; and 8 ORC and Avro tables with 3,884 counts and
  rows of a read that needs no column, 390 scans with an empty projection on each partition count.
  Every answer has `min(limit, qualifying − offset)` rows, every row qualifies and no row is
  deleted. Five planted defects are each caught at the first seed, every tracked file touched before
  each build and each planted test binary checksummed: the cap counted before the equality deletes,
  the cap counted before the filter applied after decoding, a partition that stops one row early,
  and this section's two, other partitions that never start once the gate opens and a first
  partition that counts the rows a delete removed as rows it returned.
- **The scan differential** (`tests/scan_differential.rs`) at its default seeds: seeds 1 to 13, 12
  tables of 62 data files, 480 filters (138 applied only in the reader), 4,587,550 rows compared.
  Its three planted defects (the `IS NOT NULL` guard dropped, a piece twice as long, the row-group
  base of the position deletes not advanced) are each caught at the first seed.
- **Each added test fails on a build that lacks its change or breaks it** (the parse of a speed-up
  keeps every answer, so its test fails on the parse without its sort): the ORC and Avro counts with
  no column (part A); the count over a limit answered from statistics; the watch that opens the gate
  within the poll that reaches the rows; the parse of positions out of order, repeated and split
  across batches; each removed row counted once by what removed it first, on Avro, ORC and Parquet
  with `_pos`; a first partition that passes 70,000 deleted rows lets the other read; a small
  limit's rows and the files it opens; two runs of one plan, each with every row it asks for; and
  the rows a first partition may look at alone for each cap.
- **Repeats**: the nine lead-gate tests, the four read-metrics tests and the eight tests of
  `tests/parallel_small_scan.rs` passed 200 times of 200 on disk and 200 times of 200 on tmpfs. No
  test this section adds asserts a duration; one asserts a bound on the files opened, read after the
  partitions of one run are drained.

### Left

- **A `LIMIT 1` to `LIMIT 15` that cannot be filled** waits for up to one row group of the first
  partition before the others start, as after #1711.
- **A Parquet read counts its file's position deletes when it opens the file**, for the whole task:
  a first partition whose task has as many deleted rows as its threshold (65,536 at a cap of 16 or
  more) opens the gate at once. No timing table has a data file with more than 40,280.
- **An offset is still skipped above the scan**, as section 10 says.
- **`show()` of 20 rows reads 1.66 GB** after #1711 and now, and 1.68 to 2.09 GB before it, where a
  `LIMIT 10` reads 5.7 MB; this section did not look into why.
- Section 10's last item, one plan executed twice at once sharing one gate, is fixed by the gate for
  each run.
