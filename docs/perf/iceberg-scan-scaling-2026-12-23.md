# Iceberg scan metrics, exact filters and balanced partitions, December 23, 2026

The Iceberg scan did not say what it did, applied every pushed filter a second time above the
reader, kept decimal comparisons out of the reader, and gave whole files to partitions, so one
file left fifteen of sixteen processors idle. This document measures each of those, gives the
change, and gives the numbers after it.

| Item | Value |
|---|---|
| Base | `a29524b2b` on `staging` |
| Base wheel | release profile, `repark-1.5.13-cp312-abi3-manylinux_2_39_x86_64.whl`, SHA-256 `3880456e9ec30e52d5bde1cef098872c2300a52a1eb67f1323ec6f3537591ba0` |
| Changed wheel | release profile of this branch, SHA-256 `26777e0a3b938e93b5029609d50d7a8728f6c653f37121855504f988aff1b00b` |
| Host | AMD Ryzen Threadripper 3970X, 32 cores, 64 hardware threads, local NVMe, shared with other lanes. The one-minute load is beside every figure and was 10 to 30 |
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
| `mor_eq`, v2, one equality-delete file of the same 150,000 keys | 27 | 1.6 GB |

All three merge-on-read tables answer `count(*)` with 59,385,802 rows and `sum(l_orderkey)` with
1,781,474,546,579,673, on the base and on the change, the same as `l16` filtered by
`l_orderkey % 100 <> 7`. The equality deletes are written by the ignored test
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
| `f` | RP | RP | R | RP | R | RP | R | R | RP | R | RP | RP | R | R | RP | R | RP |  |  |
| `d` | RP | RP | R | RP | R | RP | R | R | RP | R | RP | RP | R | R | RP | R | – |  |  |
| `dec` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | RPE |  |  |
| `dec_int` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | RPE |  |  |
| `dt` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | – |  |  |
| `ts` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |
| `s` | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RPE | RPE | RPE | RE | RPE | RPE | RE |
| `bin` | RP | RP | R | RP | RP | RP | RP | RP | RP | R | RP | RP | RP | RP | RP | R | – |  |  |

The native door is the same except one cell: `CAST(dec AS DOUBLE) = 24` stays above the scan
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
  stops pulling and drops the streams. Section 4 shows a `LIMIT 10` on `l1` reading few bytes.
- **Row order.** The scan declares no output ordering, before or after. One partition reads in
  planner order and a partition reads its run in planner order. `_pos` and `_row_id` reads keep
  the physical order of each file, and `N = 1` keeps the single stream.

## 4. Where processor time goes

The attribution of Q6, sum4 and Q1 before and after is being measured and follows in a later
commit of this pull request.

## 5. Targets

The target table, with DuckDB in the same minute and the load, follows in a later commit of this
pull request.

## 6. Merge-on-read and memory

The merge-on-read cells and the memory figures follow in a later commit of this pull request.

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
