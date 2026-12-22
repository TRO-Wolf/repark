# Row-level writes and scan planning, December 22, 2026

**These numbers compare one RePark wheel with a later one of the same build profile. They do not
say how far RePark is from Spark.** The wheel is the hosted `wheel-ci` artifact. It is built with
the `ci` profile: optimization level 1 for the workspace crates, level 0 for `repark-spark` and
`repark-core`, and debug assertions on. The published wheels use the `release` profile. The Spark
column is there for file counts and for the shape of the cost. Every cell needs a run on a release
wheel before anyone draws a conclusion about Spark.

| Item | Value |
|---|---|
| RePark | [Hosted staging wheel at 9f29821d2](https://github.com/TRO-Wolf/repark/actions/runs/50957159782), SHA-256 `54e5d6c57ac5b9d908c4a108e6e45e8be7df2c54bef0f2b8fceb64c18d6949f3` |
| Spark | 4.1.2 with Iceberg 1.11.0, Zulu 17, driver memory 16 GB |
| Host | 64 processors, 125 GB memory, local NVMe, shared with other work. The one-minute load is under each table |
| Processors | The first 16 for both engines, by affinity |

## Row-level writes

| Layout | Statement | RePark, `ci` profile (s) | spread | data files added | delete files added | Spark (s) | spread | data files added | delete files added |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| copy-on-write, version 2 | create | 1.91 | 2.70 | 15 | 0 | 3.08 | 7.83 | 15 | 0 |
| copy-on-write, version 2 | merge | 27.38 | 6.13 | 4 | 0 | 9.25 | 3.85 | 29 | 0 |
| copy-on-write, version 2 | delete | 24.57 | 2.87 | 4 | 0 | 11.54 | 11.21 | 25 | 0 |
| copy-on-write, version 2 | update | 24.67 | 1.84 | 2 | 0 | 11.44 | 5.63 | 23 | 0 |
| copy-on-write, version 2 | scan after | 0.08 | 0.01 |  |  | 0.22 | 0.15 |  |  |
| merge-on-read, version 2 | create | 3.46 | 4.27 | 15 | 0 | 3.22 | 8.19 | 15 | 0 |
| merge-on-read, version 2 | merge | 9.35 | 0.69 | 4 | 15 | 5.30 | 3.01 | 1 | 15 |
| merge-on-read, version 2 | delete | 3.59 | 0.22 | 0 | 15 | 1.18 | 0.41 | 0 | 15 |
| merge-on-read, version 2 | update | 4.61 | 0.27 | 4 | 15 | 2.10 | 0.44 | 1 | 15 |
| merge-on-read, version 2 | scan after | 0.11 | 0.02 |  |  | 0.31 | 0.29 |  |  |
| merge-on-read, version 3 | create | 4.52 | 3.18 | 15 | 0 | 3.17 | 8.23 | 15 | 0 |
| merge-on-read, version 3 | merge | 9.66 | 0.14 | 4 | 15 | 5.08 | 2.79 | 1 | 15 |
| merge-on-read, version 3 | delete | 3.46 | 0.09 | 0 | 15 | 0.45 | 0.35 | 0 | 15 |
| merge-on-read, version 3 | update | 4.56 | 0.69 | 4 | 15 | 1.55 | 0.36 | 1 | 15 |
| merge-on-read, version 3 | scan after | 0.12 | 0.02 |  |  | 0.29 | 0.26 |  |  |

Each run builds a table of 15,000,000 rows and nine columns from one Parquet source, then runs in
order a MERGE that updates 1 % and inserts 1 %, a DELETE of 1 % and an UPDATE of 1 %. The changed
keys are spread evenly, so every data file is affected. The number is the median of three runs on
new tables. Both engines returned the same count and sums after every run.

What the cells show for this wheel:

- A copy-on-write statement that touches 1 % of the rows rewrites the whole table in 25 to 27
  seconds and leaves two to four files. Spark leaves 23 to 29.
- Merge-on-read is three to seven times cheaper than copy-on-write. Version 2 and version 3 cost the
  same.
- A merge-on-read MERGE or UPDATE adds four small data files where Spark adds one.
- The peak memory of the RePark process was 9.5 GB for copy-on-write and 2.6 GB for merge-on-read.

The first CREATE of each process includes the first read of the source, which explains its spread.
One-minute load at the start and end: RePark 3.2 to 4.3, 4.3 to 4.9 and 4.9 to 4.9, Spark 4.9 to
15.1, 14.3 to 16.4 and 15.4 to 18.1. Spark's own threads are part of its load.

An earlier measurement on this host gave 24.2, 28.2 and 28.7 seconds for the copy-on-write MERGE,
DELETE and UPDATE on TPC-H orders, against 12.0, 3.9 and 3.9 for Spark on all processors, and was
read as "two to seven times slower than Spark". The RePark figures match these `ci` profile figures
closely, so that measurement probably used a `ci` profile wheel too. Repeat it on a release wheel
before planning work from that ratio.

## Planning

| Cell | Manifests | RePark, `ci` profile, first / median (ms) | Spark, first / median (ms) |
|---|---:|---:|---:|
| `count_all` | 1 | 45 / 10 | 949 / 133 |
| `count_all` | 10 | 56 / 20 | 895 / 146 |
| `count_all` | 100 | 160 / 128 | 1,021 / 158 |
| `count_all` | 1,000 | 1,293 / 1,157 | 1,398 / 460 |
| `count_all` | 10,000 | 8,452 / 9,796 | 4,381 / 3,362 |
| `prune_files` | 1 | 47 / 12 | 1,011 / 136 |
| `prune_files` | 10 | 56 / 23 | 918 / 156 |
| `prune_files` | 100 | 152 / 129 | 1,039 / 159 |
| `prune_files` | 1,000 | 1,125 / 1,152 | 1,443 / 459 |
| `prune_files` | 10,000 | 11,050 / 11,031 | 4,378 / 3,292 |
| `prune_manifests` | 1 | 45 / 10 | 985 / 128 |
| `prune_manifests` | 10 | 45 / 11 | 907 / 114 |
| `prune_manifests` | 100 | 45 / 11 | 899 / 129 |
| `prune_manifests` | 1,000 | 49 / 14 | 923 / 139 |
| `prune_manifests` | 10,000 | 72 / 38 | 915 / 147 |

The beds hold one snapshot with 1 to 10,000 manifests of ten files each. The data files do not
exist, so a query that opened one would fail. Each manifest covers one partition. The time covers
loading the table by location and one query. The first number is a new process, the second the
median of five repeats in it.

- `count_all` counts rows without a filter. Manifests hold the answer.
- `prune_files` filters on a column that only the file bounds can exclude, so every manifest is
  read.
- `prune_manifests` filters on the partition column, so the manifest list alone excludes
  everything.

What the cells show for this wheel:

- Planning cost grows with the number of manifests that have to be read: about 1.1 ms for each
  manifest of ten files between 1,000 and 10,000. For Spark it is about 0.3 ms.
- Counting rows costs as much as pruning by file bounds, because both read every manifest.
- With 1,000 manifests or more, a repeat in the same process is about as slow as the first query.
  Each repeat loads the table by location again. Whether a catalog table would reuse decoded
  manifests was not measured.
- When the manifest list excludes everything, 10,000 manifests cost 38 ms.

One-minute load during the runs: 5.35 to 13.68.

## Reproduce

The scripts are in [writepath](../../python/repark-parity/bench/writepath/map.md) and
[icescan](../../python/repark-parity/bench/icescan/map.md). They refuse a module with debug
assertions unless `--allow-debug` is given, as this run did. No CI job runs them.

```sh
python python/repark-parity/bench/writepath/gen_orders.py --rows 15000000 --out orders.parquet
python python/repark-parity/bench/writepath/probe_dml.py --engine repark --layout cow \
  --source orders.parquet --scratch SCRATCH_DIRECTORY --allow-debug
python python/repark-parity/bench/icescan/gen_manifests.py --out beds
python python/repark-parity/bench/icescan/plan_cells.py --engine repark --cell prune_files \
  --bed beds/m1000 --allow-debug
```
