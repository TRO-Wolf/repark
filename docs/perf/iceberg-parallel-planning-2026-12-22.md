# Scan planning on every processor, December 22, 2026

Planning a scan of a table with many manifests ran on one processor. This document measures where
the time goes, then gives the design that spreads the work over the planning limit of processors,
and then the numbers after the change.

| Item | Value |
|---|---|
| Base | `04e1841b5` on `staging` |
| Base wheel | release profile, `repark-1.5.13-cp312-abi3-manylinux_2_39_x86_64.whl`, SHA-256 `3ed9e292e5bf892c5b3870c71ab0fbacde5ebefd0f50e9027c4d6b133dc9bd79` |
| Host | AMD Ryzen Threadripper 3970X, 32 cores, 64 hardware threads, local NVMe, shared with two other lanes and the owner |
| Processors | 0 to 15 by affinity (one hardware thread of sixteen cores). The one-minute load is beside every run |
| Beds | [gen_manifests.py](../../python/repark-parity/bench/icescan/gen_manifests.py): 1, 10, 1,000 and 10,000 manifests of ten data files each, one partition per manifest |

## 1. Stage split before the change

Measured on a release-profile build of the base with temporary counters. The counters were
compiled in for this measurement only and are not part of any commit. They timed each stage of
`TableScan::plan_files`, `plan_tasks` and `plan_partition_work` with `Instant`, summed over all
manifests and entries, and printed the sums when `plan_partition_work` returned. A separate read of
each manifest's bytes, taken just before the real load, gives the read time. The decode is the real
load, which reads the bytes again and decodes them, minus that read.

The query is the one of `plan_cells.py` (`SELECT count(*) FROM bed`, and `... WHERE id = -1` for
`prune_files`) through a session on sixteen processors. Each row is the fastest of five warm
repeats in one process. The table is loaded by location before each repeat.

| Stage, milliseconds | `count_all`, 1,000 | `count_all`, 10,000 | `prune_files`, 1,000 | `prune_files`, 10,000 |
|---|---:|---:|---:|---:|
| Load the table by location (outside the query) | 19.2 | 28.2 | 14.5 | 28.6 |
| Read the manifest list and decode it | 3.4 | 21.8 | 3.0 | 149.7 |
| Prune manifests by partition summary | 0.7 | 3.5 | 2.3 | 27.4 |
| Read manifest bytes | 14.8 | 130.6 | 20.9 | 204.7 |
| Decode manifests | 554.0 | 4,924.5 | 847.4 | 8,217.4 |
| Copy entries out of the manifest cache | 30.6 | 333.4 | 41.6 | 488.7 |
| Build entry contexts | 0.8 | 7.4 | 3.8 | 23.0 |
| Evaluate entries (partition and metrics) | 1.6 | 10.6 | 8.1 | 49.6 |
| Build tasks (delete lookup, residual) | 17.2 | 108.0 | 0 | 0 |
| Hops between the manifest task and the entry task | 7.5 | 59.3 | 24.5 | 168.0 |
| `plan_files`, call to last task | 611.8 | 5,480.5 | 943.5 | 9,278.9 |
| Split and bin-pack in `plan_tasks` | 6.2 | 34.6 | 0 | 0 |
| Rest of the query (DataFusion, assignment, count) | 11.0 | 27.7 | 8.2 | 6.7 |
| **Query wall** | **629.0** | **5,542.9** | **951.7** | **9,285.6** |
| Process user time in the query | 646.9 | 5,806.2 | 889.4 | 8,987.2 |
| Process system time in the query | 90.8 | 455.3 | 93.8 | 388.6 |
| One-minute load | 18.7 | 17.6 | 18.1 | 18.0 |

How to read it:

- The entry task evaluates entries and builds tasks while the manifest task reads and decodes the
  next manifests, so those two rows overlap the decode and are not part of the wall. The hop row is
  the wall of the manifest task minus the work it did: the time it waited to hand entries on.
- User time equals the wall. One processor does the work while fifteen wait.
- **Decoding manifests is 88 % of the wall** of `count_all` and 89 % of `prune_files`. Reading the
  bytes is 2 to 3 %. The local file system reads with `std::fs::read` inside the future, so even the
  reads did not overlap. Evaluating entries and building tasks is 2 % for `count_all` and under 1 %
  for `prune_files`.
- The decode of a manifest of ten entries took 0.49 to 0.86 ms in these runs. The spread follows
  the load of the host: repeats of the same cell alternated between both values, and the two cells
  do not differ when run alternately.
- The manifest-list row of `prune_files` on 10,000 manifests is 149.7 ms in the fastest repeat and
  21 to 28 ms in four of the other five. The difference is load, not work.

Parallel share. Everything per manifest can run in parallel: reading, decoding, copying out of the
cache, entry contexts, evaluation and task building. What stays serial is loading the table, the
manifest list, manifest pruning, the hand-off of tasks to the consumer, splitting and bin packing,
and the rest of the query.

| Cell | Serial (ms) | Per manifest, parallel (ms) | Parallel share | Expected at 16 processors (ms) |
|---|---:|---:|---:|---:|
| `count_all`, 1,000 | 29 | 600 | 95 % | 29 + 600 / 16 = 67, plus the load of 19 |
| `count_all`, 10,000 | 147 | 5,396 | 97 % | 147 + 5,396 / 16 = 484, plus the load of 28 |
| `prune_files`, 1,000 | 38 | 914 | 96 % | 38 + 914 / 16 = 95, plus the load of 15 |
| `prune_files`, 10,000 | 352 | 8,934 | 96 % | 352 + 8,934 / 16 = 910, plus the load of 29 |

The share is far above the 70 % the brief sets, so the targets are reachable on paper. The serial
part on 10,000 manifests is 150 to 350 ms, and the hop row is the largest piece of it that the
change can remove.

### Before, on the base wheel

`plan_cells.py` on the base wheel, processors 0 to 15. Each run is one process with five warm
repeats; the cell reports their median. The table gives the smallest median of five runs.

| Cell | Manifests | Smallest median of five runs (ms) | One-minute load of that run |
|---|---:|---:|---:|
| `count_all` | 1 | 5.4 | 38.2 |
| `count_all` | 10 | 12.2 | 38.2 |
| `count_all` | 1,000 | 625.7 | 38.2 |
| `count_all` | 10,000 | 5,908.7 | 44.7 |
| `prune_files` | 10,000 | 9,251.7 | 56.0 |

The host was busy: the one-minute load was 38 to 57 during these runs, against 3 to 4 in the
measurement the brief quotes (932, 7,831 and 8,687 ms on the published 1.5.13 wheel). Section 3
repeats this table at the end.

User time of `prune_files` on 10,000 manifests, three passes (`--reps 2`, `/usr/bin/time`): wall
30.19 s, user 27.63 s, system 1.60 s, one-minute load 43.4.

```sh
python python/repark-parity/bench/icescan/gen_manifests.py --out beds --manifests 1 10 1000 10000
taskset -c 0-15 python python/repark-parity/bench/icescan/plan_cells.py --engine repark \
  --cell count_all --bed beds/m1000 --reps 5 --cpus 16
/usr/bin/time -f "wall %e user %U sys %S" taskset -c 0-15 python \
  python/repark-parity/bench/icescan/plan_cells.py --engine repark --cell prune_files \
  --bed beds/m10000 --reps 2 --cpus 16
```
