# map — repark-distributed/tests

## Purpose

Integration pins for the local DataFusion executor (BALLISTA-M1-A step 1), the in-process
cluster executor (BALLISTA-M1-B), multi-stage cluster shapes (BALLISTA-M1-C step 1), and
Iceberg reads through the executors (BALLISTA-M1-D step 1). The crate-root `lib.rs` gate
forbids inline `#[cfg(test)]` modules, so the pins live here.
cluster executor (BALLISTA-M1-B), and multi-stage cluster shapes (BALLISTA-M1-C step 1).
The crate-root `lib.rs` gate forbids inline `#[cfg(test)]` modules, so the pins live here.

## Contents

- [it/](it/map.md) — the crate's one integration binary (`--test it`) and its module rows.
**TA-SINGLE-SERIES-PARALLEL-1 S2b (2026-10-04):** every `ReparkSession` these tests build (ten
sites across `local_executor.rs`, `cluster_two_executors.rs`, `codec.rs`, `multi_stage.rs` and
`iceberg_scan.rs`) passes `parallel_single_partition(false)`, the single-node opt-out a
distributed session must carry (`../map.md`). Three tests were already red on `origin/main`
`ac8a72da` and are unchanged by this: `cancel_mid_flight_sets_cancelled_and_no_running_tasks_within_five_seconds`
and `session_spill_dir_has_no_shuffle_files_after_complete_and_after_cancel` (Ballista cannot
encode the `range()` table's `LazyMemTableExec`), and
`date_and_timestamp_predicates_measure_the_pushdown_surface`.
Verifier V-1 (2026-10-04): every `ReparkSessionProvider::from_session` / `from_context` call
now unwraps the provider's `Result`, and `codec.rs` carries
`provider_refuses_a_session_with_single_partition_parallelism_on`: a default session is refused
through both doors with the builder fix in the message; a `false` session and a plain
`SessionContext::new()` are accepted.

**CLUSTER-TESTS-2 (2026-10-10):** the two cancel tests above are green again — their seed
is `generate_series(0, 99999999)`, whose `LazyMemoryExec` the codec carries as a
`GenerateSeriesNode`, instead of `range(100000000)`, which has planned the uncarried
`StreamingTableExec` since RANGE-TVF-ID-1. The third red,
`date_and_timestamp_predicates_measure_the_pushdown_surface`, went green under
CLUSTER-CODEC-TEST-1.

## Pointers

- Up: [../map.md](../map.md)
- M1 record: [../../../docs/design/distributed-m1.md](../../../docs/design/distributed-m1.md)
