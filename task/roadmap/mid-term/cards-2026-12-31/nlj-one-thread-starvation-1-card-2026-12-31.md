# NLJ-ONE-THREAD-STARVATION-1 — on a one-thread runtime a CPU-bound nested-loop join starves every other statement for its whole run

**Rating: proposed S3, a cost (the review's rating for F3; proposed for the orchestrator, not yet rated by the
owner).** Every answer is right; another statement of the process waits until the join ends.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** the review of #1741 at `9aa4933c3`, finding F3 and section 3
(`review/1741-9aa4933c3.md` in the orchestrator's plan folder). **Measured:** by the review on the CI and release
wheels of `staging` `dfeda8855` and of `9aa4933c3`, 70 runs. **Not measured again:** the cell is a timing, and the
records seat takes no timing; #1741 has merged since (2026-12-30).

**Status:** open, not dispatched.

## Finding, by the review

`TOKIO_WORKER_THREADS=1` on 2 processors, a probe `SELECT count(*), max(id) FROM rw.db.t16` every 20 ms beside the
statement:

- A CPU-bound nested-loop join starves the probe for its whole run, on every road and both wheels: the longest wait
  was 6,379 to 10,519 ms on the Iceberg roads (the statement took 8.8 to 10.6 s) and 2,142 to 4,485 ms on Parquet.
- The other four bodies, longest wait on both wheels: cross join 220 to 703 ms, sort 551 to 993, window 27 to 77,
  scan and aggregate 33 to 181.
- A streaming nested-loop join closed after its first row through `toLocalIterator` (24 runs): the next probe
  answered in 0.443 to 0.518 s on Iceberg and 0.084 to 0.088 s on Parquet.

Not measured: more than one worker thread, the join type, Spark.

## Cause

Not traced. The review reads, in DataFusion 54.1, that a cooperative stream yields after about 128 ready polls; why
the join does not yield is not stated.

## Repair

A test: one worker thread, the join on one thread and the 20 ms probe on another; after a repair the longest wait
falls in the range of the other bodies. Whether the cure is a yield inside the join is open.

Up: [map.md](map.md).
