# JOIN-FILTER-NULL-KEYS-1 — the hash join's dynamic filter dropped NULL keys of null-safe joins over Parquet

**Rating: proposed S1 (the orchestrator; not yet rated by the owner).** A wrong answer with no error, on the default
path of both doors; an `INSERT ... SELECT ... INTERSECT` stored it. The published 1.5.13 has it.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** measuring unit OPT1, which
ran each planner switch of DataFusion on and off over the same statements. **Measured:** 2026-12-24 on the 1.5.13
from PyPI, on `staging` and on the wheel of the fix, against Spark 4.1.2 live.

**Status:** part 1 fixed by #1714 (`72c87ec10`). Part 2 open, not dispatched.

## Finding

DataFusion 54.1.0 lets a hash join hand the scan of its probe side the lowest and the highest key of its build
side (`optimizer.enable_join_dynamic_filter_pushdown`); the Parquet reader then skips row groups and pages outside
that range. `HashJoinExec` decides this from the join type and the switch alone, not from the join's NULL equality.
The bounds never hold NULL, so a row group whose key is all NULL is skipped, although `INTERSECT`, `EXCEPT` and the
null-safe comparisons (`<=>`, `IS NOT DISTINCT FROM`) match NULL to NULL.

Over a Parquet file of 1,000 rows whose second row group has a NULL key, against Spark 4.1.2: `INTERSECT` returned
2 rows where 3 are due and `EXCEPT` 1 where none is due, on both doors and through `df.intersect` and
`df.subtract`; `INSERT ... SELECT ... INTERSECT` into an Iceberg table stored 2 rows where Spark stores 3; on the
native door an `IS NOT DISTINCT FROM` join answered 20 rows where 1,020 are due. Iceberg tables as inputs were
right (the Iceberg scan takes no dynamic filter), and so were `INTERSECT ALL`, `EXCEPT ALL` and the Spark door's
`<=>` joins.

## Part 1 (done)

Every session sets `optimizer.enable_join_dynamic_filter_pushdown = false` (`df_guards.rs`); the umbrella key
`enable_dynamic_filter_pushdown = true` is refused, naming both filters. Pins: `session/tests/df_guard.rs` and
`python/repark/tests/sql/test_join_filter_null_keys_1.py`. A session on 1.5.13 avoids the defect with
`SET datafusion.optimizer.enable_join_dynamic_filter_pushdown = false`.

What it costs, on a release build: TPC-H at scale 10 over Parquet files takes the same time (19.4 s and 19.5 s
for the 22 queries). A join of the 60-million-row `lineitem` file, which lies in the order of its join key, to a
thousand neighbouring keys chosen by another column reads 232 MB where it read 4 MB and takes 0.18 to 0.22 s
where it took 0.04 to 0.05 s.

`RESET` of the key, or of the umbrella key, by name returns DataFusion's default: card NAN-MINMAX-RESET-1.

## Part 2 (open)

Keep the filter for joins that do not match NULL to NULL, which is every ordinary equality join, and leave it off
only where the join's NULL equality is "NULL equals NULL". The switch is one value for a session, so this needs
RePark's own rule after the join is planned, or a session value set per statement. It restores the pruning of
part 1's second measurement.

Up: [map.md](map.md).
