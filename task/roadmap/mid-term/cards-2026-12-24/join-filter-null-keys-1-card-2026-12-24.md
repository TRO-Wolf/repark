# JOIN-FILTER-NULL-KEYS-1 — the hash join's dynamic filter dropped NULL keys of null-safe joins over Parquet

**Rating: proposed S1 (the orchestrator; not yet rated by the owner).** A wrong answer with no error, on the default
path of both doors; an `INSERT ... SELECT ... INTERSECT` stored it. The published 1.5.13 has it.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Found by:** measuring unit OPT1, which
ran each planner switch of DataFusion on and off over the same statements. **Measured:** 2026-12-24 on the 1.5.13
from PyPI, on `staging` and on the wheel of the fix, against Spark 4.1.2 live. Raw outputs are
outside the tree, in the orchestrator's plan folder (`results/f1`, `results/opt1`).

**Status:** part 1 fixed by #1714 (`72c87ec10`). Part 2 was measured on 2026-12-25: its proposal as written here
would be wrong for `NOT IN`; a wider gate is designed and not built.

## Finding

DataFusion 54.1.0 lets a hash join hand the scan of its probe side the lowest and the highest key of its build
side (`optimizer.enable_join_dynamic_filter_pushdown`); the Parquet reader then skips row groups and pages outside
that range. `HashJoinExec` decides this from the join type and the switch alone, not from the join's NULL equality.
The bounds never hold NULL, so a row group whose key is all NULL is skipped, although `INTERSECT`, `EXCEPT` and the
null-safe comparisons (`<=>`, `IS NOT DISTINCT FROM`) match NULL to NULL.

Over two Parquet inputs, one of 1,000 rows whose second row group holds only NULL keys and one of four rows with
two NULL keys, against Spark 4.1.2: `INTERSECT` returned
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
for the sum of the best times of the 22 queries, three rounds). Query 18 reads more: 279 MB with the filter in
every round, and 376, 501 and 556 MB without it. Query 9 reads 858 to 1,103 MB with it and 891 to 1,056 MB
without, which is inside its own scatter; the other 20 read the same to within half a percent. A join of the
60-million-row `lineitem` file, which lies in the order of its join key, to a thousand neighbouring keys chosen
by another column reads 232 MB where it read 3.9 MB and takes 0.19 to 0.28 s where it took 0.05 to 0.06 s (the
release build of the third candidate, three rounds, the machine under a load of 16 to 20).

`RESET` of the key, or of the umbrella key, by name returns DataFusion's default: card NAN-MINMAX-RESET-1.

## Part 2 (open)

Keep the filter for joins that do not match NULL to NULL, which is every ordinary equality join, and leave it off
only where the join's NULL equality is "NULL equals NULL". The switch is one value for a session, so this needs
RePark's own rule after the join is planned, or a session value set per statement. It restores the pruning of
part 1's second measurement.

## Part 2, measured on 2026-12-25: a second cause, and the gate that covers both

A unit that does not compile (CURE1) ran the filter on and off over 13,450 valid cells, ten runs each (134,500 runs), on the
wheel of the third candidate: both doors, `pushdown_filters` off and on, both join modes, nine key types and a key of two
columns, NaN, both zeros, and empty build sides. Raw outputs are in the orchestrator's plan folder
(`results/cure1`, `results/cure1-check`).

**The filter is wrong in two classes, and only there.** In all 1,050 failing cells, each in ten of ten runs:

1. joins that match NULL to NULL, as this card says: `INTERSECT`, `EXCEPT`, `IS NOT DISTINCT FROM`,
   `df.intersect` and `df.subtract`;
2. **the join that an uncorrelated `NOT IN` becomes, which this card did not name.** It must see a NULL of the
   subquery to answer no row, and the filter keeps NULL keys from reaching it.
   `SELECT id FROM p WHERE k NOT IN (SELECT k FROM b)`, with only NULLs in `b`, returned all 8,000 rows where the
   answer is none. The published 1.5.13 does the same: the orchestrator ran the count on the 1.5.13 from PyPI
   (8,000) and on Spark 4.1.2 (0). With the guard of part 1 `staging` answers 0.

No ordinary join failed. **So "leave it off only where NULL equals NULL", as part 2 above proposes, would let the
`NOT IN` failure back in.**

**The gate, designed and not built:** the session value goes back to DataFusion's default, and a physical rule of
RePark's own, after DataFusion's last filter pushdown, rebuilds without its filter every hash join that matches
NULL to NULL or is the null-aware join of `NOT IN`. Mark joins (`IN` and `EXISTS` under `OR`) were not swept and
are the build unit's first measurement.

What comes back, measured with the setting alone on a release build, 12 pairs: the join of the 60-million-row
`lineitem` file to a thousand neighbouring keys reads 3.9 MB for 232.3 MB, in 0.02 of the processor seconds.
TPC-H query 18 reads 279 MB for 526 MB and finishes in 0.41 of the time, at 1.17 times the processor seconds.

Up: [map.md](map.md).
