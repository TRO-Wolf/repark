# PLANNER-SWITCH-HAZARDS-1 — six DataFusion settings that give wrong rows or fail when a session sets them

**Rating: proposed S2 (the orchestrator; not yet rated by the owner).** Wrong rows without an error for four of
the six, but only in a session that changes a setting away from RePark's default.

**Date:** 2026-12-24. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-24 by measuring
unit OPT1 on the wheel of `staging` `c3b6b992c`, each against Spark 4.1.2 live. **Not repeated by the
orchestrator**, except the fourth row on the wheel of the third candidate (`416f7a286`): with #1714 in it, the 36
cells of the join kit of card JOIN-FILTER-NULL-KEYS-1 are right on both doors with `pushdown_filters = true`.
Raw outputs are outside the tree, in the orchestrator's plan folder (`results/opt1`, `results/f1`).

**Status:** filed, not dispatched.

## Finding

OPT1 ran 287 statements with each of 66 settings changed, one at a time (84 values): 38 under
`datafusion.optimizer.*`, 26 under `datafusion.execution.*` and two under `datafusion.sql_parser.*`. It ran them
on both doors and over three kinds of data, and compared 55,622 cells. At
RePark's defaults it found the join filter (card JOIN-FILTER-NULL-KEYS-1), the boolean guard (card
ANSI-BOOLEAN-GUARD-RAISE-1) and three defects that were filed already (the limited aggregation, and two on NaN
in `min` and `max`). Six settings are not safe to change:

| Setting a session would set | What happens | Spark |
|---|---|---|
| `optimizer.prefer_hash_join = false` | `k NOT IN (SELECT k FROM u)` with a NULL in `u` returns 699 rows on an Iceberg table and 462 on Parquet | 0 rows |
| `optimizer.filter_null_join_keys = true` | `k NOT IN (SELECT k FROM u WHERE k IS NULL OR k <> 3)` returns 241 rows on Parquet, 240 on an Iceberg table and 17 on rows built in the session | 0 rows |
| `optimizer.enable_piecewise_merge_join = true` | `LEFT JOIN ... ON a.i > b.k` loses its unmatched rows: 504,799 where 508,448 are due | 508,448 |
| `execution.parquet.pushdown_filters = true` | the losses of JOIN-FILTER-NULL-KEYS-1, row by row, on the wheel OPT1 measured; right in 36 of 36 cells of the join kit on the third candidate, where #1714 has turned the join's dynamic filter off; with both turned on there, 17 of the 36 are wrong | right |
| `optimizer.enable_unions_to_filter = true` | ten `UNION` statements fail to plan (`No field named ...`), over Parquet on both doors and over rows built in the session on the Spark door | answers |
| `execution.perfect_hash_join_min_key_density = 0` | a join on keys at the ends of the integer range asks for up to 7.3 TB and fails | answers |

The first of them matters most: RePark's own spill tests set it
(`python/repark-parity/tests/spill/matrix_cells.py`), and it is the usual way to ask for a sort-merge join.

## What a unit would do

Repeat each row first. Then, for each setting, choose: refuse the value by name, as the umbrella key of the
dynamic filters is refused; or repair the route it selects. A session that sets one of them today gets no warning.

Up: [map.md](map.md).
