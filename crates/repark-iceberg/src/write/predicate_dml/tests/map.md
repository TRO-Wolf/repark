# map — repark-iceberg/src/write/predicate_dml/tests

ICE-MIXED-CASE-1 (2026-09-17): predicate-DML pins covering the case-insensitive scope delegation.

CC-3 (2026-08-30): comments condensed to one line; banners removed; truncated comments rewritten as complete sentences (D-001).

## Purpose

Identity DELETE/UPDATE tests. `predicate_dml.rs` declares `#[cfg(test)] mod tests;`.

## Contents

- `mod.rs` — thin index.
- `alias_shadow.rs` — **DML-SUBQUERY-ALIAS-SHADOW-1 (2026-12-06):** the allow-lists and the metadata delete decline a full target name under a subquery relation of the alias's name (`AS t`, `AS T`, unaliased `ice.ns2.t`, the target itself) and under any subquery of an aliased target; the control spellings (`AS q`, an unaliased `sk`, the name outside the subquery) still claim; an enclosing subquery's relation shadows a nested reference and a sibling subquery's does not. **Delta 1:** a catalog-named target (`ice.ns.ice`) declines; a declined `SET` value refuses with the `SET column = (SELECT ...)` text; a planned subquery with a struct column `t` refuses and `AS q` over a plain table does not.
- `batch_nullability.rs` — **UPDATE-SCHEMA-BATCH-MISMATCH-1 (2026-11-13):** two one-row batches on a fixed planned schema (an `Int32` value column holding a NULL in one), projected by `project_update_data_batch` and handed to `MemTable::try_new` as `register_update_values_table` does: the NULL-free batch first registers, the reverse order registers, a computed NULL into a required field keeps one nullable schema for the writer, and a required field planned non-null stays non-nullable.
- `cow_update.rs` — **COW-UPDATE-UNMATCHED-1 (2026-12-03):** a copy-on-write `UPDATE … WHERE id = 1` on a one-file v2 and v3 table through `execute_predicate_dml` on a plain DataFusion session: `SET s = CAST('2026-02-01' AS DATE)` keeps the unselected `STRING` text (red without the cast: the union reparses it as a `DATE`), `SET s = true` stores `true` (red without it: the union refuses `Utf8` against `Boolean`), and `SET c = CAST(c AS DECIMAL(38,2))` keeps the unselected `DECIMAL(38,10)` values (a control here: plain DataFusion widens the union; the Spark door's narrower common type is pinned by the facade file `test_cow_update_unmatched_1.py`).
- `subquery_where.rs` — **REPARK-SQL-UPDATE-SUBQUERY-WHERE-1 (2026-10-16):** the shared G3-E8
  refusal's pins. The five allow-listed forms pass only with the identity exemption; six forms
  outside the allow-list, two-part names among them, refuse with or without it; six statements
  with no subquery in a DML `WHERE` pass either way; the `UPDATE` and `DELETE` texts equal the
  G3-E8 text byte for byte, and a target that is not a plain table renders `<table>`. **EXISTS-OVER-AGGREGATE-1 (2026-12-17):** computed-projection `EXISTS` forms refuse; plain projections stay allowed.
- `plain.rs` — **RP-9 r2:** `try_allowed_plain_identity` accepts `DELETE … WHERE id = 0` on a
  three-part name and refuses a subquery `WHERE`, a literal `IN` list, an `UPDATE`, and a
  four-part branch selector (those stay on the IN/EXISTS allow-list or the fork delete exec).
  **WO U9-TYPES-1 PR2 (2026-09-26):** the gate helper follows the rename to
  `selection_refs_needs_fork`.
  **ICE-LIST-NULL-2 (2026-09-19):** the gate pins — a compound predicate over a list, a
  map and a struct column each need the fork, a bare nested `IS NULL` is still not a
  plain-identity claim at all, a primitive-only compound and an unknown column stay off
  the fork, and a target-qualified nested column still needs it.
  **ICE-SESSION-WRITE-CONF-1 round 2 (2026-09-19):** the four-part row above is now the
  opposite claim. Round 1's branch-write step made `split_branch_parts` peel a
  `branch_<name>` selector, so `DELETE FROM ice.sales.t.branch_b WHERE id = 0` IS a plain
  identity and carries `branch: Some("b")` — that is the whole point of the step, and the
  owned route is the only one that can stamp the session conf on a branch head. The Spark
  door still decides whether the ref-qualified name survives to get here
  (`repark-spark` `write_to_branch.rs` keeps it only when the session write conf is set).
  A `tag_<name>` selector and an empty `branch_` both stay four parts and decline, so a
  tag is never written.
- `predicate_dml.rs` — DELETE: `IN` / `NOT IN (SELECT …)` including the NULL 3VL trap,
  `[NOT] EXISTS` with and without correlation, correlated `IN`, isolation-level pins
  (M19 / A10).
- `update.rs` — ICE-OCC-SCOPED-1: the two isolation pins hand `commit_overwrite` a
  `&CommitScope::unscoped(isolation)` (the commit now takes a scope, not a bare level).
- `update.rs` — identity `UPDATE … SET <scalar> WHERE col IN`. Unknown
  `write.delete.granularity` refuses before any parquet write (MW-9). **V3-9:**
  `identity_pairs_share_one_arc_per_data_file_path` counts `Arc` identities over 600,003 pairs
  on two paths and requires exactly two allocations.
  **ICE-SESSION-WRITE-CONF-1 (2026-09-19):** the isolation batteries call
  `merge::commit_overwrite` directly, keeping their spellings across the
  `cow_commit` split.

## Pointers

- Up: [../map.md](../map.md)
- **ICE-SESSION-WRITE-CONF-1 round 1 (2026-09-19):** the spec builders here name the new
  `branch: None` field (a `None` branch is the current-ref write these batteries pin).
