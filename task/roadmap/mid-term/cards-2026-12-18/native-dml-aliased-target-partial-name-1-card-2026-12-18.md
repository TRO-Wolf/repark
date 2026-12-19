# NATIVE-DML-ALIASED-TARGET-PARTIAL-NAME-1 — on the native door an aliased DELETE target named by part of its name commits

**Rating: S0 (owner, 2026-12-18).**

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-18 by the reviewer of unit CONT1 (`claude-opus-5-5`), on Spark
4.1.2 with Iceberg 1.11.0, on the product of main `f00825b63` (v1.5.12) and on #1625's head, through the native
door with ANSI on.

**Status:** Contained on main by [#1630](https://github.com/TRO-Wolf/repark/pull/1630) on 2026-12-19. See [release state](../../../../STATUS.md#release-state) for availability.

## Finding before #1630

With `t (k, v)` = (1,1), (2,2), (3,3), on the native door:
`DELETE FROM hc.ns.t AS a WHERE t.k > 1`, and the same with `ns.t.k > 1` and `ns.T.K > 1`.

Spark raises `UNRESOLVED_COLUMN` and leaves the table: once the target has an alias, its own name no longer
resolves. RePark's native door commits the delete and leaves (1,1).

#1625 (card [DML-ALIASED-TARGET-FULL-NAME-1](../cards-2026-11-30/dml-aliased-target-full-name-1-card-2026-12-06.md))
refuses the full name `hc.ns.t.k` on the native door and every spelling on the Spark door. Its check compares the
written target name from its first part, so a shorter trailing part of the name passes, and DataFusion's DELETE
planning then drops the alias. The UPDATE forms fail on the native door with a schema error.

A struct column of the target that is named like the table is a case Spark answers; a fix has to keep it.

Up: [map.md](map.md).
