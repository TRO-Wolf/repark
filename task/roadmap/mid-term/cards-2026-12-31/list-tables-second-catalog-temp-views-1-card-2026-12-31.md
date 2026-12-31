# LIST-TABLES-SECOND-CATALOG-TEMP-VIEWS-1 — `listTables()` under `USE hc.db` lists the session's temporary views

**Rating: proposed S4 (the records agent's proposal for the orchestrator; the hand-back rates nothing; not rated by
the owner).** A difference in catalog metadata; no value is wrong. A loop that drops what `listTables()` names would
drop the temporary views too.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** unit AL1 (`handback/al1.md` in the orchestrator's plan folder,
"Found on the way, not this unit's"; 4 of the 188 head cells of its class kit that differ from Spark and are not made by
an alias). **Measured:** by AL1 on `staging` `dfeda8855`; again on 2026-12-31 by the records agent on the CI wheel of
`staging` `b305724ef`, against Spark 4.1.2 live with the Iceberg 1.11.0 runtime. Raw outputs are outside the tree.

**Status:** open, not dispatched.

## Finding

A session with an Iceberg Hadoop catalog `hc`, a temporary view `tmpv15`, `USE hc.db`, a table `hc.db.t15`, then
`spark.catalog.listTables()`:

| | names (`isTemporary`) |
|---|---|
| Spark 4.1.2 | `t15` (false) |
| `staging` `b305724ef` | `t15` (false), `tmpv15` (true) |

Not measured: a default session, `listTables("<namespace>")`, other catalog kinds.

## Related records

- The update of 2026-12-31 to [EAGER-OWN-1](../eager-own-1-card-2026-09-13.md): the internal names `listTables()`
  lists.

Up: [map.md](map.md).
