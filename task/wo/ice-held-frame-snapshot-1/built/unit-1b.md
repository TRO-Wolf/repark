# ICE-HELD-FRAME-SNAPSHOT-1 unit 1b — the loud refusal of a held bare frame's re-plan

By Claude Opus 5.5 (`claude-opus-5-5`), effort xhigh, 2026-12-02. S1, label-blocking. Step 0 and the grid were
written before this build, outside the repository (the orchestrator's scratchpad, `heldframe1b/`).

## The owner's words

2026-12-01, about 13:45Z (A8):

> 8. Held-frame unit 1b is already ruled: S1 and label-blocking
>    (2026-11-20), built as "fix the reached cases and refuse the rest"
>    (2026-11-23). Its step 0 checks reach against the workload list.
>    Where no job reaches a case, the build is a loud refusal.

2026-12-02, window 01:00Z to 09:00Z:

> Merge words. Unit 1b's PR and the NTZ DELETE unit's PR merge on a fresh
> verifier's PASS, green CI and 0 cells off Spark. On a verifier FAIL of
> #1468, unit 1b or the DELETE unit: one delta on the verifier's findings
> only, then a fresh re-check. A second FAIL parks the PR for me.

Step 0 found no workload case that reaches any of the six 1b shapes (annex-2026-11-22: 334 Iceberg step cells and
2,176 cells), so the whole unit is the loud refusal.

## Spark's rule (step 0, measured on Spark 4.1.2)

A `DataFrameWriterV2` action (`create`, `createOrReplace`, `replace`, `append`, `overwritePartitions`,
`overwrite(<filter>)`) and `DataFrame.mergeInto` on a **bare** frame re-plan the frame's name or SQL text under the
live session at each action: the table's current schema and identity, `USE`, temp views, `caseSensitive`, registered
UDFs, and branch, tag and `TIMESTAMP AS OF` heads. The ANSI mode stays the one the text was parsed under, and
`VERSION AS OF <id>` stays pinned. A bare frame comes from `spark.table`, `spark.read.table` (travel options
included) or `spark.sql`, with nothing after it. Derived frames, `saveAsTable` and `insertInto` keep the hold's plan.
The grid widened step 0 by `mergeInto` of a bare frame: step 0's `MI` cells used `alias()`, which derives.

## The build

**Source.** `python/repark/src/repark/spark/writer_replan.py::_note_source` records, in a weak map keyed by the frame, the kind (`table`,
`read`, `sql`), the user's own name or text, the travel options, the hold-time ANSI and, for a text through the
registered-UDF rewrite, the registry entries it calls. Seats: `catalog_surface.py::session_table` (not when a table
cache serves the frame), `session/reader.py::DataFrameReader.table` with travel options (line-neutral at its
1,000-line ceiling, through `writer_replan._read_table`), and `session/sql_run.py::run_sql` for a user query (a
`SELECT` or `WITH` text with no `INSERT`, `UPDATE`, `DELETE` or `MERGE` word; never `SET`, `CACHE`, a UDTF, DDL or
DML). Any DataFrame operation makes a new object without a source; `surface_a.py::localCheckpoint`, which returns its
receiver, forgets it. A cached or persisted frame is not checked: Spark's re-plan reads the cache when the plan is
unchanged, and the first head refused a no-change cached append (83 facade cases, with path reads below).

**Check.** `writer_replan.refuse_replanned_frame(frame, matching)` runs from
`writer_readwriter.py::DataFrameWriterV2._existing_table_ref` (`named`: `append`, `overwritePartitions`, `overwrite`)
and `::_run_ctas` (`ordered`: `create`, `createOrReplace`, `replace`), through `writer_layout`, and from
`merge.py::MergeIntoWriter.merge` (`merge`; `named` with schema evolution). It re-plans the source under the hold-time
ANSI (planning only: no data is read) and raises the re-plan's own error as it is. Then
`crates/repark-spark/src/view_ddl/frame_settings/replan_match.rs::replan_difference`, through the PyO3 entry
`plan_introspect.rs::held_replan_difference`, compares:

- the output: `Ordered` by names, types and nullability in order; `Named` the same set; `Merge` every held column,
  a column only the re-plan has allowed, as `insertAll` never reads it;
- the plan shape (node kinds, pre-order with subqueries, a view inlined through `get_logical_plan`);
- the leaves in order: the same object; a live Iceberg leaf by catalog, identifier, table UUID and 1a's
  `held_iceberg::column_changes` under the held binding's mode (1a's rule, reused); a pinned leaf by table UUID and
  snapshot id (`repark_core::time_travel::note_pin`/`pin_of`, recorded where `time_travel.rs`, `wap.rs` and the
  reader's `read_table_at` build an `IcebergStaticTableProvider`); a SQL temp view by its home, text and creation
  schema (`ReplanningTempView::same_definition`); another leaf by scan name, provider type and schema (a path read
  re-plans to a new provider), except an in-memory `MemTable`, which matches only as the same object.

A live leaf's data snapshot is never compared, so a same-session `INSERT`, `MERGE`, `UPDATE`, `DELETE` or partition
overwrite still writes as before. A match lets main's write run unchanged; a difference raises
`[UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN]` (SQLSTATE `0A000`) naming the reason: the columns changed, a name resolves
to another relation, the table was created again, a branch, tag or timestamp resolves to another snapshot, or a
function was registered again with another body.

**A UDF text** is checked by its registered functions alone, not re-planned: the rewrite materialises the UDF's input,
so its leaves are new objects at each run and the first head refused a no-change write (72 grid cells moved off Spark;
fixed in the second commit). A function matches when it is the same object, or one with the same code, constants,
names, defaults and closure and the same return type, so a UDF registered again with the same body still writes.

**ANSI.** RePark's planning gave the same output types and nullability under both ANSI modes in every shape probed (22
texts: casts from string, double and int, arithmetic, `element_at`, dates, timestamps, decimals), so the carried
hold-time ANSI changes no measured answer; it follows Spark's parse-time rule, and its mutant survives (below).

## Measured

See [unit-1b-measured.md](unit-1b-measured.md) for the grid, the facade, the Spark-door scoreboard, the cost and the
mutants, and [../evidence/counts.json](../evidence/counts.json) and [../evidence/mutants.json](../evidence/mutants.json).

## Out of the unit (card lines, measured on the grid, not built)

- A moved branch or tag read live by `saveAsTable`, `insertInto` or a derived frame.
- After `ADD COLUMN`, Spark refuses `saveAsTable`, `insertInto` and `mergeInto` of a SQL-view text, a derived branch
  frame or a derived frame, and main stores.
- `caseSensitive` with a derived `select`.
- A registered Python UDF in `selectExpr` or a temp-view text: main refuses where Spark answers.
- `mergeInto` with a condition that names the source alias.
- `mergeInto` of a bare SQL text after a session zone change: Spark follows the live zone, main keeps the hold zone
  (the zone is not a re-plan difference here, so the check passes and main's write runs).
- A name or table change under a registered-UDF text keeps main's answer (the UDF check above).

Up: [../map.md](../map.md).
