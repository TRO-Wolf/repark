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
registered-UDF rewrite, the registry entries it calls, and for a frame a `CACHE TABLE` serves, that cache frame's
lineage plan (delta 1). Seats: `catalog_surface.py::session_table`, `session/reader.py::DataFrameReader.table` with travel options (line-neutral at its
1,000-line ceiling, through `writer_replan._read_table`), and `session/sql_run.py::run_sql` for a user query: a text whose statement is
`SELECT`, `WITH … SELECT`, `VALUES` or `TABLE`, judged by `_statement` (string literals and comments masked, a `WITH`
list skipped by parenthesis depth), so a write word inside a literal or an identifier no longer leaves the text
unchecked (delta 1, A3); never `SET`, `CACHE`, a UDTF, DDL or DML. Any DataFrame operation makes a new object without a source; `surface_a.py::localCheckpoint`, which returns its
receiver, forgets it. A cached or persisted frame is checked against its lineage plan, not
the cache scan (delta 1, A1; the rule is below).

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
  re-plans to a new provider); an in-memory `MemTable` (a DataFrame temp view, the UDF rewrite's input) matches as the
same object or, when the object differs, by schema and rows (delta 1, A4).

A live leaf's data snapshot is never compared, so a same-session `INSERT`, `MERGE`, `UPDATE`, `DELETE` or partition
overwrite still writes as before. A match lets main's write run unchanged; a difference raises
`[UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN]` (SQLSTATE `0A000`) naming the reason: the columns changed, a name resolves
to another relation, the table was created again, a branch, tag or timestamp resolves to another snapshot, or a
function was registered again with another body.

**A UDF text** is checked by its registered functions first: a function matches when it is the same object, or one
with the same code, constants, names, defaults and closure and the same return type, so a UDF registered again with
the same body still writes. When they match, the text is re-planned like any other (delta 1, A2): the rewrite
materialises its input into a `MemTable`, which matches by its rows, so a `USE` or a shadowing view under a UDF text
refuses and a no-change write does not.

**A cached frame** (delta 1, A1). Spark re-plans it too and serves a cache only while the re-plan still matches a
cached plan. `writer_replan._cache_serves` keeps main's write where Spark serves the cache: a column change on a
cached relation (a cached `spark.table` or `read.table` frame, a frame a `CACHE TABLE` serves, or a text reading
one) until the table is written after the change (`replan_match::columns_written`: its current snapshot
carries its current schema id); a by-name or merge write of a cached text whose column names stay; a moved tag. A name
change, a recreate, a written branch and a cached text's other column changes refuse.

**ANSI.** RePark's planning gave the same output types and nullability under both ANSI modes in every shape probed (22
texts: casts from string, double and int, arithmetic, `element_at`, dates, timestamps, decimals), so the carried
hold-time ANSI changes no measured answer; it follows Spark's parse-time rule, and its mutant survives (below).

## Delta 1 (2026-12-02): the verifier's four class (a) findings

The owner's words, 2026-12-02, window 01:00Z to 09:00Z:

> Merge words. Unit 1b's PR and the NTZ DELETE unit's PR merge on a fresh
> verifier's PASS, green CI and 0 cells off Spark. On a verifier FAIL of
> #1468, unit 1b or the DELETE unit: one delta on the verifier's findings
> only, then a fresh re-check. A second FAIL parks the PR for me.

The fresh verifier failed the head `733935fa6` on four findings, all measured in its 224-cell attack harness (both
ANSI modes, two zones); main and the head answered alike in the first three:

| finding | cells | head | delta 1 |
|---|---|---|---|
| A1, a cached or persisted bare frame was never checked | 28 | `SILENT` | the cached-frame rule above |
| A2, a registered-UDF text was not re-planned for names | 12 | `SILENT` | re-planned after the function check |
| A3, a text with `INSERT`, `UPDATE`, `DELETE` or `MERGE` anywhere went unrecorded | 12 | `SILENT` | recorded by statement kind |
| A4, a DataFrame temp view rebuilt with the same rows refused | 4 | `EQUAL` → refused | a `MemTable` matches by rows |

Class (b), fixed here: the out-of-unit list is the brief's five lines (the registered-UDF name change and the cached
frame are no longer exclusions; the bare `mergeInto` zone change and the metadata-table count are card lines, the
verifier's class (c)); the source rule says how a text is judged; the facade count is re-measured (50,843 cases at the delta).
**Spark's cached-frame rule, measured first** (1,224 cells: `cache()`, `persist()`, lazy `cache()` and `CACHE TABLE`,
each against every 1b change kind and the same column changes with no later write, three writers, both ANSI modes):
a name that resolves elsewhere misses every cache; a cached relation still matches its table after a column change
until a write re-caches it; a cached text's projection does not match after a column change; `DROP` uncaches; a write
to a branch re-caches it and moving a tag does not. The build follows it (above). On those cells the delta stores no
row Spark does not store: main's 320 `SILENT` and 72 accepted-where-Spark-refused cells refuse, its 466 `EQUAL` cells
stay `EQUAL`, and the head's 2 cells off Spark (a `CACHE TABLE` text after a reorder, both modes) return to `EQUAL`.

**Measured on the delta** (`368b33fcb`, against main `5bc8993b9` and the head):

- the verifier's attack harness, 224 cells read back on Spark: every A1, A2 and A3 cell is the named refusal, the 4 A4
  cells are `EQUAL`, and the other 168 keep the head's class;
- the grid, 13,072 cells: 0 moved off Spark, 0 1b cells `SILENT` or stored where Spark refused, and 0 cells change
  class or error condition against the head;
- the facade, `python/repark/tests` in one run: 50,843 cases, 994 skipped, the 4 allow-listed failures only;
- the Spark-door scoreboard, all lanes: `EQUAL` 9,238 of 16,645 on both sides, moved off 0;
- cost, one exclusive hold, six alternating runs per side (C-012 main 4, delta 3), delta / main medians: C-012
  `c012p6` 0.998 and `c012rest` 0.997 (hard 1.05), bare 2M append 1.019, the same after an `INSERT` 1.021, the join
  text `createOrReplace` 1.105, the 10-row append 0.985 (bars 1.15), the derived append 0.950 (1.00), a cached bare
  2M append 0.965 (1.15); every rc 0;
- pins: `test_ice_held_frame_snapshot_1b_d1.py`, 52 cells (26 shapes, both ANSI modes) recorded on Spark 4.1.2, with
  Rust's `a_rebuilt_memory_table_matches_by_its_rows`; the four delta mutants each turn pins red
  ([../evidence/mutants.json](../evidence/mutants.json), `delta1_*`); counts in `evidence/counts.json` (`delta1`).

`47eb1d6c6` then borrows the cached relations' plans in the PyO3 entry instead of cloning them outside the grown
stack (the `grown_stack_guard_rejects_bypass_sites` test); its package (crates `57b01e05`) repeats the pins, the
attack harness and the cached-frame cells with the same class in every cell. Product lines: 165 added, 15 deleted
(above the 150 expected, under 200).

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

## Card lines (head = main, unlike Spark, outside the 1b change kinds; the verifier's class (c))

- `mergeInto` of a bare SQL text after a session zone change: Spark follows the live zone, main keeps the hold zone.
  A zone flip is not a 1b change kind.
- `SELECT count(*) FROM t.snapshots` held across a data `INSERT`: RePark reads the metadata table at hold, derived
  frames too; a data change is not a 1b change kind.

Up: [../map.md](../map.md).
