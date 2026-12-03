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
`SELECT`, `WITH … SELECT` or `VALUES` (a `TABLE` text would be too, but RePark refuses `TABLE t` at parse, so none
reaches a writer), judged by `_statement` (string literals and comments masked, a `WITH`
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
same object or, when the object differs, by schema and rows in order (delta 1, A4): a view rebuilt with the same
rows in another order, or the same values under a wider type, refuses (the re-check's F6).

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

**A cached frame** (delta 1, A1; delta 2). A cached or persisted frame is checked against its lineage plan, not the
cache scan, and since delta 2 a re-plan that differs refuses, cached or not: there is no cache exception. Spark serves
a cache in some of those cells; card HELD-FRAME-CACHE-SERVE-1 takes them after the label (delta 2, below).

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
to a branch re-caches it and moving a tag does not. Delta 1 built that rule; delta 2 deleted it (below). On those cells the delta stores no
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

## Delta 2 (2026-12-03): the cache exception deleted

The owner's words, 2026-12-03 about 00:40Z (Q1), verbatim:

> Q1. Unit 1b (#1471): one more delta, option (b) in its simplest form.
>   - Change: delete the cache exception (writer_replan._cache_serves and
>     what only it uses). A bare frame whose re-plan differs refuses, cached
>     or not. No new product logic, product lines net zero or fewer. If the
>     builder needs new logic: halt and ask.
>   - My "0 cells off Spark" term is replaced for this unit by this bar,
>     against main 5bc8993b9:
>     a. Re-check attack, 1,678 cells: silent 0, stored where Spark refuses
>        0, equal to refused exactly 150, equal stays equal 518.
>     b. First-check harness, 224 cells: equal to refused 8; the 16 silent
>        cells are the two card lines only.
>     c. Grid 13,072 and unseen 184: 0 off, 0 silent 1b cells.
>     d. Every equal-to-refused cell is HELD_FRAME_REPLAN where a cache is
>        involved, or the rebuilt temp view of F6.
>     e. Scoreboard 0 off, facade allow-list only, cost bars unchanged,
>        workload replay 0 cells moved.
>   - Pins for the flipped cells are re-recorded as a declared divergence.
>   - Fresh builder (Opus 5.5 xhigh), then a fresh verifier (Opus 5.5 high)
>     against this bar. PASS and green CI: merge #1471. FAIL: it parks, no
>     further round.
>   - Label line: writeTo or mergeInto of a frame built only from a table
>     name or SQL text refuses after its columns, its table, a branch or tag
>     head, a name's target or a called function changed, including where
>     Spark would serve a cache.
>   - New card after the label, S2: HELD-FRAME-CACHE-SERVE-1, map Spark's
>     cache rules and answer the refused cells. Option (a) moves there.
>   - The two silent lines outside 1b (mergeInto of a SQL-text frame after a
>     zone change; a held count over a metadata table across an INSERT):
>     S1, not label-blocking, each named in the label.

**The change** (`fced7761f`): `writer_replan._cache_serves` and `_cached_relations`, the PyO3 entry
`plan_introspect.rs::held_columns_written` and `replan_match.rs::columns_written` are deleted. A bare frame whose
re-plan differs refuses with `UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN`, cached or not. Product lines: 1 added, 112
deleted (net −111). No new logic.

**The bar, measured on the head** (package `pkg-d2-fced7761`, against main `5bc8993b9` and the recorded Spark 4.1.2
answers; every stored table read back on Spark):

| item | the owner's bar | delta 2 |
|---|---|---|
| a. re-check attack, 1,678 cells | silent 0, stored where Spark refuses 0, equal → refused 150, equal stays 518 | 0, 0, **150**, **518**; every other cell keeps the delta 1 head's class |
| b. first check's harness, 224 cells | equal → refused 8; the 16 silent cells are the two card lines | **8** (a cached frame after a reorder 4, after a moved tag 4); 16 = the zone `mergeInto` 8 and the metadata count 8 |
| c. grid, 13,072 cells | 0 off, 0 silent 1b cells | 0 moved off, 0 1b `SILENT` or stored where Spark refused; 0 class and 0 condition changes against the delta 1 head |
| c. unseen, 184 cells | 0 off, 0 silent 1b cells | **0 moved** (the fresh verifier's replay); the only silent cells are 4 `u_metadata_count`, head = main: the owner's metadata-count line, outside 1b |
| d. every equal → refused cell | `HELD_FRAME_REPLAN`, a cache or F6 | all 158 `HELD_FRAME_REPLAN`: 150 with a cache, 8 F6 |
| e. scoreboard, facade, cost, replay | 0 off; allow-list only; bars unchanged; 0 moved | scoreboard moved off 0 (`EQUAL` 9,238 of 16,645 both sides); facade 50,843 cases, the 4 allow-listed failures only; cost (below): C-012 and the 1.15 shapes within their bars, the derived append 1.064 over its 1.00 in the first hold and 0.991 in a second; replay 0 of 2,510 cells moved |

The 150 of (a) by change: `ADD COLUMN` with no write after it 28, `INSERT` then `ADD COLUMN` 28, a branch `INSERT`
then `ADD COLUMN` 28, a second frame re-caching then `ADD COLUMN` 28, a reorder 22, a moved tag under a cached tag
frame 4, a fast-forwarded branch under a cached branch frame 4, F6's rebuilt temp view 8. By cache form: `cache()`
52, `CACHE TABLE` 44 and a `CACHE TABLE` text 2, lazy `cache()` 18, `persist()` 18, another frame caching the table 8,
F6 8. 130 of them were `EQUAL` on the delta 1 head; 20 (F4, F5, F6) already refused there. Fable's overlay of the same
change answered identically in every cell of (a) and (b).

**Cost** against the delta 1 head (`pkg-d1-47eb1d6c`), one `measure.sh exclusive` hold, six alternating runs per side
(C-012 delta 1 4, delta 2 3), delta 2 / delta 1 medians, every rc 0: C-012 `c012p6` 1.006 and `c012rest` 1.006 (hard
1.05); bare 2M append 1.134, the same after an `INSERT` 1.018, the join text `createOrReplace` 0.951, the 10-row
append 1.037 (bars 1.15); a cached bare 2M append with no change, which still writes, 1.046 (1.15); the derived
append 1.064 against its 1.00. The derived write records no source, so it returns before any line the delta touched; a
second exclusive hold of the six shapes gave 1.024, 1.002, 1.002, 0.974, 1.003 and the derived append 0.991, and an
A/A hold (delta 1 against itself) 0.945 to 1.019, the derived append 1.013. The facade's first run (the workload
replay ran beside it for a minute) added one load-flaky cell, `test_h3_spill_matrix` `window_unbounded-64M`, which
passes alone on delta 2 (2 of 2) and main; the second run had the allow-listed four only.

**Pins.** The five cached shapes of `test_ice_held_frame_snapshot_1b_d1.py` that Spark serves from its cache (10
cells: a cached frame after a reorder alone and after `ADD COLUMN` alone, a cached tag frame after a moved tag, a
cached text's widened column by name, a `CACHE TABLE` text's reorder) are re-recorded as a declared divergence:
`SPARK_SERVES_ITS_CACHE_D1` names them and
`test_spark_serves_its_cache_and_repark_refuses_as_a_declared_divergence` asserts Spark answered and RePark raises
`HELD_FRAME_REPLAN`. No other pin changes. Both 1b files, 256 cells: delta 2 0 failed, main 172. Mutant
`delta2_cache_exception_restored` (the delta 1 head's product tree, package `pkg-d1-47eb1d6c`) turns exactly those
10 red. No earlier mutant tested only the deleted code; none is dropped.

**The label line** (the owner's, verbatim): writeTo or mergeInto of a frame built only from a table name or SQL text
refuses after its columns, its table, a branch or tag head, a name's target or a called function changed, including
where Spark would serve a cache.

The refused cells where Spark serves a cache go to card HELD-FRAME-CACHE-SERVE-1 (S2, after the label):
[../../../roadmap/mid-term/cards-2026-11-30/held-frame-cache-serve-1-card-2026-12-03.md](../../../roadmap/mid-term/cards-2026-11-30/held-frame-cache-serve-1-card-2026-12-03.md).
Counts: [../evidence/counts.json](../evidence/counts.json) (`delta2`).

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

## The two silent lines outside 1b (S1, not label-blocking, each named in the label; owner 2026-12-03)

Head = main, unlike Spark, outside the 1b change kinds (the verifier's class (c)); 16 cells of the first check's
harness.

- `mergeInto` of a bare SQL-text frame after a session zone change: Spark follows the live zone, main keeps the hold
  zone. A zone flip is not a 1b change kind.
- A held `SELECT count(*) FROM t.snapshots` across a data `INSERT`: RePark reads the metadata table at hold, derived
  frames too; a data change is not a 1b change kind.

By the owner's words of 2026-12-03 both lines are S1, not label-blocking, and each goes into the label text (draft
#1470) as its own not-covered line, apart from the label line above.

**The fresh verifier (2026-12-03, Opus 5.5 high): PASS, 0 class (a),** graded at `a655feb8d` against main
`5bc8993b9`: a 0 / 0 / 150 / 518; b 8, the 16 silent cells the two lines above; c grid 0 off and 0 silent 1b cells,
unseen 0 moved; d 158 of 158 `HELD_FRAME_REPLAN` (150 with a cache, 8 F6); e scoreboard 0 off, facade the 4
allow-listed failures (50,843 cases, 996 skipped in its run), workload replay 0 of 2,510 moved, the derived append
1.001; its own 392-cell attack found no no-change refusal. Its record nits are fixed here.

Up: [../map.md](../map.md).
