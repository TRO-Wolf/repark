# ICE-HELD-FRAME-SNAPSHOT-1 unit 1b — measured

Head `618ce46b`, package built from it (`release-fast`), against main `af531fab0` (`pkg-main-af531fab`). Main
`af531fab0` reproduces the grid's recorded main answers (`pkg-main-cb4a8783`) on all 13,072 cells: 0 differ.

## The grid (13,072 cells, both ANSI modes, UTC and New York; main → head, per ANSI mode)

| ANSI | cells | EQUAL | SILENT | REFUSED-WHERE-SPARK-ANSWERS | ACCEPTED-WHERE-SPARK-REFUSED | BOTH-REFUSED |
|---|---|---|---|---|---|---|
| true | 1b cells | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| true | bare `mergeInto` | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| true | all other cells | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| false | 1b cells | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| false | bare `mergeInto` | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| false | all other cells | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |

- **Moved off Spark: 0.** 1b cells still `SILENT` or stored where Spark refused: **0**.
- Class transitions (is_1b, main, head): (False, 'ACCEPTED-WHERE-SPARK-REFUSED', 'BOTH-REFUSED') 16; (False, 'SILENT', 'REFUSED-WHERE-SPARK-ANSWERS') 108; (True, 'ACCEPTED-WHERE-SPARK-REFUSED', 'BOTH-REFUSED') 160; (True, 'SILENT', 'REFUSED-WHERE-SPARK-ANSWERS') 708.
- Non-1b cells whose answer or condition changed: 220, all bare `mergeInto` ({'mrg': 220}).
- 1b refusals by condition on the head:

```
   2184 UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN
   176 INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH
   64 Error during planning: table 'lc.db.vN' not found
   60 Error during planning: table 'lc.dbN.tN' not found
   56 UNRESOLVED_COLUMN.WITH_SUGGESTION
   48 INCOMPATIBLE_VIEW_SCHEMA_CHANGE
   28 CANNOT_UP_CAST_DATATYPE
   20 Error during planning: table 'lc.db.TN' not found
   20 registered Python UDF in SQL is not supported for this statement shape in repark vN
   12 INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS
   8 INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS
   8 Error during planning: table 'lc.db.tN' not found
```

The 122 must-stay-EQUAL 1b cells per mode, the no-change and undo cells, derived frames, `saveAsTable` and
`insertInto` keep their class.

## Card lines left open (head, per ANSI mode)

| card line | ANSI on | ANSI off |
|---|---|---|
| after_add_column_spark_refuses_sat_insertInto_mergeInto_main_stores:ACCEPTED_WHERE_SPARK_REFUSED | 46 | 46 |
| caseSensitive_with_derived_select:ACCEPTED_WHERE_SPARK_REFUSED | 8 | 8 |
| mergeInto_condition_naming_source_alias:REFUSED_WHERE_SPARK_ANSWERS | 8 | 8 |
| mergeInto_follows_live_zone_in_spark:SILENT | 4 | 4 |
| moved_ref_read_live_by_saveAsTable_insertInto_or_derived:SILENT | 28 | 28 |
| registered_udf_in_selectExpr_or_temp_view_text:REFUSED_WHERE_SPARK_ANSWERS | 128 | 128 |

## Facade

At the first build (`618ce46b0`): 50,162 cases, 994 skipped, the 4 allow-listed failures, PASS. At delta 1 (`368b33fcb`,
after main `5bc8993b9` and 52 new pins): 50,843 cases, 994 skipped, the 4 allow-listed failures seen 4 of 4, PASS
(wall 1,473 s, `--timeout=900`).

## Spark-door scoreboard (all lanes, main against head)

```
0 cells differ between runs
# Spark-door scoreboard: r3 main
Revision `af531fab09f79d058ea7a627f6b4f2cfceba4c61`, Spark 4.1.2, measured 2026-12-02.
Comparable 16,645; EQUAL 9,238 (55.50%); recorded exclusions 0; excluded at run 0; flaky 0.
| Class | All | ANSI on | ANSI off |
| --- | ---: | ---: | ---: |
| EQUAL | 9,238 | 4,524 | 4,714 |
| BOTH-REFUSED | 1,802 | 1,130 | 672 |
| WRONG-VALUE | 1,040 | 521 | 519 |
| WRONG-TYPE | 981 | 527 | 454 |
| NULLABILITY-ONLY | 1,260 | 569 | 691 |
| ACCEPTED-WHERE-SPARK-REFUSED | 419 | 345 | 74 |
| REFUSED-WHERE-SPARK-ANSWERS | 1,905 | 923 | 982 |
| Lane | Comparable | EQUAL | Share |
| --- | ---: | ---: | ---: |
| aggregate-api-extras | 28 | 0 | 0.0% |
| aggregate-grid | 1,043 | 727 | 69.7% |
| aggregate-grid-writes | 40 | 20 | 50.0% |
| aggregate-registry | 314 | 0 | 0.0% |
| card-writes | 40 | 8 | 20.0% |
| catalog | 10 | 2 | 20.0% |
| constructor-schema | 72 | 56 | 77.8% |
| controls | 15 | 6 | 40.0% |
| dates | 3,072 | 1,761 | 57.3% |
| declared-refusals | 88 | 0 | 0.0% |
| extended-writes | 14 | 2 | 14.3% |
| file-pins | 20 | 12 | 60.0% |
| files | 172 | 64 | 37.2% |
| frame-methods | 198 | 180 | 90.9% |
| frames-groups | 300 | 158 | 52.7% |
| frames-groups-bounds | 12 | 2 | 16.7% |
| frames-groups-writes | 43 | 22 | 51.2% |
| local-statements | 10 | 0 | 0.0% |
| nested-pairs | 2,124 | 414 | 19.5% |
| nested-writes | 36 | 15 | 41.7% |
| numbers | 1,360 | 730 | 53.7% |
| parser-errors | 50 | 0 | 0.0% |
| public-examples | 376 | 174 | 
```

## Cost (one `measure.sh exclusive` hold; shapes: six alternating runs per side, medians of per-run medians; C-012: main, head alternating, main first and last)

| shape | main | head | head / main | runs (main, head) | bar | verdict |
|---|---|---|---|---|---|---|
| `bare_append_2m` | 0.0511 s | 0.0534 s | **1.047x** | 6, 6 | 1.15x | pass |
| `bare_append_after_insert` | 0.0517 s | 0.0559 s | **1.081x** | 6, 6 | 1.15x | pass |
| `join_text_cor` | 0.0389 s | 0.0433 s | **1.112x** | 6, 6 | 1.15x | pass |
| `short_append_10` | 0.0312 s | 0.0315 s | **1.010x** | 6, 6 | 1.15x | pass |
| `derived_append_2m` | 0.0536 s | 0.0540 s | **1.006x** | 6, 6 | 1.05x | pass |
| `c012p6` | 47.9000 s | 48.3700 s | **1.010x** | 4, 3 rc 0 | 1.05x | pass |
| `c012rest` | 51.2700 s | 51.5700 s | **1.006x** | 4, 3 rc 0 | 1.05x | pass |

## Mutants

See [../evidence/mutants.json](../evidence/mutants.json). The hold-time ANSI mutant survives: RePark's planning gave the
same output types and nullability under both modes in every probed shape, so no pin can see it (unit-1b.md, ANSI).

Up: [unit-1b.md](unit-1b.md).
