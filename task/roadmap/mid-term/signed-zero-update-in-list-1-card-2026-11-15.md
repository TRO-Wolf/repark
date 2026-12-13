# Card SIGNED-ZERO-UPDATE-IN-LIST-1: `UPDATE … WHERE` and `DELETE … WHERE` with `v IN (w)` over FLOAT/DOUBLE columns miss a `-0.0` row against `0.0`

**Date:** 2026-11-15. **Filed by:** the DECIMAL-DOUBLE-UNION-COERCION-1 part 1 builder (`claude-opus-5-5`), from
its step 0′ finding F3. The orchestrator ruled it a card on 2026-11-15.

**Status:** filed 2026-11-15 (pre-existing: main `dc6b4c94` and part 1's head answer alike); built 2026-12-01 on lane
branch `fix/signed-zero-update-in-list-1`, READY_FOR_GATES. `DELETE … WHERE` misses the same rows (the verifier's
grid, 2026-12-01). See "The build (2026-12-01)" below.

**Severity: S1, a wrong write.** The UPDATE leaves a row unchanged that Spark changes. It is on scalar DOUBLE
columns of a format-v2 table on the Spark door, so it is **inside the scoped label ICE-V2-FLAT-AWS-LABEL-1** and is
label-blocking. It was measured on a local hadoop catalog; the predicate is planned by the engine, not the catalog.

## Measured (Spark 4.1.2 on JDK 17 against main `dc6b4c94` and the part-1 head, 2026-11-15)

Table `(id INT, v DOUBLE, w DOUBLE)`, rows `(1, -0.0, 0.0)` and `(2, 0.5, 0.5)`, then
`UPDATE t SET id = id + 100 WHERE <predicate>`. The ids after the UPDATE:

| predicate | copy-on-write: Spark / main / head | merge-on-read: Spark / main / head |
|---|---|---|
| `v IN (w)` | [101, 102] / [1, 102] / [1, 102] | [101, 102] / [1, 102] / [1, 102] |
| `v IN (w, 5.0D)` | [101, 102] / [1, 102] / [1, 102] | [101, 102] / [1, 102] / [1, 102] |
| `NOT (v NOT IN (w))` | [101, 102] / [1, 102] / [1, 102] | [101, 102] / [1, 102] / [1, 102] |
| `v = w` (control) | [101, 102] on all three | [101, 102] on all three |
| `v IN (0.0D)` (control) | [2, 101] on all three | [2, 101] on all three |

- The counts are identical in both ANSI modes.
- The `SELECT id … WHERE <predicate>` forms are right on all three builds.
- So only the UPDATE path compares an IN list of FLOAT/DOUBLE **columns** by bits.

In this unit's DML set it shows as `z/cow/update_in` and `z/mor/update_in`:
- Spark `[3, 101, 102]`;
- main `[101, 102, 103]` (the `decimal(30,15)` coercion matches `1e-20`);
- the part-1 head `[1, 3, 102]` (now widened, it misses the `-0.0` row).

## Lead (a seat, not a cause)

The copy-on-write and merge-on-read UPDATE re-plan the predicate inside a CASE or filter over the rendered text. A
one-element IN list over two columns is not rewritten to `=`, so SIGNED-ZERO-NORMALIZE-1's key and literal seats
never see it. Unmeasured as a cause.

## Pin

`python/repark/tests/sql/test_decimal_double_coercion_1.py` carried the two `z/*/update_in` cells as strict xfails
naming this card; since the build they are passing pins.

## The build (2026-12-01)

Owner's order of 2026-12-01, item 3; the verifier's attack grid was written before the build. Evidence:
[task/wo/signed-zero-update-in-list-1/](../../wo/signed-zero-update-in-list-1/evidence/counts.json) (`evidence/counts.json`,
`evidence/mutants.json`, `evidence/extra-cells.json`, `evidence/pins/`, `evidence/record_pins.py`).

- **Cause, measured.** The lead was half right: a one-element list *is* rewritten to `=` (DataFusion's simplifier
  turns `v IN (w)` into `w = v`), and SIGNED-ZERO-NORMALIZE-1's key seat does wrap the `Filter` above the scan
  (`__repark_normalize_zero__(v) = __repark_normalize_zero__(w)`). But an `IN` list, or `NOT (… NOT IN …)`, is not
  the plain identity form (`plain.rs::is_scalar_comparison`), so the statement goes to the Iceberg fork's
  `TableProvider::delete_from` / `update`, and DataFusion's `extract_dml_filters` hands it every `Filter` conjunct
  **and** every target scan filter. The fork takes filters `Inexact`, so `push_down_filter` had copied the raw
  `w = v` into the scan before the key seat (last in each pass) wrapped the `Filter`; the key seat never touches
  `TableScan.filters`. The provider's predicate was `raw AND wrapped`, and the raw half compares by bits: `-0.0`
  against `0.0` (and a NaN against `-NaN`) never matched. `v = w` and `v <=> w` take the RePark-owned identity
  path (a re-planned `SELECT`), and `SELECT`, `MERGE` and `UPDATE … CASE` never hand scan filters to a provider
  as a predicate, so they were right.
- **The seat.** `crates/repark-core/src/session/df_guards/signed_zero/keys.rs::rewrite_dml`: on a `Dml` `DELETE`
  or `UPDATE`, the key seat runs its comparison rewrite over the filters of every scan of the target (the
  provider's schema, qualified by the scan's name). The raw filter is then the wrapped one, the simplifier
  canonicalises it and the scan keeps one filter where main kept two. Both write modes, every `IN` form, every
  list length and every float type pair go through it; no other plan changes. 48 added product lines (band 100).
  Design note: [signed_zero/map.md](../../../crates/repark-core/src/session/df_guards/signed_zero/map.md).
- **The grid on the head** (4,584 cells, 2,292 per ANSI mode, both modes alike). Per mode: EQUAL 1,834, SILENT 88,
  REFUSED-WHERE-SPARK-ANSWERS 84, ACCEPTED-WHERE-SPARK-REFUSED 121, BOTH-REFUSED 165 (main: 1,610, 312, 84, 121,
  165). 448 cells moved onto Spark (per mode: `UPDATE` 112 and `DELETE` 112, every one this unit's SILENT cells),
  0 moved off, 0 store or answer a value that is neither main's nor Spark's; every other cell answers as main,
  refusals included, and the 64 oracle-quirk cells (32 per mode) store main's rows. The 88 SILENT per mode left are
  `(v, x) IN ((w, y))` (56) and the oracle quirk (32).
- **The Spark-door scoreboard** (all 51 lanes, release-fast packages): main 9,238 EQUAL of 16,645 and the head
  the same; 0 moved on, 0 moved off, 0 changed while still unlike, no flaky cell.
- **Cost** (the grid README's four shapes, `(id BIGINT, v DOUBLE, w DOUBLE)`, 1 % `(-0.0, 0.0)` rows and 10 %
  `v = w`; one exclusive measure hold, six alternating runs per side, each run the median of three fresh tables (five
  reads for the `SELECT`); release-fast packages). Head over main, medians: `UPDATE … WHERE v IN (w)` 1M rows
  copy-on-write 0.969, merge-on-read 0.990; `MERGE … WHEN MATCHED AND t.v IN (s.w)` 100k copy-on-write 1.008,
  merge-on-read 1.021; `SELECT count(*) … WHERE v IN (w)` 10M 1.068. Worst 1.068 against the 1.15 bar. `EXPLAIN`:
  the `UPDATE` scans keep one wrapped filter where main kept the raw `w = v` beside it (the provider evaluates one
  conjunct fewer); the `SELECT` plan is main's, line for line (its 6.8 % is the box's build-layout noise; no rule
  stopped firing); the `MERGE` is RePark's own path, unchanged.
- **The facade** on the head: 49,953 cases, the 4 allow-listed failures only (no new failure; the two
  `z/*/update_in` cells pass).
- **Card lines (left as main's, no code).**
  - `(v, x) IN ((w, y))` (56 SILENT per mode, every statement, `SELECT` included): the struct comparison compares
    its float fields by bits on the read path; outside this seat.
  - The oracle quirk (32 SILENT per mode: `in_neg_zero_lit*` on `part_v`/`part_p`, and `merge_on_*` with a
    source-only `s.w IN (-0.0D)`): Spark 4.1.2 with Iceberg 1.11.0 prunes a zero literal by bits, so Spark's own
    table misses rows its predicate matches. The head keeps main's answer, the predicate's meaning (pinned:
    `DELETE … WHERE v IN (-0.0D)` on a `v`-partitioned table, main and the head `[3]`, Spark `[2, 3]`).
  - The `__common_expr` refusals (64 per mode: `UPDATE`, `DELETE` and `UPDATE … CASE` with `v IN (0.0D)` /
    `v IN (-0.0D)` over `FLOAT`, and `w IN (…D)` over `INT`; "Schema error: No field named `__common_expr_<n>`").
    A different mechanism on the same re-plan: the literal seat's bound pair repeats `CAST(v AS DOUBLE)`, the
    common-subexpression pass pulls it into a projection under the DML's `Filter` (or under the `UPDATE … CASE`
    projection), and `extract_dml_filters` / `extract_update_assignments` hand the provider an expression over a
    column the table does not have. The seat does not reach them. Measured outside the grid
    (`evidence/extra-cells.json`): `DELETE … WHERE v IN (w, x)` and `v BETWEEN w AND x` refuse the same way on
    main and on the head (the key wraps repeat `__repark_normalize_zero__(v)`). A fix (inline the projection in a
    `DELETE`/`UPDATE` input) would turn 8 of the 64 per mode (`FLOAT` `v IN (-0.0D)` on `part_v`, `w IN (-0.0D)`
    on `part_p`) from a refusal into the predicate's meaning where Spark prunes by bits: a refusal becoming a
    value Spark does not store, so it needs a ruling on the oracle quirk first.
    **Status (2026-12-02):** DML-COMMON-EXPR-1 ([its card](cards-2026-11-30/dml-common-expr-1-card-2026-12-02.md))
    removes the cause: the common-subexpression pass no longer runs on a `DELETE` or `UPDATE` plan, so these
    cells answer by the predicate's meaning. The 8 per mode where Spark prunes by bits are that card's `ZERO-PRUNE`
    cells, kept divergence under the owner's Q5 of 2026-12-01.
  - Every `ACCEPTED-WHERE-SPARK-REFUSED` and `BOTH-REFUSED` cell on main (subqueries in `MERGE` conditions,
    `DELETE … IN (0.0D, NaN)`, `IN (SELECT …)` in a projection): unchanged.
- **Pins.** `python/repark/tests/writes/test_signed_zero_update_in_list_1.py`: 44 cases (both ANSI modes),
  every IN-list form above, both orders, `DOUBLE` and `FLOAT`, copy-on-write and merge-on-read, `UPDATE` and
  `DELETE`; the `=` and `SELECT` controls; the oracle-quirk cell. 16 red on main `36d4424df` (every IN-list case).
  The two strict xfails naming this card (`z/cow/update_in`, `z/mor/update_in` in
  `python/repark/tests/sql/test_decimal_double_coercion_1.py`) now pass: Spark 4.1.2 and the head `[3, 101, 102]`,
  main `[1, 3, 102]`, both ANSI modes. Rust: two tests in
  `crates/repark-core/src/session/df_guards/signed_zero/tests.rs` (an `Inexact` provider over a `MemTable`).
  Three mutants (the normalization off on the re-plan, `DELETE` left out, one-element lists only) each turn both
  Rust pins red.

Up: [map.md](map.md).
