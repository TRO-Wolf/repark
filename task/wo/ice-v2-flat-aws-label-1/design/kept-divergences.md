# ICE-V2-FLAT-AWS-LABEL-1 — kept divergences the label text names

The owner's ruling of 2026-11-18 (about 20:05 UTC, decision I) says "The label text names `sum`'s kept divergence" ([rulings](rulings-2026-11-18.md), section 8). The draft label text, [label-text.md](label-text.md), points here and does not copy these entries.

## `sum`: the exact total past 38 digits (SUM-EXACT-TOTAL-DIVERGENCE-1)

- **Divergence:** where Spark's running total passes 38 digits and comes back, Spark raises or answers NULL and RePark answers the exact total, ANSI-on Iceberg writes Spark refuses among them.
- **Condition class:** a non-window total past 38 digits raises `ARITHMETIC_OVERFLOW` where Spark raises `NUMERIC_VALUE_OUT_OF_RANGE` after a merge (23 cells, ANSI on).
- **Card:** [SUM-EXACT-TOTAL-DIVERGENCE-1](../../../roadmap/mid-term/cards-2026-11-19/sum-exact-total-divergence-1-card-2026-11-19.md), a kept divergence, owner-accepted by decision I.
- **Registry:** the SUM-DEC-I128WRAP-1 entry of the [parity registry](../../../../docs/spark-sql-iceberg-parity.md), which carries the #1360 fix (merged as `77faf69e`).
- **Ruling:** [rulings-2026-11-18.md](rulings-2026-11-18.md), section 8 (the owner's words "Go with Fable's recommendations on all seven, re-run 1362").

## Outside the label: `PREPARE` on the Spark door (SPARK-DOOR-PREPARE-1)

The label text names `PREPARE` as outside the label until the card refuses it. Unit 1's measurement and Fable's reply of 2026-11-19 (§6.3) show that RePark accepts `PREPARE` where Spark refuses it outright (`PARSE_SYNTAX_ERROR`), and ruling 2, item 8 refuses it on the Spark door as Spark does. The card is [SPARK-DOOR-PREPARE-1](../../../roadmap/mid-term/cards-2026-11-19/spark-door-prepare-1-card-2026-11-19.md), S3, not label-blocking.

## The held path read (ICE-HELD-PATH-READ-1)

- **Divergence:** a read by table location is a static provider, so a held frame does not see a same-session write.
- **Condition class:** 27 cells per build and mode, of which 4 store old rows; silent, S2, not on the label-blocking list.
- **Card:** [ICE-HELD-PATH-READ-1](../../../roadmap/mid-term/cards-2026-11-19/ice-held-path-read-1-card-2026-11-20.md), filed 2026-11-20, not dispatched.
- **Ruling:** [rulings-2026-11-20-am.md](rulings-2026-11-20-am.md), Q4 (b): the label's kept-divergences file names this path read before the label is declared.

## The cached table and a fresh read (FRESH-READ-WHILE-TABLE-CACHED-1)

- **Divergence:** while a table is cached, Spark answers every read of it in the session from the cache until `REFRESH TABLE` or a same-session write. RePark's SQL reads answer the committed state, so a job that mixes a cached table with fresh reads is not repeatable.
- **Condition class:** a table cached in the session, another writer's commit, then a fresh SQL read. Both engines answer a committed state; RePark's is newer.
- **Card:** [FRESH-READ-WHILE-TABLE-CACHED-1](../../../roadmap/mid-term/cards-2026-11-21/fresh-read-while-table-cached-1-card-2026-11-22.md), S3.
- **Ruling:** the owner, 2026-11-22, recorded on the card ("Rating: S3, a kept divergence, ruled by the owner 2026-11-22"). No rulings file in this directory holds that day.

## The as-of join's three edges (ASOF-JOIN-1)

- **Divergence:** the owner accepted three kept divergences: "at the integer bounds with ANSI off, RePark returns the nearest row; a STRING as-of column is refused in both modes; for equal infinities, RePark picks the equal row."
- **Condition class:** an as-of join at those three edges. ANSI off is outside the label in any case.
- **Card:** [ASOF-JOIN-1](../../../roadmap/mid-term/cards-2026-11-19/asof-join-1-card-2026-11-20.md), S3, after the label.
- **Ruling:** [rulings-2026-11-21.md](rulings-2026-11-21.md), sections 1 (decision 6) and 5.

## The zero pruning on an Iceberg file of one signed zero

- **Divergence:** the owner, 2026-12-01, about 20:40Z, Q5, verbatim: "The zero pruning is a kept divergence. Add it to kept-divergences.md with Fable's cells: on an Iceberg file holding only one signed zero, Spark returns nothing for =, IN, <= or >= against the other zero, and for w = 0 against a file holding only -0.0. DELETE and UPDATE with those predicates change nothing on Spark. RePark follows the predicate's meaning, on reads and writes."
- **Condition class:** a predicate `=`, `IN`, `<=` or `>=` against `0.0` or `-0.0`, on a FLOAT or DOUBLE column, over an Iceberg file whose values for that column are only the other signed zero. Reads, `DELETE` and `UPDATE`.
- **Card:** [SIGNED-ZERO-UPDATE-IN-LIST-1](../../../roadmap/mid-term/signed-zero-update-in-list-1-card-2026-11-15.md), its card line "The oracle quirk" (merged as #1465). The owner's Q3 asked #1465's verifier to confirm the zero-pruning cells are unchanged from main.
- **Ruling:** [rulings-2026-12-01.md](rulings-2026-12-01.md), section 5, Q5.

## `DELETE` that Spark's copy-on-write path refuses with Iceberg's `_common_expr` defect

- **Divergence:** Spark 4.1.2 with Iceberg 1.11.0 refuses a copy-on-write `DELETE` whose predicate holds `BETWEEN` or `NOT BETWEEN` over a function or arithmetic (`ValidationException: Cannot find field '_common_expr_1'`, or `INTERNAL_ERROR_ATTRIBUTE_NOT_FOUND`); RePark deletes the predicate's rows, the rows Spark deletes on the merge-on-read twin.
- **Condition class:** a copy-on-write `DELETE` whose predicate holds `BETWEEN` or `NOT BETWEEN` over a function or arithmetic. Cells: 35 per ANSI mode in the grid and 19 per mode beyond it.
- **Card:** [DML-COMMON-EXPR-1](../../../roadmap/mid-term/cards-2026-11-30/dml-common-expr-1-card-2026-12-02.md).
- **Ruling:** the owner's rule C1 applied on 2026-12-02 at 20:24Z to the 35, and the owner, 2026-12-02 about 23:49Z, "treat the 19 like the 35" ([rulings-2026-12-03.md](rulings-2026-12-03.md)).

## The object-identity cache (the 2026-11-20 finding F5)

- **Divergence:** RePark's cache is keyed by object identity, where Spark's matches by plan. A twin plan, and a bare reader cache read by another frame or session, do not share the cached rows; a child built before materialisation keeps the uncached lineage.
- **Condition class:** 10 cells for a twin plan or a bare reader cache read through a new frame or another session, and 2 for a child built before materialisation ([sketch.md](../../temp-view-cache-lazy-parse-1/sketch.md), F5 and Q5).
- **Card:** none on main. The 2026-11-20 ruling adopted (a) "for the card and registry row"; neither is on main, and the named residual is recorded in the sketch's Q5.
- **Ruling:** [rulings-2026-11-20-am.md](rulings-2026-11-20-am.md), section 2, Q5: "F5, the object-identity cache: adopted (a) for the card and registry row, as a named residual at S3. The label line is the owner's."
- **Rating:** S3, a kept divergence (the owner, carried from 2026-12-02 11:05Z; [rulings-2026-12-03.md](rulings-2026-12-03.md)).
