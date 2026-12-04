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

## Typed literals and non-Spark syntax on the Spark door (G9-007, G9-008)

- **Divergence:** the Spark door accepts syntax Spark's parser rejects: typed literals such as `DECIMAL '1.25'` and `INT '5'`, `UNION ALL BY NAME`, and `QUALIFY`; the statement stores what the literal or clause means.
- **Condition class:** typed `NUMERIC`, `DECIMAL`, `INT`, `BIGINT`, `DOUBLE`, `FLOAT`, `BOOLEAN` or `VARCHAR` literals in Spark-door SQL writes (14 cells), and `UNION ALL BY NAME` or `QUALIFY` in a `SELECT` or a CTAS (3 cells), in the G9 audit.
- **Card:** to be filed. One card refuses them on the Spark door as Spark does.
- **Ruling:** the owner's proxy, Q6 override, 2026-12-03 about 20:48Z ([rulings-2026-12-03.md](rulings-2026-12-03.md), section 7). The precedent is SPARK-DOOR-PREPARE-1, S3.
- **Rating:** S3.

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

## KNOWN-EMPTY-DML with FEWER-COMMIT on Glue (ruling D of 2026-11-08)

- **Divergence:** both engines answer the same empty result for a `NOT IN` predicate with a NULL item (`i NOT IN (1, NULL)`); the commit count differs (label FEWER-COMMIT).
- **Condition class:** a `NOT IN` predicate with a NULL item in an `UPDATE`, a CTAS or a `MERGE` on Glue: 10 cells of G6 (Glue run 47155665106).
- **Card:** none. The record is the envelope matrix's finding for the shape ([findings.md](../../write-path-envelope-matrix-1/evidence/findings.md)).
- **Ruling:** ruling D of 2026-11-08, as cited in [g6-design.md](g6-design.md), the p04 row.
- **Rating:** S3.

## DECLARED-STAGE-CREATE on S3 Tables (S3T-STAGE-CREATE-ORACLE-1)

- **Divergence:** on S3 Tables, Spark refuses `createOrReplace` with a stage-create error (HTTP 400, `Stage-create is currently not supported`); RePark creates the table and reads back the rows Spark's reference answers.
- **Condition class:** the `column-api` `create-or-replace` seat on v2 copy-on-write, on S3 Tables only: 27 cells of G6 (S3 Tables run 47151755660), all except p08.
- **Card:** [S3T-STAGE-CREATE-ORACLE-1](../../../roadmap/mid-term/s3t-stage-create-oracle-1-card-2026-11-13.md).
- **Ruling:** the owner, 2026-11-13, [rulings-2026-11-13.md](rulings-2026-11-13.md), section 4.
- **Rating:** S3.

## `mergeInto` binds the implicit `target.` and `source.` qualifiers (G9-009)

- **Divergence:** `mergeInto` binds the implicit `target.` and `source.` qualifiers where Spark raises `UNRESOLVED_COLUMN`; the rows merged are the rows the condition means.
- **Condition class:** a `DataFrame.mergeInto` condition that names the implicit `target.` or `source.` qualifier, copy-on-write and merge-on-read: 2 cells in the G9 audit.
- **Card:** none; the registry entry carries it.
- **Registry:** EX-DF-9 of the [parity registry](../../../../docs/spark-sql-iceberg-parity.md): the `target.` and `source.` qualifiers still resolve where Spark raises.
- **Ruling:** the owner's Fable proxy, Q4, 2026-12-03 about 20:48Z ([rulings-2026-12-03.md](rulings-2026-12-03.md), section 7).
- **Rating:** S3.

## `sum(BIGINT)` transient overflow with ANSI on (G9-019)

- **Divergence:** a `sum` over `BIGINT` with ANSI on whose running total passes the 64-bit range and comes back to a total that fits: Spark raises `ARITHMETIC_OVERFLOW`; RePark answers the exact total (`[9223372036854775807, 10, -20]` gives `9223372036854775797`).
- **Condition class:** 61 transient cells with ANSI on, 6 of them Iceberg: CTAS 2, `INSERT … SELECT` 2, read 2.
- **Card:** the card lines of [SUM-BIGINT-ANSI-OVERFLOW-1](../../../roadmap/mid-term/consult-2026-11-17/sum-bigint-ansi-overflow-1-card-2026-11-17.md) (lines 50 to 56); merged with #1463 under "Merge 1463", which did not rate them.
- **Ruling:** the owner's decision I of 2026-11-18 (SUM-EXACT-TOTAL-DIVERGENCE-1, the section above in this file), and the Fable proxy's Q5, 2026-12-03 about 20:48Z ([rulings-2026-12-03.md](rulings-2026-12-03.md), section 7).
- **Rating:** S3.
