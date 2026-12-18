# v1.5.12 release notes (2026-12-18)

On 2026-12-17 two families of statements were found that answer, and store, rows unlike Spark's with no error, on
v1.5.11 and earlier releases. The owner rated both S0. This release carries their fixes. It is cut on the owner's
word of 2026-12-18, "Yes to all"; one of the recommendations was to release 1.5.12 from main once #1620 was merged,
without waiting for the containment unit.

**Seven more S0 defects are not fixed in v1.5.12.** They still answer or store rows unlike Spark's, with no error.
Their fix or refusal is the containment unit CONT1, which follows this release
([Not fixed in this release](#not-fixed-in-this-release-known)).

This file lists every change on `main` after the `v1.5.11` tag (`369d45a39`), 34 commits:
- the three safety units and the three other fixes below;
- 18 units of RePark's own query engine;
- two CI changes, two AWS test changes and six records changes.

## Safety fixes

- **#1618, [EXISTS-OVER-AGGREGATE-1](cards-2026-12-18/exists-over-aggregate-1-card-2026-12-18.md) (S0).** A
  correlated `[NOT] EXISTS` or `IN` over an aggregate with no GROUP BY lost Spark's one row over no input.
  `SELECT k FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k)` returned only the matched rows where
  Spark returns every row. DELETE, MERGE, INSERT, INSERT OVERWRITE, `CREATE TABLE AS SELECT` and the DataFrame
  writers stored or removed those rows. A DELETE with `EXISTS` is now allowed only when its subquery projects
  literals, columns or `*`. One rule ahead of DataFusion's decorrelation gives Spark's answer where that was
  measured and refuses every other shape of the family. Both MERGE doors refuse the family inside a condition
  before any write.
- **#1619, [GROUP-BY-MODIFIER-DROP-1](cards-2026-12-18/group-by-modifier-drop-1-card-2026-12-18.md) (S0).**
  `GROUP BY a, b WITH ROLLUP` and `WITH CUBE` lost their modifier and ran a plain GROUP BY, so the subtotal and
  total rows were missing from reads and from every write through them. The statement is now rewritten to
  `ROLLUP ((a), (b))` or `CUBE ((a), (b))` at every query depth and at five seats: SQL text, the native door, view
  bodies, expression strings and self-contained `F.expr` strings. Every other modifier shape is refused before
  planning.
- **#1620, exact answers for positions and integer-literal keys in grouping sets, and DataFrame grouping-set key
  names ([DATAFRAME-GROUPING-SET-KEY-NAME-1](cards-2026-12-18/dataframe-grouping-set-key-name-1-card-2026-12-18.md),
  S1).** A position as a grouping key (`GROUP BY 1 WITH ROLLUP`, `ROLLUP (1)`, `CUBE (1)`, `GROUPING SETS ((1))`)
  now groups by its select item, reading `spark.sql.groupByOrdinal`. A key that holds an integer literal
  (`ROLLUP (k % 2)`) now plans. The DataFrame methods `rollup`, `cube` and `groupingSets` name their keys as the
  frame's `select` names the same Column, so `saveAsTable` stores Spark's column names.

## Other fixes since v1.5.11

- **#1449, DATE-STRING-PARSE-1 (S1):** a string becomes a DATE by Spark's rule, not by reading it as a timestamp
  and taking the UTC date.
- **#1447, NTZ-LTZ-WIDENING-1 (S1):** `date_trunc` over `timestamp_ntz` returns `timestamp`, truncated on the
  session zone's calendar.
- **#1593, RETAIN1 (card REF-RETENTION-DROPPED-ON-APPEND-1, S2):** a write keeps the retention values of the
  branch it moves.

## New refusals where Spark answers

A statement that answered on v1.5.11, wrongly, may now be refused. The owner accepted these refusals on
2026-12-17 for the safety release. None counts as parity.

- From #1618:
  - the count-form DELETE on a merge-on-read table;
  - a DELETE whose aggregate test does not read the target row;
  - `EXISTS` or `IN` with HAVING;
  - `IN` over a DISTINCT aggregate;
  - `EXISTS` or `IN` over a ROLLUP, CUBE or GROUPING SETS aggregate that reads the outer row outside the
    aggregate.
- From #1619: the Hive form `GROUP BY a, b GROUPING SETS (...)`, and every other modifier shape it does not
  rewrite.
- Still refused after #1620:
  - a position at or after a star;
  - a position over an integer-literal item;
  - positions in `F.expr`;
  - `grouping_id` and `grouping` over a literal key;
  - `CREATE TABLE AS SELECT` over a statement with a position key (INSERT, INSERT OVERWRITE and a MERGE source
    take it);
  - `ROLLUP (k % 3000000000)`, a concat key and the `DIV` keyword in a key;
  - DataFrame: `df.rollup(F.lit(1))`, a `.cast("string")` key, and `col("v")["k"]` under `rollup` and `cube`.

## Not fixed in this release, known

Seven defects rated S0 on 2026-12-18 still answer or store rows unlike Spark's in v1.5.12. CONT1 fixes or refuses
them:

- [TABLESAMPLE-DROP-1](cards-2026-12-18/tablesample-drop-1-card-2026-12-18.md): `TABLESAMPLE (n PERCENT)` or
  `(n ROWS)` is dropped in silence, so `SELECT count(*) FROM t TABLESAMPLE (1 ROWS)` counts every row, and an
  `INSERT` or `CREATE TABLE AS SELECT` through it stores every row.
- [SUBQUERY-SOURCE-COLUMN-CASE-1](cards-2026-11-30/subquery-source-column-case-1-card-2026-12-06.md): an upper-case
  column of a subquery's source (`WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)`) binds to the outer table's `k`. A
  read, an `INSERT ... SELECT` or a DELETE then selects other rows than Spark.
- [DML-NESTED-TARGET-PATH-CAPTURE-1](cards-2026-11-30/dml-nested-target-path-capture-1-card-2026-12-06.md): a
  nested column of the target named in full (`ns.t.st.x`) inside an `EXISTS` subquery is captured by the
  subquery's alias. The DELETE empties the table.
- [DML-CORRELATED-NOT-IN-NULL-KEY-1](cards-2026-11-30/dml-correlated-not-in-null-key-1-card-2026-12-06.md): a
  correlated `k NOT IN (SELECT ... WHERE q.k = t.k ...)` keeps the row whose key is NULL, where Spark deletes it.
  SELECT and `INSERT ... SELECT` drop the row that Spark keeps.
- [DML-ALIASED-TARGET-FULL-NAME-1](cards-2026-11-30/dml-aliased-target-full-name-1-card-2026-12-06.md):
  `DELETE FROM ns.t AS a WHERE ns.t.k > 1`, and the UPDATE forms, commit where Spark refuses the full name of an
  aliased target.
- [NOT-IN-SUBQUERY-DISJUNCT-1](cards-2026-11-30/not-in-subquery-disjunct-1-card-2026-12-06.md): `NOT IN (subquery)`
  under `OR` or as a `CASE WHEN` condition selects rows Spark does not. `CREATE TABLE AS SELECT`, `INSERT ...
  SELECT` and a MERGE source store them.
- [STORE-TIMESTAMP-NESTED-LEAF-1](cards-2026-11-30/store-timestamp-nested-leaf-1-card-2026-12-01.md): a TIMESTAMP
  nested in a struct, array or map and written into a DATE or STRING field stores the UTC value where Spark stores
  the session-zone value.

Known limits of lower rating that this release's work touched:

- [ORDER-BY-GROUPING-SET-ACCEPT-1](cards-2026-12-18/order-by-grouping-set-accept-1-card-2026-12-18.md) (S3): an
  ORDER BY over a grouping set that names a grouping column which is not an output column answers where Spark
  refuses. #1620 widened its reach to the keys it no longer refuses.
- [DATAFRAME-GROUPINGSETS-SIGNATURE-1](cards-2026-12-18/dataframe-groupingsets-signature-1-card-2026-12-18.md) (S2):
  `df.groupingSets` takes RePark's own call form, not Spark's `groupingSets([[...], ...], *cols)`.
- [SQL-FUNC-COLUMN-NAME-1](cards-2026-11-30/sql-func-column-name-1-card-2026-11-30.md) (S2): on the SQL door a
  function's or an operator's output column (`k % 2`) is named unlike Spark, and a `CREATE TABLE AS SELECT` stores
  that name.

The other cards filed from the 2026-12-17 measure are listed in [cards-2026-12-18/map.md](cards-2026-12-18/map.md).

## The own query engine

- **The wheel now contains crates of the own query engine.** `cargo tree -p repark-python` lists 27 workspace
  crates, against nine in v1.5.11. The 18 new ones are `repark-analyzer`, `repark-bridge-datafusion`,
  `repark-conf`, `repark-connector-api`, `repark-error`, `repark-fn-aggregate`, `repark-fn-cast`,
  `repark-fn-datetime`, `repark-fn-nested`, `repark-fn-numeric`, `repark-fn-semi`, `repark-fn-string`,
  `repark-function-api`, `repark-parser-spark`, `repark-plan-logical`, `repark-plan-spec`,
  `repark-semantics-spark` and `repark-types`. They reach the wheel through `repark-spark`, which runs the shadow
  (B1b-1, #1594).
- **The shadow is off by default.** The setting `spark.repark.engine.shadow` (or the environment variable
  `REPARK_ENGINE_SHADOW`) defaults to `off`; it accepts `bind`, and refuses `rows`. With `bind` and a directory
  in `spark.repark.engine.shadow.dir`, each statement is bound and bridged beside today's route, and the result is
  written to that directory.
- **A user's answer always comes from today's route**, with the shadow on or off.

## Dependencies

Besides the workspace's own crates, `git diff v1.5.11..HEAD -- Cargo.lock` shows one change: #1593 moved the
owned iceberg-rust fork's git revision. No third-party package is added, removed or moved to another version.

| Packages | v1.5.11 | v1.5.12 | Pull request |
|---|---|---|---|
| `iceberg`, `iceberg-catalog-glue`, `iceberg-catalog-s3tables`, `iceberg-datafusion`, `iceberg-sketches`, `iceberg-storage-opendal` (0.9.1, the fork) | rev `4388b8b9` | rev `bc7f07c8` | #1593 |

The workspace's own entries also gained dependency edges: `datafusion` under `repark-bridge-datafusion`, and the
engine crates under `repark-spark`. `uv.lock` is unchanged.

## Qualification

The [record](v1-5-12-qualification-record.md) holds the four measurements on the release candidate:

| Measurement | Result | Compared with v1.5.11 |
|---|---|---|
| Facade suite | 51,931 cases; only the 4 allow-listed failures | |
| Workload replay | 2,022 of 2,510 cells equal to Spark | unchanged |
| Spark-door scoreboard | 9,408 of 16,645 cells equal (56.5 %) | 9,238; 170 cells moved onto Spark, 0 off |
| Iceberg parity matrix | EQUAL 704 of 842; 704 of the 710 cells Spark answers | unchanged; 0 cells moved |

No cell left EQUAL in any measurement.

Up: [map.md](map.md).
