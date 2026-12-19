# v1.5.13 release notes (2026-12-18)

v1.5.12 named seven defects rated S0 that it did not fix: statements that answer, or store, rows unlike Spark's
with no error. This release carries their containment, unit CONT1 (#1625). It is cut on the owner's word of
2026-12-18: prepare 1.5.13 once the containment unit is on main.

**Six more defects rated S0 are not fixed in v1.5.13.** They still answer or store rows unlike Spark's, with no
error:
- IN-LIST-SCALAR-SUBQUERY-ROWS-1;
- GROUPING-SET-EQUAL-KEYS-1;
- GROUPING-SET-ALIAS-KEY-1;
- GROUPING-ID-CUBE-ROLLUP-ORDER-1;
- NATIVE-DML-ALIASED-TARGET-PARTIAL-NAME-1;
- JOIN-ALIAS-NESTED-PATH-CAPTURE-1.

Their containment is the next unit, CONT2. Each is described under
[Not fixed in this release](#not-fixed-in-this-release-known).

This file lists every change on `main` after the `v1.5.12` tag (`f740dd81d`), 3 commits:
- the containment unit CONT1 (#1625);
- two records changes (#1624, #1626).

## Safety fixes: the seven families of #1625

Four families are corrected to Spark's answer where that was measured exact; the other shapes of those families,
and three whole families, are refused before planning. **A refused write changes nothing:** the table keeps its
rows, its current snapshot and its metadata location, and a refused `CREATE TABLE AS SELECT` leaves no table.

- **[TABLESAMPLE-DROP-1](cards-2026-12-18/tablesample-drop-1-card-2026-12-18.md): refused.** `TABLESAMPLE` was
  dropped in silence, so `SELECT count(*) FROM t TABLESAMPLE (1 ROWS)` counted every row and a write through it
  stored every row. Every `TABLESAMPLE` is now refused at each place a statement or an expression string enters
  planning, on both doors. `DataFrame.sample` is unchanged.
- **[SUBQUERY-SOURCE-COLUMN-CASE-1](cards-2026-11-30/subquery-source-column-case-1-card-2026-12-06.md): corrected,
  some shapes refused.** An upper-case column of a subquery's source (`WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)`)
  bound to the outer table's `k`. Spark-door reads, INSERT, INSERT OVERWRITE, `CREATE TABLE AS SELECT` and MERGE
  sources now give Spark's rows. The shape in a DELETE, on the native door and in a case-sensitive MERGE source is
  refused.
- **[DML-NESTED-TARGET-PATH-CAPTURE-1](cards-2026-11-30/dml-nested-target-path-capture-1-card-2026-12-06.md):
  refused.** A nested column named in full (`ns.t.st.x`) inside a subquery was captured by the subquery's alias, and
  the DELETE emptied the table. The name is now refused before planning inside a subquery, a derived table and a
  CTE, on both doors and for every write kind. The same capture by a join alias outside a subquery is open
  (JOIN-ALIAS-NESTED-PATH-CAPTURE-1, below).
- **[DML-CORRELATED-NOT-IN-NULL-KEY-1](cards-2026-11-30/dml-correlated-not-in-null-key-1-card-2026-12-06.md):
  corrected, other shapes refused.** A correlated `k NOT IN (SELECT ... WHERE q.k = t.k ...)` kept the row whose key
  is NULL where Spark deletes it. A deterministic integer, decimal or string key over a plain subquery now gives
  Spark's rows; every other correlated `NOT IN` is refused before anything is written.
- **[DML-ALIASED-TARGET-FULL-NAME-1](cards-2026-11-30/dml-aliased-target-full-name-1-card-2026-12-06.md):
  corrected to Spark's error.** `DELETE FROM ns.t AS a WHERE ns.t.k > 1`, and the UPDATE forms, committed where
  Spark refuses. They now raise Spark's own `UNRESOLVED_COLUMN`: on the Spark door for every spelling, on the
  native door for the full name.
- **[NOT-IN-SUBQUERY-DISJUNCT-1](cards-2026-11-30/not-in-subquery-disjunct-1-card-2026-12-06.md): refused.**
  `NOT IN (subquery)` under `OR` or as a `CASE WHEN` condition selected rows Spark does not. It is now refused
  anywhere but a whole top-level condition, unless both sides are NOT NULL table columns, where the answer equals
  Spark's.
- **[STORE-TIMESTAMP-NESTED-LEAF-1](cards-2026-11-30/store-timestamp-nested-leaf-1-card-2026-12-01.md): fixed.** A
  TIMESTAMP nested in a struct, an array or a map, written into a DATE or STRING field, stored the UTC value. It now
  stores Spark's session-zone value on every write kind measured.

The unit's suite of 242 statements, measured against Spark under both ANSI settings on copy-on-write and
merge-on-read tables, holds 106 statements unlike Spark on v1.5.12's product and none on this release.

## New refusals where Spark answers

A statement that answered on v1.5.12, sometimes correctly, may now be refused. None counts as parity.

- every `TABLESAMPLE`, including `(100 PERCENT)`;
- a correlated `NOT IN` outside the exact shape: a DOUBLE or DATE key, a tuple key, a key that is a subquery, or a
  subquery with DISTINCT, GROUP BY or a join;
- `NOT IN (subquery)` anywhere but a whole top-level condition when either side is nullable;
- the upper-case column shape of SUBQUERY-SOURCE-COLUMN-CASE-1 in a DELETE, on the native door and in a
  case-sensitive MERGE source;
- a nested column named in full inside a subquery whose relation name it repeats.

## Not fixed in this release, known

Six defects rated S0 on 2026-12-18 still answer or store rows unlike Spark's in v1.5.13. The next containment unit,
CONT2, fixes or refuses them:

- [IN-LIST-SCALAR-SUBQUERY-ROWS-1](cards-2026-12-18/in-list-scalar-subquery-rows-1-card-2026-12-18.md):
  `x NOT IN ((SELECT y FROM u))` with a subquery of two rows answers, and writes through it commit, where Spark
  raises `SCALAR_SUBQUERY_TOO_MANY_ROWS`.
- [GROUPING-SET-EQUAL-KEYS-1](cards-2026-12-18/grouping-set-equal-keys-1-card-2026-12-18.md): two spellings of one
  key in a grouping set (`GROUPING SETS ((nvl(k, 0)), (v), (coalesce(k, 0)))`) are kept apart, so the rows differ
  from Spark's.
- [GROUPING-SET-ALIAS-KEY-1](cards-2026-12-18/grouping-set-alias-key-1-card-2026-12-18.md): a select alias used as a
  grouping-set key beside the column it names (`SELECT k AS a ... GROUPING SETS ((k), (v), (a))`) resolves to that
  column, so `grouping_id` and the rows differ.
- [GROUPING-ID-CUBE-ROLLUP-ORDER-1](cards-2026-12-18/grouping-id-cube-rollup-order-1-card-2026-12-18.md):
  `GROUP BY CUBE (k), ROLLUP (v)` numbers `grouping_id` unlike Spark, so a filter or a write on it gets other rows.
- [NATIVE-DML-ALIASED-TARGET-PARTIAL-NAME-1](cards-2026-12-18/native-dml-aliased-target-partial-name-1-card-2026-12-18.md):
  on the native door, `DELETE FROM ns.t AS a WHERE t.k > 1` commits where Spark raises `UNRESOLVED_COLUMN`. #1625
  refuses the full name on the native door; the part-name form still commits there.
- [JOIN-ALIAS-NESTED-PATH-CAPTURE-1](cards-2026-12-18/join-alias-nested-path-capture-1-card-2026-12-18.md): in
  `SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x`, the struct path `t.a.x` binds to the join alias `a`, so the
  statement returns and `INSERT ... SELECT` stores wrong rows.

Known limits of lower rating:

- [USING-SIDE-KEY-DESIGN-1](using-side-key-design-1-card-2026-10-08.md) (S1): a RIGHT or FULL join with USING reads
  the key from one side.
- [ORDER-BY-GROUPING-SET-ACCEPT-1](cards-2026-12-18/order-by-grouping-set-accept-1-card-2026-12-18.md) (S3): an
  ORDER BY over a grouping set that names a grouping column which is not an output column answers where Spark
  refuses.
- [DATAFRAME-GROUPINGSETS-SIGNATURE-1](cards-2026-12-18/dataframe-groupingsets-signature-1-card-2026-12-18.md) (S2):
  `df.groupingSets` takes RePark's own call form, not Spark's `groupingSets([[...], ...], *cols)`.
- [SQL-FUNC-COLUMN-NAME-1](cards-2026-11-30/sql-func-column-name-1-card-2026-11-30.md) (S2): on the SQL door a
  function's or an operator's output column (`k % 2`) is named unlike Spark, and a `CREATE TABLE AS SELECT` stores
  that name.
- The Hive form `GROUP BY a, b GROUPING SETS (...)` is still refused.

The other cards filed on 2026-12-18 are listed in [cards-2026-12-18/map.md](cards-2026-12-18/map.md).

## The own query engine

No crate of the own query engine changed after v1.5.12: `git log v1.5.12..HEAD` touches only `repark-core`,
`repark-iceberg` and `repark-spark`, and in `repark-spark` the only file under the shadow is one bridge test
fixture. The shadow is off by default, as in v1.5.12. **A user's answer always comes from today's route**, with the
shadow on or off.

## Dependencies

Besides the workspace's own crates, `git diff v1.5.12..HEAD -- Cargo.lock` shows nothing: no package is added,
removed or moved to another version. The release commit changes only the 30 workspace members' `version` lines.
`uv.lock` is unchanged.

## Qualification

The [record](v1-5-13-qualification-record.md) holds the four measurements on the release candidate:

| Measurement | Result | Compared with v1.5.12 |
|---|---|---|
| Facade suite | 52,445 cases; only the 4 allow-listed failures | 51,931 cases, the same 4 |
| Workload replay | 2,022 of 2,510 cells equal to Spark | unchanged; 0 cells moved |
| Spark-door scoreboard | 9,408 of 16,645 cells equal (56.5 %) | unchanged; 0 onto Spark, 0 off |
| Iceberg parity matrix | EQUAL 704 of 842; 704 of the 710 cells Spark answers | unchanged; 0 cells moved |

No cell left EQUAL in any measurement. The three standing corpora hold almost none of the seven shapes; the
unit's own suite is the measure of what changed.

Up: [map.md](map.md).
