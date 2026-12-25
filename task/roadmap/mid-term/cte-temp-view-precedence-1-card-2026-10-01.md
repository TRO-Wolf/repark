# CTE-TEMP-VIEW-PRECEDENCE-1 — CTEs must shadow same-named temp views on every write door

**Filed: 2026-10-01 from the overnight owner-items backlog** (source:
`/tmp/oc-worker/direct/wo/overnight-2026-09-29-owner-items.md`, lines 69, 77
and 81; #894 re-verify 2 and 3). **Severity:** wrong results, not yet rated
(owner) — silent wrong data. **Status:** pre-existing on base. **Target:**
mid-term.

## The divergence it records

CTE-versus-temp-view name precedence gives silent wrong data on column-list
INSERT, static-partition OVERWRITE and CTAS. A CTE should shadow a same-named
temp view, as in Spark. (Line 69, verbatim.)

The facade's SQL region walker expands a CTE reference to the temp-view home
(`datafusion.public.<name>` or `spark_catalog.default.<name>`) when a
column-list INSERT precedes WITH (`INSERT INTO t (a,b) WITH x AS (...) SELECT
... FROM x`). This breaks even unshadowed CTEs on that door, and is related to
the CTE-versus-temp-view precedence card. (Line 77, verbatim.)

VT4-2: in a case-insensitive session a quoted CTE name whose case differs from
an unquoted reference (`WITH \`XV\` … FROM xv`) resolves to the temp view.
VT4-3: the `PARTITION (p)` and `PARTITION (p='v')` INSERT INTO doors have the
same facade CTE rewrite as the column-list door. Same on base. (Line 81,
verbatim.)

## Repro, verbatim from the source lines

```sql
INSERT INTO t (a,b) WITH x AS (...) SELECT ... FROM x;
-- RePark: CTE reference expanded to datafusion.public.x / spark_catalog.default.x (wrong)

WITH `XV` AS (...) SELECT ... FROM xv;
-- case-insensitive session; RePark: resolves to the temp view; Spark 4.1.2: the CTE
```

## Cause and suggested fix direction (a suggestion, not a decision)

The facade CTE rewrite fires on the write doors (column-list INSERT,
`PARTITION (p)` / `PARTITION (p='v')` INSERT, static-partition OVERWRITE,
CTAS) without CTE-first precedence. Any fix direction is suggested by the
verifier/orchestrator, not a decision.

## Clauses (draft)

- **C-001** A CTE shadows a same-named temp view on all five doors.
- **C-002** Unshadowed CTEs survive the column-list door unexpanded.
- **C-003** VT4-2 and VT4-3 pinned; one card, closed together.

## Pointers

- Up: [map.md](map.md)

## Appended 2026-11-13: a Spark-door CTAS whose query is a CTE fails

Source: NATIVE-CTAS-ICEBERG-REFUSE-1 (PR #1317) verifiers 1 and 2 (findings F6 and F2) and the delta verifier
(check 3), 2026-11-13.

- `CREATE TABLE ice.ns.t AS WITH x AS (…) SELECT id FROM x` through `spark.sql` fails with
  `table 'spark_catalog.default.x' not found`, and the table is absent afterwards. Spark 4.1.2 stores `(2),(3)`.
- The error names the temp-view home (`spark_catalog.default.<cte>`), as line 77 records for the column-list door;
  the verifiers place it in this card's family. Here it is loud, not silent.
- Builds: #1317's head `ed9f678c` and its base, main `a3f8c7d9`, identical; the same on the delta head `dbd86fd6`.
- The native workaround (`CREATE TABLE` with columns, then `INSERT … WITH x AS (…) SELECT id FROM x`) stores `2, 3`.
- Filed 2026-11-13, not dispatched; this card's severity stays unrated.

## Appended 2026-12-25: measured again, with the forms that work

Source: the orchestrator's measurement for
[TEMP-VIEW-LIMIT-LOST-1](cards-2026-12-25/temp-view-limit-lost-1-card-2026-12-25.md), on the 1.5.13 from PyPI and on
the hosted wheel of #1718 at `0a23de677`, against Spark 4.1.2 with the Iceberg 1.11.0 runtime, live. Thirteen
statements; Spark answers all thirteen, and both RePark builds answer alike.

- Still failing with `table 'spark_catalog.default.q' not found`, six of six: `CREATE TABLE a USING iceberg AS WITH
  q AS (…) SELECT * FROM q` with a literal CTE, with a CTE over a table and with an `ORDER BY` after it; the same
  without `USING`; with two CTEs; and `CREATE OR REPLACE TABLE … AS WITH …`.
- Still refused as not implemented: `WITH q AS (…) INSERT INTO sink SELECT * FROM q` (the over-refusal that
  [FACADE-OVER-REFUSALS-1](facade-over-refusals-1-card-2026-11-05.md) lists).
- Spark's rows: the query of the CTAS in parentheses (`CREATE TABLE a USING iceberg AS (WITH q AS (…) SELECT * FROM
  q)`); the CTE inside a subquery; `INSERT INTO sink WITH q AS (…) SELECT …`; `INSERT OVERWRITE sink WITH …`; a
  temporary view over a CTE; the plain `WITH … SELECT`.
- Until it is repaired: put the query of the `CREATE TABLE … AS` in parentheses.
