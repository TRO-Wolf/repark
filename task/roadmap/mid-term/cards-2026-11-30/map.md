# map — task/roadmap/mid-term/cards-2026-11-30/

Cards filed on 2026-11-30 to 2026-12-06 under the owner's rulings of those days.

## Cards

- [STORE-TIMESTAMP-UTC-1](store-timestamp-utc-1-card-2026-11-30.md) (S1, label-blocking) — **card (2026-11-30), built the same day (seat A):** a `TIMESTAMP` into `DATE`/`STRING` took the UTC value on the doors that build their own store; 2,540 grid cells onto Spark, 0 off; 12 card lines.
- [SQL-FUNC-COLUMN-NAME-1](sql-func-column-name-1-card-2026-11-30.md) (S2) — **card (2026-11-30):** SQL-door function output names carry qualified arguments; CTAS stores them.
- [NTZ-LTZ-WRITE-REFUSAL-1](ntz-ltz-write-refusal-1-card-2026-11-30.md) (S2, not label-blocking) — **card (2026-11-30):** an NTZ-built session refuses a write into a `TIMESTAMP_LTZ` column that Spark stores.
- [NTZ-LITERAL-PAST-2262-1](ntz-literal-past-2262-1-card-2026-11-30.md) (S2, not label-blocking, year 9999 measured) — **card (2026-11-30):** a `TIMESTAMP_NTZ` literal or CAST after 2262-04-11 is refused where Spark accepts it.
- [STORE-TIMESTAMP-NESTED-LEAF-1](store-timestamp-nested-leaf-1-card-2026-12-01.md) (S1, not label-blocking) — **card (2026-12-01):** a `TIMESTAMP` nested in a struct, array or map stores the UTC value into a `DATE`/`STRING` field; 162 cells.
- [FEXPR-LITERAL-ANSI-CONTEXT-1](fexpr-literal-ansi-context-1-card-2026-12-01.md) (not yet rated) — **card (2026-12-01):** `F.expr` plans a literal-only expression with ANSI on whatever the session says; main raises on `1/0` with ANSI off.
- [HELD-FRAME-CACHE-SERVE-1](held-frame-cache-serve-1-card-2026-12-03.md) (S2, after the label) — **card (2026-12-03):** unit 1b's held bare frame refuses where Spark serves its cache; 150 + 8 measured cells, 10 pinned.
- [NTZ-DELETE-ZONE-SHIFT-1](ntz-delete-zone-shift-1-card-2026-12-02.md) (S1, label-blocking) — **card (2026-12-02), merged as #1472, with its correction:** a `DELETE` against a `TIMESTAMP_NTZ` cast matched the wall plus the session zone's offset; 884 grid cells onto Spark, 0 off; the 40 spring-forward gap cells excepted.
- [DML-COMMON-EXPR-1](dml-common-expr-1-card-2026-12-02.md) (S2, not label-blocking) — **card (2026-12-02), built:** `DELETE`/`UPDATE` refused with "No field named `__common_expr_<n>`"; 958 grid cells onto Spark, 0 off; verifier PASS; the 43 per mode and the 19 beyond the grid answer the predicate's meaning (rule C1; owner, 2026-12-02).
- [DML-STRUCT-FIELD-1](dml-struct-field-1-card-2026-12-03.md) (S2, not label-blocking) — **card (2026-12-03), built:** `DELETE`/`UPDATE` over a struct field, nested field or map value refused with "No field named `__datafusion_extracted_<n>`"; 504 grid cells onto Spark, 0 off; absorbs STRUCT-MAP-SUBSCRIPT-DML-1; five card lines.
- [HELD-FRAME-TEST-ADDR-REUSE-1](held-frame-test-addr-reuse-1-card-2026-12-03.md) (test-only, not rated) — **card (2026-12-03), built:** a held-frame cache test compared the address of a fill it had already dropped and failed once when the refill reused it; the test now keeps its fills alive, no product change.
- [DATE-MINUS-DATE-TYPE-1](date-minus-date-type-1-card-2026-12-05.md) (S1, not label-blocking) — **card (2026-12-05):** `DATE` minus `DATE` is typed `BIGINT` (a day count) where Spark types `INTERVAL DAY`; an `UPDATE` into a numeric column stores the count where Spark refuses.
- [INSERT-ARRAY-INTO-STRING-1](insert-array-into-string-1-card-2026-12-05.md) (S1, not label-blocking) — **card (2026-12-05):** an `INSERT` of an array into a `STRING` column stores its text where Spark refuses `CANNOT_SAFELY_CAST`; first seen 2026-09-30 (VO4-PRE-3).
- [COW-UPDATE-UNMATCHED-1](cow-update-unmatched-1-card-2026-12-03.md) (S1, label-blocking) — **card (2026-12-03), fixed by #1485:** a copy-on-write `UPDATE` changed the rows of a rewritten file its `WHERE` did not select when the `SET` type differed from the column's; 58 grid cells onto Spark, 12 refusals now answer as Spark, 0 off; v1.5.8 carries it.
- [NOT-IN-SUBQUERY-DISJUNCT-1](not-in-subquery-disjunct-1-card-2026-12-06.md) (awaiting the owner's rating) — **card (2026-12-06):** `NOT IN (subquery)` under `OR` or `CASE` selects rows Spark does not; a silent wrong read on v1.5.9.
- [SUBQUERY-SOURCE-COLUMN-CASE-1](subquery-source-column-case-1-card-2026-12-06.md) (awaiting the owner's rating) — **card (2026-12-06):** an upper-case column of a subquery's source binds to the `DELETE` target, so other rows are deleted than Spark's.
- [DML-SUBQUERY-ALIAS-SHADOW-1](dml-subquery-alias-shadow-1-card-2026-12-06.md) (S0, owner 2026-12-06) — **card (2026-12-06):** a subquery alias equal to the target's table name, with the target named in full, makes a `DELETE ... WHERE EXISTS` remove every row; on v1.5.8 and v1.5.9. **Fix built (2026-12-06):** `fix/dml-subquery-alias-shadow-1` declines the shadowed rewrite into the G3-E8 refusal; two new divergences found by its step 0 are recorded in the card.

Up: [../map.md](../map.md).
