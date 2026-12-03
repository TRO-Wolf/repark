# ICE-V2-FLAT-AWS-LABEL-1 — the label text (DRAFT)

**Status: DRAFT, not declared.** Written on main `f2b95813f` for the owner to read. It rates nothing. No gate is marked met here that the records do not mark met. The open label blockers are listed in [STATUS.md](../../../../STATUS.md), section "Now".

Each line below cites the card and the ruling that carry it. Paths are relative to this file.

## 1. What the label covers

The owner, 2026-12-01, about 13:45Z, item A1, verbatim ([rulings-2026-12-01.md](rulings-2026-12-01.md), section 3):

> 1. The label. The 2026-11-22 ruling is the label: the Iceberg path plus
>    the functions, casts and writes my jobs use. Everything else is named
>    not covered.

The 2026-11-22 ruling itself has no record in the tree. The 13:45Z item A1 is the record that quotes it.

The scope lines the rulings fixed:

- **Table format:** Iceberg format version 2, tables with scalar columns. STRUCT, ARRAY and MAP columns are outside ([rulings-2026-11-16.md](rulings-2026-11-16.md), item 12, ruled 2026-11-17 about 01:05 UTC).
- **Catalogs:** AWS Glue and S3 Tables ([map.md](../map.md)).
- **Door:** the Spark door, with one RePark writer per table ([map.md](../map.md)).
- **ANSI mode:** ANSI on, Spark 4's default ([rulings-2026-11-16.md](rulings-2026-11-16.md), A1): "The label text says ANSI off is not covered, and a defect seen only with ANSI off no longer blocks the label."
- **Which functions, casts and writes:** those the workload replay reaches, as the re-rating read it ([rerating-2026-12-01.md](rerating-2026-12-01.md), section "Ruled").
- **Exit tests (G6, G8, G9):** the owner's item A10 ([rulings-2026-12-01.md](rulings-2026-12-01.md), section 3). G5, G6 and G8 bind on the release commit (item B7). G4 means v1.5.8 released and stays open; G10 is the label PR (the owner, 2026-12-03, carried from 2026-12-02 11:05Z; [rulings-2026-12-03.md](rulings-2026-12-03.md)).

## 2. Not covered

One line per input condition. Each reads: the input condition, what happens, the card, the ruling.

### 2.1 Named by the owner

The owner's words are quoted where the owner wrote the condition.

1. **ANSI off:** "ANSI off is not covered." A defect seen only with ANSI off does not block. Card: none (scope). Ruling: [rulings-2026-11-16.md](rulings-2026-11-16.md), A1.
2. **STRUCT, ARRAY and MAP columns:** the label covers scalar columns. Card: [SIGNED-ZERO-NORMALIZE-1](../../signed-zero-normalize-1/order-part-b.md) part B part 2. Ruling: [rulings-2026-11-16.md](rulings-2026-11-16.md), item 12 (2026-11-17).
3. **A TIMESTAMP stored into a nested DATE or STRING leaf:** "Nested timestamp leaves into DATE/STRING: S1, not label-blocking (the label covers scalar columns)". Card: [STORE-TIMESTAMP-NESTED-LEAF-1](../../../roadmap/mid-term/cards-2026-11-30/store-timestamp-nested-leaf-1-card-2026-12-01.md). Ruling: [rulings-2026-12-01.md](rulings-2026-12-01.md), section 2, item 3.
4. **A Python datetime and a session zone unlike the process zone:** "a Python datetime passed through createDataFrame, collect or a literal equals Spark only when the session zone equals the Python process's zone." Card: [COLLECT-SESSION-WALL-1](../../../roadmap/mid-term/cards-2026-11-29/collect-session-wall-1-card-2026-11-29.md) (S2, kept by design). Ruling: [rulings-2026-11-30.md](rulings-2026-11-30.md), item 3.
5. **A NaN computed in the same query:** "`max`, `min`, `greatest`, `least` and non-key comparisons over a NaN computed in the same query still answer unlike Spark." The exact text waits for its measurement. Card: [MATH-NAN-CANONICAL-1](../../../roadmap/mid-term/math-nan-canonical-1-card-2026-11-13.md). Ruling: [rulings-2026-11-13.md](rulings-2026-11-13.md), section 3.
6. **INSERT ... SELECT of a text expression into FLOAT or DOUBLE:** INSERT ... SELECT into FLOAT or DOUBLE of a text expression is stored where Spark refuses, in both ANSI modes, when it is not built only from a text column, a literal, CAST to STRING, `||`, a listed function and the all-text branching forms over them (CASE, coalesce, nvl, ifnull, nvl2, IF, min, max, a value window, a scalar subquery). It is also stored when a CAST to STRING branch sits inside a derived table, CTE, view, DataFrame source or UNION arm, and when a text column is grouped under ROLLUP, CUBE or GROUPING SETS. With ANSI off this includes a branching source that mixes text with a number. Card: [STRING-CAST-SILENT-1](../../../roadmap/mid-term/string-cast-silent-1-card-2026-11-16.md). Ruling: [rulings-2026-12-02.md](rulings-2026-12-02.md), section 2, Q3; the all-text slice merged as #1475 before v1.5.8, so the wording shrank. It is also stored when `lag` or `lead` over text has a non-text default (STRING-CAST-SILENT-1; rated S1, not label-blocking, 2026-12-03).
7. **Text casts (CAST and TRY_CAST of text) and the JSON and CSV readers' text fields:** STRING-CAST-SILENT-1's cast rows: "When it merges, the card stops blocking and its cast rows are named not covered." Card: [STRING-CAST-SILENT-1](../../../roadmap/mid-term/string-cast-silent-1-card-2026-11-16.md), section "The store slice". Ruling: [rulings-2026-12-01.md](rulings-2026-12-01.md), section 5, Q9.
8. **F.expr with an unsuffixed decimal literal, or a float literal cast to DECIMAL:** a wrong value; F.expr types the literal as DOUBLE. Owner: "F.expr with an unsuffixed decimal literal or a float literal cast to DECIMAL". Card: [FEXPR-DECIMAL-LITERAL-1](../../../roadmap/mid-term/decimal-common-type-1-side/fexpr-decimal-literal-1-card-2026-11-17.md). Ruling: [rulings-2026-12-01.md](rulings-2026-12-01.md), section 5, Q6.
9. **na.fill on a DECIMAL column:** a DOUBLE is rounded into DECIMAL unlike Spark. Owner: "na.fill on a DECIMAL column". Card: [DOUBLE-DECIMAL-DATAFRAME-1](../../../roadmap/mid-term/double-decimal-dataframe-1-card-2026-11-13.md). Ruling: [rulings-2026-12-01.md](rulings-2026-12-01.md), section 5, Q6.
10. **F.expr of a literal-only expression:** planned without the session's ANSI setting. Card: [FEXPR-LITERAL-ANSI-CONTEXT-1](../../../roadmap/mid-term/cards-2026-11-30/fexpr-literal-ansi-context-1-card-2026-12-01.md) (S2, not label-blocking). Ruling: [rulings-2026-12-01.md](rulings-2026-12-01.md), section 5, Q7.
11. **A session with `spark.sql.timestampType=TIMESTAMP_NTZ`, built or set later:** not covered. In the owner's words: "sessions that use spark.sql.timestampType=TIMESTAMP_NTZ, built or set later, are not covered." `TIMESTAMP_NTZ` columns and typed literals in default sessions stay covered. Card: [NTZ-SESSION-UNION-LTZ-1](../../../roadmap/mid-term/cards-2026-11-30/ntz-session-union-ltz-1-card-2026-12-02.md) (S1, not label-blocking). The card cited before: [STORE-STRING-ASSIGN-1](../../../roadmap/mid-term/cards-2026-11-29/store-string-assign-1-card-2026-11-29.md), section "PR #1458 parked". Ruling: [rulings-2026-12-02.md](rulings-2026-12-02.md), section 3, item 1. It replaces the 12-01 run-time line ([rulings-2026-12-01.md](rulings-2026-12-01.md), section 5, Q1).
12. **(Removed 2026-12-03.)** The `__common_expr` refusals are fixed: DML-COMMON-EXPR-1 merged as #1477 before v1.5.8 was cut, so by the owner's Q5 the label does not name them. Its Spark-defect cells are a kept divergence ([kept-divergences.md](kept-divergences.md)). Ruling: [rulings-2026-12-01.md](rulings-2026-12-01.md), section 5, Q5.
13. **A DECIMAL value past its declared precision that both engines commit:** Spark's own full scan refuses the read; RePark's reader answers (136 cells, `DECIMAL(10,2)` and `DECIMAL(18,4)`). Owner: "That line goes on the card and into the label text." Card: [ICE-DECIMAL-WRITE-PRECISION-1](../../../roadmap/mid-term/consult-2026-11-17/ice-decimal-write-precision-1-card-2026-11-17.md), "Grid A on the head" (C1, S2). Ruling: [rulings-2026-12-01.md](rulings-2026-12-01.md), section 5, Q2.
14. **Text parsed into a DATE:** outside the label; "no workload case parses text into a `DATE`". Card: DATE-STRING-PARSE-1 (PR #1449; its card is not on main). Ruling: [rerating-2026-12-01.md](rerating-2026-12-01.md), section "Ruled".
15. **The loud S2 cards of 2026-11-16:** "the label text lists them as exclusions". The first four refuse where Spark answers, with ANSI on; the fifth states its own input condition:
    - a guard before a division under AND raises `DIVIDE_BY_ZERO`: [AND-GUARD-ANSI-1](../../../roadmap/mid-term/sweep-2026-11-16/and-guard-ansi-1-card-2026-11-16.md);
    - a boolean CASE that guards a division raises `DIVIDE_BY_ZERO`: [CASE-BOOL-GUARD-ANSI-1](../../../roadmap/mid-term/sweep-2026-11-16/case-bool-guard-ansi-1-card-2026-11-16.md);
    - a select list with two casts of one column refuses: [UNIQUE-PROJECTION-NAMES-1](../../../roadmap/mid-term/sweep-2026-11-16/unique-projection-names-1-card-2026-11-16.md);
    - `CAST(c AS INT) IS NOT DISTINCT FROM NULL` refuses: [NOT-DISTINCT-FROM-NULL-1](../../../roadmap/mid-term/sweep-2026-11-16/not-distinct-from-null-1-card-2026-11-16.md);
    - a value of 19 or more digits into a DECIMAL schema refuses where Spark answers, and a Python int into a DECIMAL schema is accepted where Spark refuses: [CREATEDATAFRAME-DECIMAL-SCHEMA-1](../../../roadmap/mid-term/sweep-2026-11-16/createdataframe-decimal-schema-1-card-2026-11-16.md), S2, not label-blocking (owner, 2026-12-02 about 11:40Z; [rulings-2026-12-02.md](rulings-2026-12-02.md), section 3, item 2).

    Ruling: [rulings-2026-11-16.md](rulings-2026-11-16.md), A3.
16. **Loud string-cast refusals:** string casts refuse where Spark answers, on CAST, the write statements and the readers; "the label text lists those refusals as exclusions". Card: [STRING-CAST-LENIENT-1](../../../roadmap/mid-term/string-cast-lenient-1-card-2026-11-16.md) (S2). Ruling: the owner, 2026-11-16, about 16:25, "adopt Fable's, run the string-cast sizing", recorded on the [STRING-CAST-SILENT-1](../../../roadmap/mid-term/string-cast-silent-1-card-2026-11-16.md) card's status line.
17. **`writeTo` of a held frame with `avg`:** "The 2 `writeTo` cells for `avg` are recorded divergences, outside the label's scope." Card: TEMP-VIEW-SESSION-SETTINGS-1 ([card](../../../roadmap/mid-term/temp-view-session-settings-1-card-2026-11-02.md)). Ruling: [rulings-2026-11-17.md](rulings-2026-11-17.md), the later section ("defaults on both"), TEMP-VIEW-SESSION-SETTINGS-1 Q4.
18. **`PREPARE` on the Spark door:** accepted where Spark refuses. Listed in [kept-divergences.md](kept-divergences.md). Card: [SPARK-DOOR-PREPARE-1](../../../roadmap/mid-term/cards-2026-11-19/spark-door-prepare-1-card-2026-11-19.md). Ruling: [rulings-2026-11-19.md](rulings-2026-11-19.md), section 2, item 8.
19. **A held frame built only from a table name or SQL text:** the owner's label line, verbatim: "writeTo or mergeInto of a frame built only from a table name or SQL text refuses after its columns, its table, a branch or tag head, a name's target or a called function changed, including where Spark would serve a cache." Card: [ICE-HELD-FRAME-SNAPSHOT-1](../../../roadmap/mid-term/cards-2026-11-19/ice-held-frame-snapshot-1-card-2026-11-20.md), and [HELD-FRAME-CACHE-SERVE-1](../../../roadmap/mid-term/cards-2026-11-30/held-frame-cache-serve-1-card-2026-12-03.md). Ruling: [rulings-2026-12-03.md](rulings-2026-12-03.md), Q1.
20. **`mergeInto` of a SQL-text frame after a session zone change:** the merge keeps the zone of the hold where Spark follows the live zone. S1, not label-blocking. Card: [ICE-HELD-FRAME-SNAPSHOT-1](../../../roadmap/mid-term/cards-2026-11-19/ice-held-frame-snapshot-1-card-2026-11-20.md). Ruling: [rulings-2026-12-03.md](rulings-2026-12-03.md), Q1.
21. **A held count over a metadata table across an `INSERT`:** RePark reads the metadata table at hold time. S1, not label-blocking. Card: [ICE-HELD-FRAME-SNAPSHOT-1](../../../roadmap/mid-term/cards-2026-11-19/ice-held-frame-snapshot-1-card-2026-11-20.md). Ruling: [rulings-2026-12-03.md](rulings-2026-12-03.md), Q1.
22. **CSV reads with `inferSchema=true`:** excluded from the label by name; the S2 card stays. Card: [CSV-INFER-SCHEMA-SHAPES-1](../../../roadmap/mid-term/cards-2026-11-19/csv-infer-schema-shapes-1-card-2026-11-20.md). Ruling: [rulings-2026-11-20.md](rulings-2026-11-20.md), Q5; [rulings-2026-12-03.md](rulings-2026-12-03.md).

### 2.2 The cards the re-rating ruled not label-blocking

Ruled by the owner on 2026-12-01 at about 17:05Z ([rerating-2026-12-01.md](rerating-2026-12-01.md), section "Ruled"). Each keeps its S1 rating. Item 21 was ruled on 2026-12-02 about 11:40Z ([rulings-2026-12-02.md](rulings-2026-12-02.md), section 3, item 3). Each line is the card's input condition and what happens.

1. **`array_min` or `array_max` over a NaN with the sign bit set:** answers unlike Spark. Card: [NAN-ARRAY-MINMAX-1](../../../roadmap/mid-term/consult-2026-11-17/nan-array-minmax-1-card-2026-11-17.md).
2. **`median` or `percentile_approx` over a NaN with the sign bit set:** answers unlike Spark. Card: [NAN-QUANTILE-SIGNSET-1](../../../roadmap/mid-term/consult-2026-11-17/nan-quantile-signset-1-card-2026-11-17.md).
3. **`try_add`, `try_subtract`, `try_multiply`, `try_divide` or `try_mod` on a DECIMAL beside an integer:** the DECIMAL is cast to INT. Card: [TRY-ARITH-DECIMAL-INT-1](../../../roadmap/mid-term/consult-2026-11-17/try-arith-decimal-int-1-card-2026-11-17.md).
4. **TINYINT or SMALLINT `+` or `*` with ANSI on:** wraps where Spark raises. Card: [TINYINT-SMALLINT-ARITH-ANSI-1](../../../roadmap/mid-term/sweep-2026-11-16/tinyint-smallint-arith-ansi-1-card-2026-11-16.md).
5. **Two `rand()` calls in one projection:** both share one value. Card: [RAND-SHARED-VALUE-1](../../../roadmap/mid-term/sweep-2026-11-16/rand-shared-value-1-card-2026-11-16.md).
6. **A lazy `.cache()` of a JSON or CSV frame view, or a Python UDF column:** parsed at the view's registration, not at the first action. Card: [TEMP-VIEW-CACHE-LAZY-PARSE-1](../../../roadmap/mid-term/cards-2026-11-19/temp-view-cache-lazy-parse-1-card-2026-11-19.md).
7. **A default CSV read of a quoted field holding `\"`:** the fields shift. Card: [CSV-TOKENIZER-BACKSLASH-ESCAPE-1](../../../roadmap/mid-term/cards-2026-11-19/csv-tokenizer-backslash-escape-1-card-2026-11-20.md).
8. **`nvl`, `ifnull`, `nvl2` or `nullif`:** typed unlike Spark (parked by the owner, item A3). Card: [NVL-TYPE-COERCION-2](../../../roadmap/mid-term/nvl-type-coercion-2-card-2026-10-02.md).
9. **Float `max` or `min` over a NaN (aggregate):** answers unlike Spark. Card: [NAN-MINMAX-1](../../../roadmap/mid-term/nan-minmax-1-card-2026-11-13.md), part 2.
10. **`CAST` of a FLOAT or DECIMAL to TIMESTAMP:** the number is read as microseconds, not seconds. Card: [NUMERIC-TIMESTAMP-CAST-1](../../../roadmap/mid-term/sweep-2026-11-16/numeric-timestamp-cast-1-card-2026-11-16.md).
11. **Bitwise `&`, `^`, a negated `&`, `power`, or an `IN` and a `NOT IN` on one column with a NULL item:** DataFusion's simplifier answers unlike Spark. Card: [DATAFUSION-SIMPLIFIER-UPSTREAM-1](../../../roadmap/mid-term/sweep-2026-11-16/datafusion-simplifier-upstream-1-card-2026-11-16.md).
12. **`crossJoin` or the exact-key join over held frames after a setting changes:** both sides are analysed under the live settings. Card: [TEMP-VIEW-FRAME-CROSSJOIN-1](../../../roadmap/mid-term/cards-2026-11-19/temp-view-frame-crossjoin-1-card-2026-11-19.md).
13. **A `USING` join whose right side is held, after a setting changes:** the right side answers under the live settings. Card: [HELD-FRAME-USING-JOIN-1](../../../roadmap/mid-term/cards-2026-11-19/held-frame-using-join-1-card-2026-11-19.md).
14. **`year` to `weekday`, or `CAST(… AS DATE)`, over a text with an offset:** answers the UTC date. Card: [STRING-DATE-FIELD-OFFSET-1](../../../roadmap/mid-term/cards-2026-11-19/string-date-field-offset-1-card-2026-11-19.md).
15. **`date_trunc` or `date_format` over an offset or `Z` text in a non-UTC zone:** NULL, or the text read as a UTC wall. Card: [STRING-DATE-TRUNC-FORMAT-1](../../../roadmap/mid-term/cards-2026-11-19/string-date-trunc-format-1-card-2026-11-19.md).
16. **`CAST` of an offset text under `TIMESTAMP_NTZ`:** keeps the instant where Spark drops the offset. Card: [NTZ-CAST-OFFSET-TEXT-1](../../../roadmap/mid-term/cards-2026-11-19/ntz-cast-offset-text-1-card-2026-11-19.md).
17. **`extract(SECOND …)` or `date_part('SECOND', …)`:** an integer where Spark answers `decimal(8,6)`. Card: [EXTRACT-SECOND-DECIMAL-1](../../../roadmap/mid-term/cards-2026-11-19/extract-second-decimal-1-card-2026-11-19.md).
18. **`extract(HOUR …)` over a wall time in a spring daylight-saving gap:** answers the hour before the gap. Card: [EXTRACT-HOUR-DST-GAP-1](../../../roadmap/mid-term/cards-2026-11-19/extract-hour-dst-gap-1-card-2026-11-19.md).
19. **`F.expr` over a string literal outside UTC:** the text is read as UTC, in a projection and in a filter. Card: [FEXPR-STRING-LITERAL-ZONE-1](../../../roadmap/mid-term/cards-2026-11-19/fexpr-string-literal-zone-1-card-2026-11-19.md).
20. **A text cast to `TIMESTAMP_NTZ` at a daylight-saving gap:** the wall clock moves forward an hour. Card: [NTZ-CAST-DST-GAP-1](../../../roadmap/mid-term/cards-2026-11-19/ntz-cast-dst-gap-1-card-2026-11-19.md).
21. **`coalesce` or `array` over text beside DECIMAL, DATE or BINARY:** refuses, or types DECIMAL and rounds the text to the DECIMAL's scale. Card: [COALESCE-ANSI-WIDEN-1](../../../roadmap/mid-term/coalesce-ansi-widen-1-card-2026-10-02.md), S1, not label-blocking (owner, 2026-12-02 about 11:40Z). Ruling: [rulings-2026-12-02.md](rulings-2026-12-02.md), section 3, item 3.

## 3. Kept divergences

The kept divergences are listed in [kept-divergences.md](kept-divergences.md). They are not copied here.

## 4. Card lines rated by the owner (2026-12-03)

The owner rated these eight lines on 2026-12-03, in the words "Yes to 1 through 4, go ahead", with the proposed ratings accepted as proposed ([rulings-2026-12-03.md](rulings-2026-12-03.md)).

- interval into STRING through `VALUES`: RePark refuses where Spark stores `INTERVAL '1' DAY` (STORE-STRING-ASSIGN-1, part 2's re-check, 40 cells). Rated: S2.
- with ANSI on, a branching source widening text to DECIMAL, and DataFrame `max(coalesce(s, x))`, refuse where Spark stores (STRING-CAST-SILENT-1). Rated: S2.
- `lag` or `lead` over text with a non-text default stores where Spark refuses (STRING-CAST-SILENT-1). Rated: S1, not label-blocking; see section 2.1, item 6.
- `F.coalesce` built with ANSI off and written with ANSI on refuses where Spark stores (STRING-CAST-SILENT-1). Rated: S3.
- `DELETE` or `UPDATE` with a subquery in `WHERE`, or with a registered Python UDF, refuses where Spark answers (DML-COMMON-EXPR-1). Rated: S2, the first unit after the label.
- an aliased `DELETE FROM t AS a WHERE …` refuses with `UNRESOLVED_COLUMN` (DML-COMMON-EXPR-1). Rated: S2.
- `writeTo(t).overwrite(<condition>)` refuses (DML-COMMON-EXPR-1). Rated: S2.
- outside the label (struct columns), for the owner: `DELETE … WHERE st = named_struct(…)` deletes where Spark refuses, 14 cells (DML-STRUCT-FIELD-1). No new rating: the owner's ruling of 2026-11-09 holds these cells to the derived oracle ([source, line 115](../../struct-compare-by-position-1/evidence/fable-brief-2026-11-09.md)).

Up: [map.md](../map.md).
