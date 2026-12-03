# v1.5.8 release notes (2026-12-03)

v1.5.8 is cut on the owner's go of 2026-12-03, after every label-blocking card of ICE-V2-FLAT-AWS-LABEL-1 merged (the last, unit 1b of ICE-HELD-FRAME-SNAPSHOT-1, #1471). The label itself is not part of this release: G5, G6 and G8 run on the release commit, then the audit (G9) and the label PR (G10) follow.

Every change on `origin/main` after the `v1.5.7` tag (`450a0dfe9`), through `13a92649f`, one line per user-visible change, each with its PR and card id. The range holds 60 non-merge commits: 32 fixes, 2 features, 2 lock-only dependency changes, 21 docs, 1 test and 2 CI commits. The docs, test, CI and harness commits are grouped at the end. Each card holds the detail.

## Data-safety fixes

The fixes whose card is rated S1, in PR order. Each line states the input condition as its card does.

- **Spark-written INT96 timestamps read as an instant in the session zone (PARQUET-INT96-AS-NTZ-1, #1411).** An INT96 timestamp read as `timestamp_ntz`, so outside a UTC session its values and dates shifted (the card's measurement: a calendar date moved in a New York session), and a date filter returned other rows.
- **`date_part`, `datepart` and `extract` read calendar fields in the session zone (DATE-PART-SESSION-ZONE-1, #1420).** Input: a TIMESTAMP in a session that is not UTC. Main read the calendar fields in UTC. Parquet and Iceberg pruning are preserved.
- **An empty scalar subquery over a NOT NULL column is NULL, as in Spark (SCALAR-SUBQUERY-EMPTY-NULL-1, #1423).** Input: a scalar subquery that returns no row, over a NOT NULL column. A filter on the subquery dropped or kept every row, and INSERT and CTAS wrote the wrong rows.
- **A backslash-escaped quote in a `DataFrame.filter` string no longer drops rows (FILTER-STRING-ESCAPED-QUOTE-1, #1427).** Input: a backslash-escaped quote in a `DataFrame.filter` string. The SQL text scanners now end string literals, raw strings and comments where Spark 4.1.2's lexer does, on the filter-string, `selectExpr`, `F.expr`, `spark.sql`, UDF and UDTF paths.
- **`read.parquet` of a partitioned directory discovers its partition columns (PARQUET-PARTITION-DISCOVERY-1, #1430; a feature commit).** Input: `read.parquet` of a Spark `partitionBy` directory. Main dropped the partition columns, so a read-then-write copy stored the table without them, silently. Discovery follows Spark 4.1.2: Hive layouts, type inference, `__HIVE_DEFAULT_PARTITION__`, URL unescaping, the base-path rule, partition pruning with constant propagation, and the zero-byte footer rule.
- **A Parquet path read lists every file Spark lists, whatever its suffix (FILE-EXTENSION-FILTER-1, #1437).** The card's measurement: rows went missing silently.
- **`make_dt_interval` raises on overflow where Spark 4.1.2 raises, and is typed `interval day to second` (MAKE-DT-INTERVAL-OVERFLOW-1, #1435).** Input: an overflowing `make_dt_interval` argument. The card's measurement: where Spark raises, main answered NULL, and where Spark answers a large interval, main answered NULL too.
- **A NULL or empty partition value is written as `__HIVE_DEFAULT_PARTITION__` (PARTITIONBY-NULL-WRITE-1, #1438).** Input: a NULL or empty partition value in a partitioned Parquet, CSV or JSON path write. Main wrote `0` or `1970-01-01` on disk, and Spark reads that value back. Directory names are escaped as Spark does, local and S3.
- **`spark.read.csv` and `spark.read.json` of a partitioned directory discover its partition columns (CSV-JSON-PARTITION-DISCOVERY-1, #1441).** Input: a read of a Spark `partitionBy` directory, with or without a CSV header, on both doors and in both ANSI modes. Main dropped the partition columns, and a read-then-write copy stored the table without them. An unreadable root file beside partitions now refuses where Spark opens it at schema inference (owner option B, 2026-11-26). The JSON read over many root files costs about 1.2 ms more per read on 200 files, recorded as an absolute line by the owner.
- **An explicit LTZ instant types and stores a mixed VALUES column as Spark does (TIMESTAMP-LTZ-EXPLICIT-CAST-1, #1445).** Input: an Iceberg `INSERT ... VALUES` that mixes an explicit LTZ instant with an NTZ wall. Main stored a wrong value.
- **Java-pattern parsing takes 1 to n fraction digits and reads `[ ]` sections (DATETIME-PATTERN-PARSE-1, #1448).** Input: text that Spark 4.1.2 reads with a 1-to-n-digit `S` run or an optional `[ ]` section. Main refused it and stored NULL rows. The change covers `to_timestamp`, `to_date`, `unix_timestamp`, `to_unix_timestamp`, `to_timestamp_ltz`, `to_timestamp_ntz`, `try_to_timestamp`, `try_to_date`, and the `from_csv` and `from_json` format options.
- **A constant-only GROUP BY answers no row over an empty input (GROUPBY-CONST-EMPTY-1, #1451).** Input: every GROUP BY key is a constant, the query has an aggregate, and the input is empty. Main stored one row where Spark stores none, through `INSERT`, `INSERT OVERWRITE`, CTAS, `writeTo(...).append()`, `MERGE` and Parquet writes.
- **A grouping set holding `()` answers no row over an empty input on the Spark door (GSET-EMPTY-1, #1455).** Input: `ROLLUP`, `CUBE` or `GROUPING SETS` holding `()` over an empty input. The Spark door answered one row (count 0, the other columns NULL), and INSERT, CTAS and append stored it. The native door keeps the SQL-standard row, as the owner ruled.
- **A naive `datetime` in `F.lit` reads the Python process's zone (LIT-NAIVE-DATETIME-1, #1456).** Input: `F.lit` of a naive datetime, which main read as UTC whatever the session zone.
- **A TIMESTAMP stored into a DATE or STRING column takes the session zone on every write door (STORE-TIMESTAMP-UTC-1, #1457).** Input: a TIMESTAMP stored into a DATE or STRING column through `INSERT OVERWRITE`, `INSERT BY NAME`, `MERGE` (insert and update) or `insertInto(overwrite=True)`, which main stored as the UTC value.
- **`INSERT INTO` plans a constant VALUES source alone (STORE-STRING-ASSIGN-1, #1458).** Input: a VALUES string stored where Spark refuses with CANNOT_SAFELY_CAST, in 17 to 18 of 27 insert shapes for DATE, INT and DECIMAL(10,2).
- **An inline VALUES list inside `INSERT ... SELECT` is cast to the target's column types by position (VALUES-POSITION-CAST-1, #1458).** Input: an inline VALUES list inside `INSERT ... SELECT`, which the card's measurement showed cast to the target's column types by position.
- **With ANSI on, a BIGINT `sum` raises ARITHMETIC_OVERFLOW where Spark does (SUM-BIGINT-ANSI-OVERFLOW-1, #1463).** Input: `sum` over a BIGINT column with ANSI on. Main added with a wrapping accumulator and answered the wrapped value.
- **`UPDATE` and `DELETE` with an IN list over float columns match -0.0 to 0.0 as Spark does (SIGNED-ZERO-UPDATE-IN-LIST-1, #1465).** Input: `v IN (w)` over FLOAT or DOUBLE columns, with a -0.0 row against 0.0. The card places it on scalar DOUBLE columns of a format-v2 table on the Spark door; the UPDATE left a row unchanged that Spark changes.
- **A pre-1970 `day` partition floors as Spark does, and old-value files still match (PRE-EPOCH-DAY-PARTITION-1, #1466).** Input: a pre-epoch `day` partition value on write, and the read of it. The card's measurement: wrong partition metadata, and a silent miss in RePark's own reader. The PR carries a fork pin bump.
- **A 39-digit decimal never commits to a `decimal(38,s)` column (ICE-DECIMAL-WRITE-PRECISION-1, #1466).** Input: an Iceberg write of a 39-digit value. Main checked precision only from column bounds, so the value committed under `write.metadata.metrics.default` set to `none` or `counts`, and past column 100.
- **A text source into FLOAT or DOUBLE refuses as Spark does (STRING-CAST-SILENT-1, store slice, #1468).** Input: a text source stored into a FLOAT or DOUBLE column, which Spark refuses with CANNOT_SAFELY_CAST (the card's silent half).
- **A VALUES cell typed by its own values plans alone, and text into FLOAT or DOUBLE refuses (STORE-STRING-ASSIGN-1, part 2, #1473).** Input: a VALUES cell whose every value already has the cell's own type, and a text VALUES column into FLOAT or DOUBLE that the text walk proves is text.
- **An all-text branching source into FLOAT or DOUBLE refuses as Spark does, in both ANSI modes (STRING-CAST-SILENT-1, all-text slice, #1475).** Input: a source whose every branch is a proven text: CASE, coalesce, nvl, ifnull, nvl2, IF, min, max, value windows and scalar subqueries, through nesting, views, CTEs, joins, DISTINCT and UNION ALL arms. A cast branch under an alias or a view is not trusted.
- **`DELETE` compares a TIMESTAMP_NTZ cast against the wall in every session zone (NTZ-DELETE-ZONE-SHIFT-1, #1472).** Input: DELETE over a TIMESTAMP_NTZ column with one of `<`, `<=`, `=`, `>=`, `>` against `CAST(<text> AS TIMESTAMP_NTZ)`, the `::` form, or `CAST(<date> AS TIMESTAMP_NTZ) + INTERVAL`, in a New York session. The card measured 12 of 88 cells differing (0 of 58 in UTC); with `=` a different row was deleted.
- **A held frame built from a table name or SQL text refuses a re-plan that differs (ICE-HELD-FRAME-SNAPSHOT-1, unit 1b, #1471).** Input: a frame built only from a table name or SQL text, held across a session change, and re-planned at `writeTo` or `mergeInto` when the re-plan differs (its columns, its table, a branch or tag head, a name's target, or a called function). RePark refuses with `UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN` instead of writing silently. Where Spark would serve a cache, RePark refuses too (the owner's option (b), 2026-12-03; card HELD-FRAME-CACHE-SERVE-1, S2, after the label).

## Stored values and reads that change

- **A STRING cast to an integer type trims and answers NULL with ANSI off (STRING-CAST-LENIENT-1, INT slice, #1413).** Main refused the cast loudly (card S2). The card's other target types are not dispatched.
- **With ANSI off, an overflowing narrowing numeric cast wraps or answers NULL as Spark does (ANSI-OFF-NARROWING-OVERFLOW-1, #1417).** Main refused it (card S2, not label-blocking). The statistics of such a cast are barred.

## Behaviour changes

- **`INTERSECT ALL`, `EXCEPT ALL` and `MINUS ALL` answer Spark's multiset (SQL-SETOP-ALL-MULTISET-1, #1416).** v1.5.7 refused them at the statement seat (SQL-SETOP-ALL-REFUSE-1, #1314). Card S2.
- **A SQL select list types `explode`, `posexplode` and `inline` as their element, and `extract` accepts Spark's field spellings (SQL-EXPLODE-1, EXTRACT-FIELD-ALIASES-1, #1415).** Both cards are S2 (loud). A map explode beside a sibling select item named `col` is a declared loud refusal (an ambiguous name).
- **A function over `TRY_CAST` of a NOT NULL column no longer crashes (TRY-CAST-NONNULL-FIELD-1, #1429).** Input: a function, aggregate, window or lambda over `TRY_CAST` of a NOT NULL column. Every cell crashed and none answered wrongly (card S2).
- **The Spark door refuses the statements Spark 4.1.2 refuses (SPARK-DOOR-OVER-ACCEPT-SYNTAX-1, #1434).** The exponent-suffix, wildcard-except, DELETE and DROP TEMPORARY rewrites stop answering spellings Spark refuses. DELETE without FROM no longer deletes rows. 142 cells move to Spark's answer, and no cell equal to Spark on main moves (card S3). The struct-field seat stays as on main.
- **An INSERT OVERWRITE with an invalid constant cast refuses and keeps the rows (INSERT-OVERWRITE-CONST-CAST-1, #1440).** Main emptied the table. The guard stands down while any cache is live in the process (owner ruling, 2026-11-26). Card S2.
- **DELETE and UPDATE keep their expressions, so no `__common_expr` column reaches the provider (DML-COMMON-EXPR-1, #1477).** Those statements refused with `No field named __common_expr_<n>`. The copy-on-write DELETE cells where Spark itself refuses (Iceberg's `_common_expr` defect) answer with the predicate's meaning (rule C1). The 8 ZERO-PRUNE cells per mode stay the owner's kept divergence. Card S2.
- **DELETE and UPDATE over a struct field or map value answer as Spark (DML-STRUCT-FIELD-1, #1478).** They refused with `No field named __datafusion_extracted_<n>`. The PR absorbs STRUCT-MAP-SUBSCRIPT-DML-1, and its 20 cells answer as Spark. The 336 nested-assignment cells stay refusals (the Arrow struct-assignment error, a card line). Card S2.

## Lock-only and supply-chain changes

- **`arrow` and `parquet` 58.4.2 for RUSTSEC-2026-0595 (lock only, #1418).**
- **`pin-project-lite` 0.2.17 to 0.2.19 (lock only, #1476).** The older 0.2.x releases were yanked upstream, and the required cargo-deny check failed every PR on the yanked 0.2.17.

## Docs, tests, CI and harness (no user-visible change)

21 docs commits (#1412, #1414, #1419, #1421, #1422, #1424, #1425, #1428, #1433, #1439, #1443, #1450, #1452, #1453, #1454, #1459, #1460, #1461, #1464, #1474, #1479), one test commit (#1426), two CI commits (#1462, #1469), and the Spark-door scoreboard harness, its corpus and its skill (#1446; no product change).

## Known issues carried to the next release

The open items in STATUS.md's "Known correctness issues". PARQUET-INT96-AS-NTZ-1 is fixed in this release (#1411, above).

- **Two held-frame lines outside unit 1b (ICE-HELD-FRAME-SNAPSHOT-1, S1, not label-blocking).** `mergeInto` of a frame
  built from SQL text after a session zone change keeps the zone of the hold, where Spark follows the live zone; and a
  held count over a metadata table across an `INSERT` reads the metadata table at hold time. Both are named in the
  label text (#1470).
- **Sorted DataFrame written in source order (WRITE-ORDER-DROPPED-1, S2, card, not dispatched).** Card: `write-order-dropped-1-card-2026-11-22.md`.
- **FNP-8 residuals (BACKLOG).** Nullability and higher-order result metadata that retains inherited nullable fields.
- **Identifier case folding (DECLARED, 2026-08-10).** Registry row ID-1.
- **The session-timezone family.** TZ-8 is partly fixed; `last_day` and `date_add` over a TIMESTAMP stay BACKLOG; TZ-4 is in progress; F-V4-1 and F-V4-2 are DECLARED and fork-routed; TIMESTAMP to INT nullability is BACKLOG (G6-4). Registry TZ rows.
- **decimal128.** DEC-9 and the DEC-5 nullability stay BACKLOG; TY-3 is DECLARED.
- **Temporal RANGE frames.** G5b-R4 is OPEN (FOLLOWING to FOLLOWING); the ANSI-door wrap is a named residual with no pin.
- **DELETE and UPDATE subquery predicates.** `UPDATE NOT IN`, `[NOT] EXISTS`, correlated `UPDATE IN`, `ANY` and `ALL` stay valved. Registry G3-E8 rows.
- **`bin` and `rint` over-accept BOOLEAN (BL-6, BACKLOG).**
- **`bit_length` and `octet_length` stringify DOUBLE values differently (BL-7, BACKLOG).**
- **Regexp match-counting residual families (GT1-FIX #180, no disposition).** Four narrow families still diverge from Java's matcher, and ANSI-off conditional semantics are not modelled.
- **Numeric implicit-cast breadth on string-function arguments (no disposition).** Spark casts a numeric first argument to a string and a non-integer numeric index; RePark refuses both at planning.

The label and its not-covered list follow this release in draft PR #1470 (G10), and are not copied here.
