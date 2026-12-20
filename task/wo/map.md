# task/wo/ — work orders, by grade

> Historical context. For current priorities see [STATUS](../../STATUS.md#now).
> Earlier assignments and review procedures have been retired.
The orders an engine builds from. [TEMPLATE.md](TEMPLATE.md) defines the three grades (A self-directed, B guided,
C clerk) and the skeleton every order follows; the engine band table is owner-gated, outside the repo. Committed here since 2026-10-01, not in a `/tmp` directory.

Full rows as of 2026-11-20, 2026-11-27 and 2026-12-02 are in [docs/history/task-wo/](../../docs/history/task-wo/map.md).

- [TEMPLATE.md](TEMPLATE.md) — three grades, test of a grade-C order, skeleton, standing rules every order inherits.
- [T-1](t-1-spark-tests-it.md) — **grade C:** fold `repark-spark`'s `src/tests/` into one `tests/it/main.rs` binary; pure move.
- [C-0](c-0-postgres-harness.md) — **grade C:** disposable Postgres container script and its `pg_live` fixture; no product code.
- [C-1](c-1-connect-skeleton.md) — **grade B:** `repark-connect` skeleton, no provider; its settings stub and Postgres type map.
- [c-2-postgres-read.md](c-2-postgres-read.md) — **C-2, grade-B skeleton:** Postgres read path; settings PENDING on C-1.
- [c-2-design.md](c-2-design.md) — **C-2 design sketch (Claude Opus 5.5, 2026-10-06):** North Star §7 answers; 14 records; 6 owner questions.
- [c-3-partitioned-reads.md](c-3-partitioned-reads.md) — **C-3, grade-B skeleton:** partitioned parallel reads; acceptance factor PENDING.
- [c-4-writes.md](c-4-writes.md) — **C-4, grade-B skeleton:** Postgres writes via COPY FROM STDIN with row fallback; flag surface PENDING.
- [c-5-sqlserver.md](c-5-sqlserver.md) — **C-5, grade-B skeleton:** SQL Server over TDS as a pip opt-in; packaging PENDING on C-0 CC-5 measurement.
- [c-6-python-conveniences.md](c-6-python-conveniences.md) — **C-6, grade-B skeleton:** `read_database` / `write_database` and their CC-4 rows; PENDING on C-2…C-5.
- [CI-1](ci-1-wheel-smoke-time.md) — **grade C:** merged.
- [CI-2](ci-2-slow-test-inputs.md) — **grade C (2026-10-03):** **superseded 2026-10-19** ([../lessons.md](../lessons.md)).
- [GROWN-STACK-GATE-1](grown-stack-gate-1.md) — **grade B (owner, 2026-10-04):** merged.
- [TA-CHAIN-1](ta-chain-1-leading-prefix.md) — **grade B (v1.5.2, 2026-10-03):** merged.
- [merge-mod-split-1/](merge-mod-split-1/) — **MERGE-MOD-SPLIT-1 (owner, 2026-10-12):** merged.
- [attr-view-semantics-1/](attr-view-semantics-1/) — **ATTR-VIEW-SEMANTICS-1, grade B (owner, 2026-10-05):** temp views and aliases mint attribute ids; foreign column raises `MISSING_ATTRIBUTES`.
- [attr-id-1/](attr-id-1/) — ATTR-ID-1 orders: design sketch, S0…S4, resumes, fixes.
- [microbatch/](microbatch/) — micro-batch packet (docs only, 2026-10-05): decisions, MB-0 cells, sketch and slice orders.
- [ice-tsns-coercion-1/](ice-tsns-coercion-1/map.md) — **ICE-TSNS-COERCION-1 slice 0 (2026-10-12):** twin and Spark-lattice measurement for R-017; no product code.
- [ICE-TSNS-FRAME-DOOR-1](ice-tsns-frame-door-1/map.md) — **(2026-10-13):** merged.
- [ice-ntz-nested-wall-1/](ice-ntz-nested-wall-1/map.md) — design note for nested TIMESTAMP_NTZ store kernel (parked 2026-10-12).
- [ice-v2-flat-aws-label-1/](ice-v2-flat-aws-label-1/map.md) — scoped v2 label's live-cell records (G6 flat matrix, G5 CTAS failure).
- [ICE-TSNS-TYPE-PLANNER-1](ice-tsns-type-planner-1/map.md) — **(2026-10-13):** merged.
- [ZONE-SEAM-1](zone-seam-1/map.md) — **grade B (owner adopted 2026-10-20):** one session-zone seam for zoned-timestamp conversions; root of R-007, R-015, R-011, ENC-1.
- [MAP-COLUMN-PANIC-1](map-column-panic-1/map.md) **(2026-10-20)** and [MAP-COLUMN-PANIC-NATIVE-DOOR-1](map-column-panic-native-door-1/map.md) **(2026-10-21)**: merged. [PANIC-FATAL-SUITE-1](panic-fatal-suite-1/map.md) **(2026-10-21, PR #1134):** merged.
- [REPLACE-LINEAR-PIN-1](replace-linear-pin-1/map.md) — **(2026-10-22):** merged. [SPILL-REACH-FAIR-POOL-FLAKE-1](spill-reach-fair-pool-flake-1/map.md), **same day:** merged.
- [zone-oracle-1/](zone-oracle-1/map.md) — **ZONE-ORACLE-1, grade C (owner adopted 2026-10-20):** merged.
- [ICE-STRUCT-PAIRING-1](ice-struct-pairing-1/map.md) — **(U-6, R-016, 2026-10-13):** merged.
- [ice-tsns-floor-doors-1.md](ice-tsns-floor-doors-1.md) — **ICE-TSNS-FLOOR-DOORS-1 (U-3, R-009, grade B, 2026-10-13):** merged.
- [WRITE-BODY-CARRIERS-1](write-body-carriers-1/map.md) — **step 0 (2026-10-14):** merged.
- [ICE-SPARK-CROSS-READ-1](ice-spark-cross-read-1/map.md) — **(U-10, 2026-10-14):** Spark reads what RePark writes (tests only); AWS leg written, not run.
- [ICE-INTEGRITY-PINS-1](ice-integrity-pins-1/map.md) — **(U-9, 2026-10-14):** Opus sketch of three integrity pins; docs only.
- [ice-replace-kill-doors-1/](ice-replace-kill-doors-1/map.md) — **ICE-REPLACE-KILL-DOORS-1, grade B (release 1.5.6, 2026-10-27):** merged.
- [explain-dml-write-1/](explain-dml-write-1/map.md) — **EXPLAIN-DML-WRITE-1, grade B (2026-10-20):** merged.
- [write-spine-1/](write-spine-1/map.md) — **WRITE-SPINE-1 records (card 2026-10-22):** read-only CRATE-BOUNDARY-EVAL-1; options A–D, D recommended.
- [ICE-RESOURCE-BOUND-1](ice-resource-bound-1/map.md) — **(U-11), grade B (2026-10-20):** merged.
- [ICE-V2-LABEL-1](ice-v2-label-1/map.md) — **(U-13), grade C (2026-10-26):** format-v2 PRODUCTION label order and its Outcome block.
- [pa-dbt-mismatch-redact-1.md](pa-dbt-mismatch-redact-1.md), [pa-local-fs-policy-1.md](pa-local-fs-policy-1.md) — **U-5, grade B (2026-10-14):** both parts merged.
- [NS-ARRAY-FLOOR-1](ns-array-floor-1/map.md) — **(2026-10-14):** pandas and Arrow doors' cells and refusal sites for R-020; no product code.
- [REPARK-SQL-UPDATE-SUBQUERY-WHERE-1](repark-sql-update-subquery-where-1/map.md) — **(ruling 106, 2026-10-16):** merged.
- [ice-ntz-nested-refuse-1/](ice-ntz-nested-refuse-1/map.md) — **ICE-NTZ-NESTED-REFUSE-1 (U-8, R-011, ruling T-3, 2026-10-20):** merged.
- [AWS-EPHEMERAL-RUNS-1](aws-ephemeral-runs-1/map.md) — **(2026-10-24):** step 0 census of table-creating and -reading sites in aws-acceptance legs.
- [GATE-RETIRE-1](gate-retire-1/order.md) — **grade B (1.5.6), concluded 2026-10-25:** merged.
- [ns-truthup-1/](ns-truthup-1/map.md) — **NS-TRUTHUP-1, grade C (v3 core label plan, 2026-10-26):** merged.
- [ice-tsns-update-range-class-1/](ice-tsns-update-range-class-1/map.md) — **ICE-TSNS-UPDATE-RANGE-CLASS-1 (U-4, row R-012), grade C (2026-10-26):** merged.
- [empty-dml-shared-guard-1/](empty-dml-shared-guard-1/map.md) — **EMPTY-DML-SHARED-GUARD-1, step 0.3 (2026-11-08):** merged (#1277).
- [sql-setop-all-multiset-1/](sql-setop-all-multiset-1/) — **SQL-SETOP-ALL-MULTISET-1 (2026-11-23):** multiset domain table; it retires SQL-SETOP-ALL-REFUSE-1.
- [scalar-subquery-empty-null-1/](scalar-subquery-empty-null-1/) — **SCALAR-SUBQUERY-EMPTY-NULL-1 (S1, 2026-11-23):** step 0 domain table and design.
- [native-ctas-iceberg-refuse-1/](native-ctas-iceberg-refuse-1/map.md), [sql-setop-all-refuse-1/](sql-setop-all-refuse-1/map.md), [native-dataframe-write-silent-1/](native-dataframe-write-silent-1/map.md) — **NATIVE-CTAS-ICEBERG-REFUSE-1, SQL-SETOP-ALL-REFUSE-1, NATIVE-DATAFRAME-WRITE-SILENT-1 (2026-11-12, 11-13).**
- [fexpr-window-null-order-1/](fexpr-window-null-order-1/map.md), [filter-string-null-order-1/](filter-string-null-order-1/map.md) — **FEXPR-WINDOW-NULL-ORDER-1, FILTER-STRING-NULL-ORDER-1 (S2, 2026-11-12, 11-13):** NULL placement.
- [update-schema-batch-mismatch-1/](update-schema-batch-mismatch-1/map.md), [zero-partition-merge-1/](zero-partition-merge-1/map.md), [NAN-WRITE-CANONICAL-1](nan-write-canonical-1/map.md) — **UPDATE-SCHEMA-BATCH-MISMATCH-1, ZERO-PARTITION-MERGE-1, NAN-WRITE-CANONICAL-1 (2026-11-13).**
- [NAN-MINMAX-1](nan-minmax-1/map.md) — **(part 1, S1, 2026-11-13):** constant-file NaN reads vs Spark 4.1.2; [SIGNED-ZERO-CONST-COMPARE-1](signed-zero-const-compare-1/map.md) (2026-11-14): folded zeros, by bits.
- [decimal-double-union-coercion-1/](decimal-double-union-coercion-1/map.md), [nan-compare-spark-1/](nan-compare-spark-1/map.md), [double-decimal-store-round-1/](double-decimal-store-round-1/map.md) — **DECIMAL-DOUBLE-UNION-COERCION-1, NAN-COMPARE-SPARK-1, DOUBLE-DECIMAL-STORE-ROUND-1 (2026-11-13):** sketches.
- [round-double-exact-1/](round-double-exact-1/map.md) — **ROUND-DOUBLE-EXACT-1 (2026-11-14):** merged (#1337).
- [cast-literal-unwrap-1/](cast-literal-unwrap-1/map.md), [decimal-common-type-1/](decimal-common-type-1/map.md), [avg-decimal-round-1/](avg-decimal-round-1/map.md), [sum-dec-i128wrap-1/](sum-dec-i128wrap-1/map.md), [decimal-divide-literal-1/](decimal-divide-literal-1/map.md) — **CAST-LITERAL-UNWRAP-1, DECIMAL-COMMON-TYPE-1, AVG-DECIMAL-ROUND-1, SUM-DEC-I128WRAP-1, DECIMAL-DIVIDE-LITERAL-1 (2026-11-16 to 11-18):** decimal step 0s.
- [csv-schema-timestamp-zone-1/](csv-schema-timestamp-zone-1/map.md) — **CSV-SCHEMA-TIMESTAMP-ZONE-1, built (S1, 2026-11-19):** CSV schema's `TIMESTAMP` parses under session zone.
- [temp-view-session-settings-1/](temp-view-session-settings-1/map.md) — **TEMP-VIEW-SESSION-SETTINGS-1 step 0, revised (2026-11-17):** merged (#1359, #1362).
- [avg-decimal-grouped-run-variance-1/](avg-decimal-grouped-run-variance-1/map.md) — **AVG-DECIMAL-GROUPED-RUN-VARIANCE-1 step 0 (S2, 2026-11-19):** grouped decimal `avg` vs Spark 4.1.2, 22 configurations.
- [temp-view-frame-reader-parse-1/](temp-view-frame-reader-parse-1/map.md) — **TEMP-VIEW-FRAME-READER-PARSE-1 step 0 (2026-11-19):** a JSON or CSV frame view's parse vs Spark 4.1.2. Unit 1 built 2026-11-19 ([built/](temp-view-frame-reader-parse-1/built/)).
- [string-hour-minute-second-1/](string-hour-minute-second-1/map.md) — **STRING-HOUR-MINUTE-SECOND-1 step 0 (S1, 2026-11-19):** merged (#1370).
- [map-ratchet-ceiling-1/](map-ratchet-ceiling-1/order.md) — **MAP-RATCHET-CEILING-1, grade A (H-A, 2026-11-19):** map size rows are ceilings.
- [csv-string-field-text-1/](csv-string-field-text-1/map.md) — **CSV-STRING-FIELD-TEXT-1 step 0 (S1, 2026-11-20):** merged (#1388).
- [ice-held-frame-snapshot-1/](ice-held-frame-snapshot-1/map.md) — **ICE-HELD-FRAME-SNAPSHOT-1 step 0, revised (S1, 2026-11-20):** held Iceberg frame after same-session write vs Spark 4.1.2, 3,896 cells.
- [temp-view-cache-lazy-parse-1/](temp-view-cache-lazy-parse-1/map.md) — **TEMP-VIEW-CACHE-LAZY-PARSE-1 step 0 (S1, 2026-11-20):** cache's and UDF frame's parse vs Spark 4.1.2, 2,402 cells.
- [asof-join-1/](asof-join-1/map.md) — **ASOF-JOIN-1 step 0 (S3 proposed, 2026-11-20):** `DataFrame._joinAsOf` and `merge_asof` vs Spark 4.1.2, 3,523 main cells.
- [filter-string-escaped-quote-1/](filter-string-escaped-quote-1/) — **FILTER-STRING-ESCAPED-QUOTE-1 (S1, 2026-11-24):** step 0, 734 cells ([evidence/](filter-string-escaped-quote-1/evidence/)).
- [parquet-partition-discovery-1/](parquet-partition-discovery-1/) — **PARQUET-PARTITION-DISCOVERY-1 (S1, 2026-11-24):** step 0, 719 cells ([evidence/](parquet-partition-discovery-1/evidence/)).
- [spark-door-over-accept-syntax-1/](spark-door-over-accept-syntax-1/) — **SPARK-DOOR-OVER-ACCEPT-SYNTAX-1 (S3, 2026-11-24):** step 0, 876 door cells ([evidence/](spark-door-over-accept-syntax-1/evidence/)).
- [insert-overwrite-const-cast-1-narrow/](insert-overwrite-const-cast-1-narrow/) — **INSERT-OVERWRITE-CONST-CAST-1 (S2):** step 0 and decision table ([evidence/](insert-overwrite-const-cast-1-narrow/evidence/)).
- [groupby-const-empty-1/](groupby-const-empty-1/) — **GROUPBY-CONST-EMPTY-1 (S1, 2026-11-29):** merged (#1451) ([evidence/](groupby-const-empty-1/evidence/)).
- [gset-empty-1/](gset-empty-1/) — **GSET-EMPTY-1 (S1, 2026-11-30):** merged (#1455) ([evidence/](gset-empty-1/evidence/)).
- [store-timestamp-utc-1/](store-timestamp-utc-1/) — **STORE-TIMESTAMP-UTC-1 (S1, 2026-11-30):** merged (#1457) ([evidence/](store-timestamp-utc-1/evidence/)).
- [timestamp-ltz-explicit-cast-1/](timestamp-ltz-explicit-cast-1/) — S1.
- [date-string-parse-1/](date-string-parse-1/) — S1; machine counts in `evidence/counts.json` (delta 1, design (e): `delta1_design_e`; delta 2: `delta2`), mutants in `evidence/mutants.json`.
- [file-extension-filter-1/](file-extension-filter-1/) — **FILE-EXTENSION-FILTER-1 (S1, 2026-11-25):** merged (#1437) ([evidence/](file-extension-filter-1/evidence/)).
- [csv-json-partition-discovery-1/](csv-json-partition-discovery-1/) — **CSV-JSON-PARTITION-DISCOVERY-1 (S1, 2026-11-26):** merged ([evidence/](csv-json-partition-discovery-1/evidence/)).
- [try-cast-nonnull-field-1/](try-cast-nonnull-field-1/) — **TRY-CAST-NONNULL-FIELD-1 (S2, 2026-11-24):** merged ([evidence/](try-cast-nonnull-field-1/evidence/)).
- [make-dt-interval-overflow-1/](make-dt-interval-overflow-1/) — **MAKE-DT-INTERVAL-OVERFLOW-1 (S1, 2026-11-25):** merged (#1435) ([evidence/](make-dt-interval-overflow-1/evidence/summary.md)).
- [partitionby-null-write-1/](partitionby-null-write-1/) — **PARTITIONBY-NULL-WRITE-1 (S1, 2026-11-25):** 230-cell step 0 ([evidence/](partitionby-null-write-1/evidence/)).
- [lit-naive-datetime-1/](lit-naive-datetime-1/) — **LIT-NAIVE-DATETIME-1 (S1, 2026-11-30):** merged (#1456) ([evidence/](lit-naive-datetime-1/evidence/)).
- [datetime-pattern-parse-1/](datetime-pattern-parse-1/) — **DATETIME-PATTERN-PARSE-1 (S1, 2026-11-28):** merged ([evidence/](datetime-pattern-parse-1/evidence/)).
- [store-string-assign-1/](store-string-assign-1/) — **STORE-STRING-ASSIGN-1 + VALUES-POSITION-CAST-1 (S1, 2026-11-30):** step 1 and delta 1-2 counts (four grids, NTZ sessions, guards, given-back cells, F6, run-time NTZ class, facade, corpora, scoreboard, cost), G1's residue by cell and mutants ([evidence/](store-string-assign-1/evidence/)); the `UPDATE` part (G9-003, 2026-12-04; round 3, 2026-12-05): pins, answers, mutants (M1–M8) and full bar counts including Fable's 351 cells (DML grids, facade, scoreboard, cost) ([evidence/update/](store-string-assign-1/evidence/update/)).
- [pre-epoch-day-partition-1/](pre-epoch-day-partition-1/) — **PRE-EPOCH-DAY-PARTITION-1 and ICE-DECIMAL-WRITE-PRECISION-1 (S1, 2026-12-01):** merged ([evidence/](pre-epoch-day-partition-1/evidence/)).
- [ntz-delete-zone-shift-1/](ntz-delete-zone-shift-1/) — **NTZ-DELETE-ZONE-SHIFT-1 (S1, 2026-12-02):** grid, facade, scoreboard, cost counts and mutants ([evidence/](ntz-delete-zone-shift-1/evidence/)).
- [dml-common-expr-1/](dml-common-expr-1/) — **DML-COMMON-EXPR-1 (S2, 2026-12-02):** grid, facade, scoreboard, cost counts and mutants ([evidence/](dml-common-expr-1/evidence/)).
- [dml-struct-field-1/](dml-struct-field-1/) — **DML-STRUCT-FIELD-1 (S2, 2026-12-03):** grid, facade, scoreboard, cost counts and mutants ([evidence/](dml-struct-field-1/evidence/)).
- [cow-update-unmatched-1/](cow-update-unmatched-1/) — **COW-UPDATE-UNMATCHED-1 (S1, 2026-12-03):** grid, pins, mutants and counts ([evidence/](cow-update-unmatched-1/evidence/)).

Up: [../map.md](../map.md).
