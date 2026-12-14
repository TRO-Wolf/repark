# map — task/roadmap/mid-term/cards-2026-12-11/

Three cards filed 2026-12-11: two from the MOR append measurement of the same day (the package built from `main` at `a93d0bedc`, Spark 4.1.2 and the Iceberg 1.11.0 runtime, a local hadoop catalog) and one parked unit (`to_char` and `to_varchar`). None is dispatched. The owner rated two of them on 2026-12-12 (S2 and S3) and accepted the four design leans of the parked one.

## Cards

- [STALE-HADOOP-APPEND-NO-REBASE-1](stale-hadoop-append-no-rebase-1-card-2026-12-11.md) (S2, owner 2026-12-12, not dispatched) — **card:** append after another's delete refused (`CatalogCommitConflicts`); Spark refreshes, commits. Measured Glue/S3 Tables 2026-12-14 (run 49199007538): append commits as Spark's does; refusal Hadoop-only; 0-visibility (until `REFRESH TABLE`) recorded, not rated.
- [SHOW-TBLPROPERTIES-DERIVED-ROWS-1](show-tblproperties-derived-rows-1-card-2026-12-11.md) (S3, owner 2026-12-12, not dispatched) — **card (2026-12-11):** `SHOW TBLPROPERTIES` omits the `sort-order` and `identifier-fields` rows that Spark shows; the metadata on disk is equal.
- [TO-CHAR-FORMS-1](to-char-forms-1-card-2026-12-11.md) (not rated; design decided 2026-12-12, ready to dispatch, not dispatched) — **card (2026-12-11):** the own query engine does not declare `to_char` or `to_varchar`; Spark gives them three forms by the first argument's type; the owner accepted the four design leans.

Up: [../map.md](../map.md).
