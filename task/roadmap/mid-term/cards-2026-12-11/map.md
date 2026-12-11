# map — task/roadmap/mid-term/cards-2026-12-11/

Three cards filed 2026-12-11: two from the MOR append measurement of the same day (the package built from `main` at `a93d0bedc`, Spark 4.1.2 and the Iceberg 1.11.0 runtime, a local hadoop catalog) and one parked unit (`to_char` and `to_varchar`). None is dispatched, and no rating is the owner's decision.

## Cards

- [STALE-HADOOP-APPEND-NO-REBASE-1](stale-hadoop-append-no-rebase-1-card-2026-12-11.md) (S2 proposed, not dispatched) — **card (2026-12-11):** a RePark append after another engine's delete is refused with `CatalogCommitConflicts` and commits nothing; Spark refreshes and commits (local hadoop catalog only).
- [SHOW-TBLPROPERTIES-DERIVED-ROWS-1](show-tblproperties-derived-rows-1-card-2026-12-11.md) (S3 proposed, not dispatched) — **card (2026-12-11):** `SHOW TBLPROPERTIES` omits the `sort-order` and `identifier-fields` rows that Spark shows; the metadata on disk is equal.
- [TO-CHAR-FORMS-1](to-char-forms-1-card-2026-12-11.md) (not rated, parked) — **card (2026-12-11):** the own query engine does not declare `to_char` or `to_varchar`; Spark gives them three forms by the first argument's type; four design questions are open.

Up: [../map.md](../map.md).
