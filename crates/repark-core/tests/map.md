# map — repark-core/tests

CC-4 (2026-08-30): remaining banner files condensed to the one-line rule

## Purpose

Integration tests exercising `repark-core` through its PUBLIC API only (`ReparkSession` +
the `context()` escape hatch). Unit batteries that need crate internals live in the
in-crate `<module>/tests/` files (e.g. `../src/session/tests/session.rs`); this directory is for
behavior only reachable end-to-end.

## Contents

- [it/](it/map.md) — the crate's one integration binary (`--test it`) and its module rows.

## I want to…

- Understand the trust model → `../src/sorted_view.rs` module docs.
- Add a test needing crate internals → use the module's `tests.rs`, not this directory.

## Pointers

- [../src/map.md](../src/map.md) — module inventory.
- [../../../task/se1-declared-sorted-ledger.md](../../../task/ledgers/archive/2026-08/2026-08-16-se1-declared-sorted-ledger.md)
  — the SE-1 unit ledger (probe evidence, funded ceiling).

## Debug

- Plan-pin failures: run the query with `EXPLAIN` by hand via `ReparkSession::context()`;
  small row counts change DataFusion's repartition choices — the pins use 100k rows so the
  window path is stable.
**SQM round 7 (R7-1):** `temp_view_doors.rs` gains
`a_catalog_over_the_home_refuses_the_read_spelling_too` (the READ seam — `temp_view_home` /
`resolve_temp_view_home_ref` — must refuse with the same home check as the write seam when a
catalog has taken the home over), and
`set_to_a_plain_catalog_keeps_the_write_home_and_moves_only_the_read` now also pins the read
spelling the session hands back under that `SET` plus the round-trip through
`create_or_replace_temp_view("datafusion.public.v2")` / `drop_temp_view`. That test's scope is
narrowed in prose: it is the RAW SQL body that still follows the live default; the product read
paths follow the home.
**SPARK-DOOR-TEMP-VIEW-DDL-1 fix round 3 (2026-11-02):** `temp_view_doors.rs` gains `a_digit_leading_temp_view_name_resolves_unquoted_and_an_undecidable_name_refuses`: a digit-leading name is looked up as its raw token, and an unparsable name that is not a plain token refuses (C-031, C-032, C-036).
