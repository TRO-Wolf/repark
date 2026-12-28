# map — repark-spark/src/merge

## Purpose

MERGE INTO lowering helpers beside `../merge.rs` (IPI-19 + IPI-56, 2026-09-20).
`../merge.rs` sits exactly at the default size ceiling, so the evolution strip
and the star-sentinel rewrite live here instead of in it.

## Contents

- `column_aliases.rs` — `refuse_unsupported_merge`: a MERGE with an `OUTPUT` or `RETURNING` clause is refused, and so is a column list on its target or source (`MERGE INTO t USING src AS u(a, b)`), as Spark refuses it; `refuse_column_aliases` checks one table factor.

- `nested_assign.rs` — **WRITE-SPINE-1 step 3a round 2 (2026-10-24):** `fold_merge_clauses`
  records the doors of the MERGE's arms (`record_merge_doors`) on each path: D7 for every
  insert arm (`INSERT *` included); D8 for `UPDATE SET *` and for an assignment the fold
  resolves to a whole struct column (`folds` true, no steps: `paired_assignment_cast_sql`);
  D9 for an assignment to a field (steps: `paired_nested_cast_sql`) and for an assignment the
  fold leaves to the executor (a top-level non-struct column, cast by
  `store_assignment_cast_sql` through `store_kernel_sql`). The door is decided by the fold's
  own predicates (`resolve_target`, `folds`), not by counting name parts; without a loaded
  schema an explicit assignment records D9. Pins: `../../tests/write_door_record.rs`.
  **Round 4 (2026-10-24, orchestrator ruling on the verifier's S2):** the split is the
  paired-cast path versus the kernel path. `takes_paired_cast` makes a whole array, large or
  fixed-size list, map or struct column record D8, because the executor's
  `paired_assignment_cast_sql` casts it with no kernel; a non-container leaf column records
  D9.

- `schema_evolution.rs` — the `MERGE WITH SCHEMA EVOLUTION` pre-parse strip: a
  significant-token match on `MERGE` + `WITH` + `SCHEMA` + `EVOLUTION`
  (case-insensitive, comments and whitespace ignored), the four tokens removed
  so the rest parses as an ordinary MERGE, and a bool carried into the lowered
  plan. A plain `MERGE INTO` is never touched. File-backed tests in
  [schema_evolution/map.md](schema_evolution/map.md).
  **CONT2 (2026-12-19):** `restore_schema_evolution` puts `WITH SCHEMA EVOLUTION`
  back after the leading MERGE keyword of a statement that a text rule rewrote.
- `stars.rs` — the `UPDATE SET *` / `INSERT *` sentinel rewrite, moved here from
  `../merge.rs` untouched: a `*` in star position becomes the `STAR_SENTINEL`
  form stock sqlparser parses, and only there.
  **CONT2 (2026-12-19):** `spell_merge_stars` is the text form of the rewrite: it
  replaces each `UPDATE SET *` and `INSERT *` in place by the sentinel spelling that
  `rewrite_merge_stars` makes, so a rule that reads the statement text can parse a
  MERGE with the star forms. Both share `star_spelling`. The regression test
  awaits grouping validation so the session can resolve input names.

- `nested_assign.rs` — **ICE-STRUCT-PAIRING-1 step 3 (2026-10-14), parity row R-016:** the struct arm of `value_sql_for`, `names_match_exactly` and
  `has_required_field` are deleted: a whole struct value goes to `assignment_cast_sql`, which
  renders `__repark_store_pair__` by name under the scope's case rule in front of the leaf cast;
  a nested pair is judged by the seam. `source_field` stays: field assignment resolves its key
  with it. The star expansion's rebuild (`star_source`) and `fold_insert_values` are deleted;
  the MERGE `INSERT` projection pairs in repark-iceberg.
- `nested_assign.rs` (store cast) — **ICE-TSTZNS-WALL-1 (2026-10-10):** `assignment_cast_sql`
  picks the cast by depth: a top-level assignment takes `store_assignment_cast_sql`, which
  now names the zoned nanosecond kernel; a leaf below the top level takes
  `nested_leaf_cast_sql`, which is what main did. A nested `timestamptz_ns` leaf therefore
  stores through field assignment what it stores through every other door.
- `nested_assign.rs` + [nested_assign/](nested_assign/map.md) — **U8 WRITE-SQL PR2
  (2026-09-25):** nested struct-field assignment for the Spark door's UPDATE and MERGE. It
  lives here because `lib.rs` is at its manifest ceiling and `merge.rs` is near the file-size
  ceiling. `fold_nested_assignments` (and, through `unqualified`, the `UPDATE` store gate) resolves each SET key as Spark's field extraction does:
  a qualifier, case-insensitive names, a map value or an array-of-struct field as extraction
  steps. It refuses `FIELD_NOT_FOUND`, `INVALID_EXTRACT_BASE_FIELD_TYPE` and
  `UNEXPECTED_INPUT_TYPE` at that step. Then it aligns the statement's assignments per
  top-level column in table order, as Spark's `AssignmentUtils` does. Repeated or conflicting
  keys and a non-struct parent are collected into one
  `INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS` refusal. The first failing leaf cast throws
  `INCOMPATIBLE_DATA_FOR_TABLE.*` at once. Each affected struct is rebuilt as `named_struct`
  over `get_field` reads, with the assigned leaves cast through
  `repark_iceberg::write::update_cast::store_assignment_cast_sql`. A leaf's source type comes
  from a `SELECT (<value>) FROM <probe_from> LIMIT 0` plan. If that probe cannot plan, the
  leaf is cast unchecked and the statement fails later if the value is wrong.
  A struct-valued leaf resolves by name (`CANNOT_FIND_DATA`, `EXTRA_STRUCT_FIELDS`). Arrow's
  struct cast fills a missing field with NULL, so this check must come before the cast.
  A top-level SET key that names a struct column goes through the same by-name check
  (fix round 2, 2026-09-25), so `SET st = named_struct('q', 1, 'b', 'z')` refuses
  `CANNOT_FIND_DATA` for `st`.`a` instead of writing a NULL field, an extra field refuses
  `EXTRA_STRUCT_FIELDS`, and a reordered or re-cased value resolves by name. A top-level key
  on an atomic column is folded only when it repeats (fix round 3), so a repeated key refuses
  Spark's `Multiple assignments` text; `repeats_a_column` lets the UPDATE route raise it before
  its cast refusal.
  `fold_merge_clauses` loads the MERGE target when any UPDATE clause has a SET key or any
  INSERT clause has a column list, and applies the fold to each UPDATE clause. A star whose
  source struct differs from the target by name or order is expanded first, and struct INSERT
  values are rebuilt by name ([nested_assign/expand.rs](nested_assign/map.md), fix round 3).
  Fix round 4 (2026-09-25): `AssignmentScope.case_sensitive` carries `spark.sql.caseSensitive`
  (the UPDATE route sets it too), and `value_sql_for` then matches struct fields exactly. The
  rebuild takes `named_struct` instead of the Arrow cast when the target struct has a
  `NOT NULL` field at any depth, since Arrow's by-name struct cast refuses a nullable source
  there. A repeated key in an INSERT column list joins the nested-INSERT-key refusal as
  `Multiple assignments for '<col>': …` (`repeated_insert_keys`).
  Fix round 5 (2026-09-25): under `case_sensitive` the key lookups (`unqualified`, `resolve_key`)
  match qualifiers and columns exactly; a key whose column matches only in another case refuses
  `UNRESOLVED_COLUMN.WITH_SUGGESTION` (`resolve_target`), so `INSERT (id, ID)` no longer groups
  as a repeat. Delta 1 (2026-12-04): exports `source_field` and `unresolved_key` for `update_cast`, and routes `probe_type` through `update_cast::plan_probe`.
  The design did not reuse repark-iceberg's `resolve_nested_path`. Its path grammar is the
  ALTER one (`key` / `value` / `element` name map and list children, and its refusals are the
  ALTER texts). Spark reads the same spellings in a SET key as value extraction with other
  refusals, and the rebuild needs the Arrow types.
  **WO U9-TYPES-1 round-3 fixer (2026-09-26):** `merge_target_schema` reads the target through
  repark-iceberg `presented_arrow_schema`, so a `STRUCT<u: uuid>` field folds as `Utf8`:
  `MERGE … UPDATE SET t.s.u = s.v`, `SET t.s.u = '…'` and `SET s = s.ns` commit like Spark
  instead of refusing `Struct("u": FixedSizeBinary(16))` store-assign.
  **STRING-LITERAL-ESCAPE-1 re-verify fold (2026-09-30):** the value renders at
  `leaf_sql`, `Keyed.sql`, and `repeated_insert_keys` go through
  `render_for_reparse`, so doubled quotes survive the nested rebuild and `\'`
  parses instead of refusing.

## Pointers

- Up: [../map.md](../map.md).
- Ledger: `../../../../task/ledgers/staging/ipi-19-56-37-schema-evolution-write-ledger.md`.
