# map — repark-iceberg/src/catalog/session_tables

## Purpose

ICE-HELD-FRAME-SNAPSHOT-1 unit 1a (2026-11-20), seat A: the session's own record of each Iceberg table it has seen,
so a held frame can be re-bound at execution as Spark 4.1.2 re-binds it (`V2TableRefreshUtil`, through its
`CachingCatalog`), with no catalog call beyond the ones the session already makes. The parent
[../map.md](../map.md) is at its size ceiling, so the module is a directory with its own map.

## Contents

- `mod.rs` —
  - `SessionTables`, a session-config extension (`with_session_tables`, installed by the Spark door's
    `frame_settings::install`): `(catalog name, identifier) → (epoch, Live(HeldTable) | Dropped)`. The epoch is a session
    counter taken at each change, so entries are ordered by what the session observed, never by another writer's
    `last-updated-ms` (Fable's Q2 change). Beside `epoch` each entry has `state_epoch`, the tick at which its table
    state last changed: it moves when a write changes the state, or writes a drop marker over a drop marker (`record` has
    no same-state case for `Dropped`), and stays when `record` keeps the entry's state instead of the result, when it writes
    a result equal to the state held, and when a refresh's `observe` writes the state held. `epoch` still moves on every
    write. **Unit 2 delta 1 (F1):** each entry also carries a `LocalEpoch`
    (`local_epoch`): `changed`, the tick of the last same-session commit, drop, create, rename or refresh, and
    `refreshed`, the tick of the last refresh. A load that sees another writer's state moves the epoch and the state,
    and carries the local epoch unchanged; a new entry starts with `changed` at its tick. The lazy cache reads it, so
    a cached fill outlives another writer's commit as Spark's does, while held frames and fresh reads still see it.
    **Delta 2 (2026-11-22, the owner's cache-shape rule):** `LocalEpoch` also carries `data`, which `record` moves
    only when the committed state's data (`same_data`: UUID, current snapshot, last snapshot-log entry; moved here
    from the lazy cache) differs from the previous entry's, and every refresh moves; a metadata-only commit moves
    `changed` and not `data`. `ticks` reads the epoch and the local epoch under one lock. A refresh whose load
    returns on the race guard still moves `changed`, `data` and `refreshed` (G4), and leaves the state and the epoch.
  - `session_catalog_provider`, called at `ReparkSession::register_iceberg_catalog_with_policy` before
    `build_iceberg_catalog_provider`: it wraps the registered handle in `SessionTablesCatalog` when the extension is
    present and the handle is one `EncryptionGuardCatalog::install` returned, so the fork schema provider's own
    `catalog` field (its `INSERT`, `DELETE`, `UPDATE`, `MERGE` execs) and the session registry (every RePark write door
    and `CALL` procedure) both commit through it (Fable's Q1 condition). Any other handle registers undecorated, as on
    main; only test catalogs take that path, since every builder returns through the guard.
  - The decorator records what `update_table`, `create_table`, `register_table`, `publish_create_table` and
    `publish_replace_table` return, a drop marker on `drop_table`, a drop marker for the old name and no entry for the
    new one on `rename_table`, and every `load_table` (Q2 (b)). The race guard: a load reads the entry's epoch before
    it starts and records only if the epoch has not moved, so a load that began before a same-session commit cannot
    put the older table back. `supersedes` (the same table UUID, and the older table's metadata file listed in the
    newer state's metadata log with the result's `last-updated-ms` as its `timestamp-ms`) is checked only in `record()`.
    Each of `update_table`, `create_table`, `register_table`, `publish_create_table` and `publish_replace_table` reads the
    entry's `state_epoch` for its name (not `epoch`) before its inner call. `record` keeps the entry's state instead of
    the result only if the entry's `state_epoch` differs from the one read and the entry supersedes the result, so two
    commit results that arrive out of order cannot put the older table back; an entry whose `state_epoch` has not moved
    since the read is replaced by the result. A load's answer from the statement memory is recorded under the epoch
    alone, never through `supersedes` (`statement.rs`). A plain reload of the same metadata location keeps the epoch;
    `refresh_load` (`REFRESH
    TABLE`, `catalog.refreshTable`) moves it even when nothing changed, as Spark re-caches. Inside a statement, `load_table` answers from the statement pin (`pinned_table`) before the session's state, `current_in_statement` does the same for a binding, and `catalog_key` is the key a catalog's pins are kept under: the guarded handle's address for a session decorator, else its own.
  - `capturing_schema`, applied once where `ReparkCatalogProvider` registers each fork schema (`present_fork_schema`,
    `unlisted_namespace_schema`), never in `schema()`: a repeated `schema()` returns the registered `Arc`, and a schema
    registered from outside (a memory schema under an Iceberg catalog, the Spark door's view wrapper) comes back as
    registered. Round 0 wrapped on every `schema()` call; the Spark door's `ensure_view_wrappers` compares the installed
    view wrapper with `Arc::ptr_eq`, so each call re-wrapped and re-registered one more `ViewSchemaProvider` and
    `CapturingSchema` layer, every Iceberg table reference walked all of them, and C-012's `|ice|` cells grew from
    about 1 ms to about 50 ms over a session (fix round 1, F0 and F1). While the fork resolves a table, the decorator
    hands the planning load to the resolving schema provider (a poll-scoped slot, never across threads), and the
    provider object is registered in a process-wide binding table (`binding`, keyed by the provider's address with a
    weak reference, swept as it grows). `rebound_clone` gives a view a clone of the provider bound in view or command
    mode. `referenced_clone` (delta 2) gives a frame built over a view, at its build, a clone bound in query mode to the
    table the session holds then: the view's provider when the state is the view's, else one built on that table
    through the shim when its schema is the view's (otherwise the view's binding stays), as Spark analyses a frame over
    a view. `rebound_provider` builds the fork's public `IcebergTableProvider::try_new` over a one-table shim catalog that
    serves only the decided table, polled once (it completes without I/O), so the re-bound scan makes no catalog call
    (Fable's Q9 carrier).
  - **The frozen epoch signature** (for TEMP-VIEW-CACHE-LAZY-PARSE-1 A1 and unit 2):
    `repark_iceberg::catalog::session_tables::table_epoch(config: &SessionConfig, catalog: &str, ident: &TableIdent)
    -> Option<u64>` (`None` when the session has no table state; `Some(0)` for a table it has not seen), and
    `SessionTables::epoch(&self, catalog: &str, ident: &TableIdent) -> u64`. It moves on every same-session commit, drop,
    create, rename, refresh, and on a load that sees a new metadata location; the delta leaves it as it was.
  - `HeldTable` is the only table type the map, the bindings, the own-plan memo and `OneTableCatalog` hold. Its field is
    private to this module, and the module mints one only from what the decorator's guarded handle returned.
  - Memory: one `Table` (its metadata `Arc`, shared with the metadata cache) per table the session has loaded, and one
    binding per live provider. The cross-read walk's resident size was not measured in this unit; the bound is the
    touched tables' metadata, which the map keeps alive past the metadata cache's eviction.
  - pins: ice-held-frame-snapshot-1/1a.
- **ENC-1 (owner, 2026-11-20): `SessionTablesCatalog` and `OneTableCatalog` are on the `impl Catalog for` allowlist of
  `tests/enc_1_gate.rs`, on three conditions.**
  1. **They wrap the guarded handle only.** `SessionTablesCatalog` holds a `GuardedCatalog`, which only
     `EncryptionGuardCatalog::guarded` mints, and only for a live handle `install` returned (the guard keeps a weak
     list of what it installed; an address match against a weak entry is the same allocation, since a weak reference
     keeps it reserved). `OneTableCatalog` holds a `HeldTable`. Test:
     `a_handle_the_guard_did_not_return_is_never_wrapped` (a raw catalog and the decorated handle itself both register
     undecorated, and the map stays empty).
  2. **A refused commit records nothing.** Every recording follows a successful inner call (`?` first). Tests, one per
     refusal the guard makes: `a_refused_snapshot_or_statistics_commit_records_nothing`,
     `a_refused_commit_on_a_handle_loaded_before_the_key_records_nothing`, `a_refused_file_write_records_nothing`,
     `a_refused_staged_create_or_replace_publish_records_nothing`; each holds the epoch, the local epoch, the entry and
     the entry count.
  3. **A map-served table behaves as a fresh guarded load.** The entry is what the guard returned, so a keyed one
     carries the guarded `FileIO`. Tests: `a_map_served_keyed_table_refuses_as_a_fresh_guarded_load_does` (the same
     refusal text from the map entry, from the shim and from a fresh load, on a data file and on a snapshot commit; the
     shim itself commits nothing) and `a_key_added_or_removed_by_a_same_session_commit_reaches_the_map_as_a_fresh_load`.
     The facade cells are the `enc_1` pairs of `python/repark/tests/iceberg/held_frame/`.
- `statement.rs` — the statement pin (`StatementPins`, `pinned_statement`): for one statement, the first state each source table and view is bound to (`pin_table`, `pin_view`), the first resolution of each temporary-view name (`pin_temp_view`), and the target's road (`pin_road`, `load_written`), so a read of the target through its own source gets the table its scan is built from. The target is excluded by catalog and identifier (`written`).
  `StatementLoads` (`known`, `keep`) is the statement's memory of each table a catalog load filled: each entry keeps the
  session's epoch read before that load (`at_epoch`, a thread-local scope around the guard's call), and `mod.rs` records
  an answer from it only while the session's record of that name has not moved since that epoch; an entry with no epoch
  is not recorded.
- `tests.rs` — over a memory catalog wrapped in a load-counting catalog under the guard: a commit through the decorated
  handle moves the state and the epoch; a load older than a commit does not put the older table back (the race
  guard); a plain reload keeps the epoch and a refresh load moves it; a load of another writer's commit (through the
  guard's handle) moves the epoch and not the local epoch, a refresh moves both local ticks and an own commit only
  `changed`; an own property commit moves `changed` and not `data`, an own data commit (one appended file) both;
  after another writer's data commit and a fresh load, an own property commit keeps `data` and `refreshed`, and a
  refresh then moves both, carried by the next commit (G5); a refresh that loses the race guard still moves
  `refreshed` and keeps the state and the epoch (G4); a one-shot gate (`held`) on the counting catalog, one of
  `Hold::{Load, Loaded, Commit, Result}`: `Load` on the next `load_table`, `Loaded` after that load has answered, `Commit`
  before the next `update_table` runs, `Result` after it has (`Commit` and `Result` also hold `register_table` and
  `publish_create_table`, as they hold `create_table` and `publish_replace_table`), with the test `a_statement_that_kept_the_table_across_a_commit_does_not_put_the_older_table_back` (the
  forward-only record); a drop records a drop marker; a provider resolved
  through the capturing schema carries its planning load; a provider built over the shim scans with no load on the
  counting catalog; and the ENC-1 tests above.
- `tests/kept.rs` — the kept-table tests (`mod kept;` in `tests.rs`) over a Hadoop bed (`hadoop_bed`, a Hadoop-layout
  warehouse on disk) or the memory bed of `tests.rs`, with the gated counting catalog: a kept table that another
  writer's commits push out of a one-entry metadata log stays out
  (`a_kept_table_stays_out_after_another_writer_pushed_it_out_of_a_one_entry_log`); a commit is recorded when it writes a
  metadata file under a name the catalog had removed, while a kept table answers during it
  (`a_commit_is_recorded_when_a_kept_table_of_a_removed_file_answers_during_it`); a commit is recorded over a record whose
  metadata log lists the commit's file with a timestamp other than the commit's own
  (`a_commit_is_recorded_over_a_record_whose_log_names_its_rewritten_file`); a kept table of a dropped and re-created
  table does not come back over the table created after it
  (`a_kept_table_of_a_dropped_table_does_not_come_back_over_the_table_created_after_it`); a commit result that arrives
  after a later commit's result leaves the later one (`a_commit_result_that_arrives_after_a_later_commits_result_leaves_the_later_one`);
  two statement-memory tests, `a_spanning_statement_records_the_table_its_existence_check_loaded` and
  `a_statement_that_created_a_table_does_not_put_the_created_state_back`; two tests moved from `tests.rs`,
  `an_answer_loaded_before_a_rollback_or_a_replace_stays_out_and_a_table_created_again_goes_in` (an answer loaded before a
  rollback or a replace stays out of the record, and a table created again after a drop goes in) and
  `a_fresh_load_follows_the_catalog_when_its_pointer_moves_back`; and six further tests:
  `a_register_of_an_earlier_file_after_another_handle_dropped_the_table_is_recorded` (a register of an earlier metadata file,
  after another handle dropped the table, is recorded),
  `a_table_kept_across_a_rollback_or_a_replace_does_not_come_back` (a statement's kept table across a rollback or a replace
  does not put its older state back over the state each one recorded),
  `a_commit_result_is_recorded_over_an_older_result_that_arrived_during_its_call` (a commit's result replaces an older
  commit's result that arrived during its call),
  `a_commit_is_recorded_over_a_removed_state_that_a_load_recorded_during_it` (a commit's result replaces a later state that
  a load recorded during the commit, after the pointer had moved back past it),
  `a_create_result_that_arrives_after_a_later_commits_result_leaves_the_later_one` (a late create result leaves a later
  commit's state in the record), and
  `a_create_result_is_recorded_over_a_drop_marker_that_a_drop_finding_nothing_left_during_it` (a create's result replaces a
  drop marker that a drop recorded during the create, although that drop found nothing to remove).
- `tests/kept/during.rs` — a child module of `kept.rs` (`mod during;`): thirteen tests over writes that land during another
  call, six on `kept`'s Hadoop bed (`hadoop_bed()`) and seven on the memory bed (`bed()` of `tests.rs`). Three record a register
  of an earlier file while a write that brings nothing newer lands during it (a result of the state held, a held-back result,
  a refresh of the state held); four keep a later commit's result when a register, replace or published-create result arrives
  after it (one register of them after a later commit rewrote the held state's file name); two record a commit over a load of
  its own state, or a refresh of its base, recorded during it; one records a commit retried after a conflict; one holds two
  session handles of one catalog name; one refuses a register over the live table; one keeps the later commit when a commit's
  own result arrives after a refresh has recorded that later commit.

Up: [../map.md](../map.md).
