// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The transaction API: make changes to an existing table. A transaction can also produce new
//! manifest files.
//!
//! A basic example using the fast-append action:
//!
//! ```ignore
//! use iceberg::transaction::{ApplyTransactionAction, Transaction};
//! use iceberg::Catalog;
//!
//! // Create a transaction.
//! let tx = Transaction::new(my_table);
//!
//! // Create a `FastAppendAction` which will not rewrite or append
//! // to existing metadata. This will create a new manifest.
//! let action = tx.fast_append().add_data_files(my_data_files);
//!
//! // Apply the fast-append action to the given transaction, returning
//! // the newly updated `Transaction`.
//! let tx = action.apply(tx).unwrap();
//!
//! // End the transaction by committing to an `iceberg::Catalog`
//! // implementation. This will cause a table update to occur.
//! let table = tx
//!     .commit(&some_catalog_impl)
//!     .await
//!     .unwrap();
//! ```
//!
//! # Engine-facing action types
//!
//! Every [`Transaction`] factory method hands out a concrete action builder, and each is
//! re-exported here so an external engine can NAME it: store it in a field, pass it to a helper, or
//! use it as a trait bound.
//!
//! For row-level DML the merge-on-read commit is [`Transaction::row_delta`]. An engine writes
//! delete files with the [`writer`](crate::writer) builders, then commits them through
//! [`RowDeltaAction::add_deletes`] in one snapshot.

/// The `ApplyTransactionAction` trait provides an `apply` method
/// that allows users to apply a transaction action to a `Transaction`.
mod action;
pub use action::*;
// The write / snapshot-management action builders are re-exported next to their (private) modules so
// each type is NAMEABLE by an external engine — stored in a field, returned from a helper, or used as
// a trait bound — not merely usable via type inference off the `Transaction` factory that hands it
// out. Same rationale as the `ExpireSnapshotsAction` / `RewriteManifestsAction` re-exports below.
mod append;
pub use append::FastAppendAction;
mod cherry_pick;
pub use cherry_pick::CherryPickAction;
mod commit_backoff;
mod commit_operation;
mod commit_status;
mod delete_files;
pub use delete_files::DeleteFilesAction;
mod expire_cleanup;
mod expire_snapshots;
pub use expire_cleanup::{
    CleanupFailure, CleanupFailureKind, CleanupReport, ExpireSnapshotsCleanup,
};
// Re-exported so the action type is nameable as a return type — it is handed out by both
// `Transaction::expire_snapshots()` and `maintenance::Actions::expire_snapshots()`.
pub use expire_snapshots::ExpireSnapshotsAction;
mod manage_snapshots;
pub use manage_snapshots::ManageSnapshotsAction;
mod merge_append;
pub use merge_append::MergeAppendAction;
mod overwrite_files;
pub use overwrite_files::OverwriteFilesAction;
mod replace_partitions;
pub use replace_partitions::ReplacePartitionsAction;
mod rewrite_files;
pub use rewrite_files::RewriteFilesAction;
mod rewrite_manifests;
mod rewrite_manifests_cluster;
mod rewrite_manifests_sort;
// Re-exported so the action type is nameable as a return type — it is handed out by both
// `Transaction::rewrite_manifests()` and `maintenance::Actions::rewrite_manifests()`.
pub use rewrite_manifests::RewriteManifestsAction;
mod row_delta;
mod row_delta_fresh_dv;
pub use row_delta::RowDeltaAction;
mod snapshot;
mod staged_table;
mod to_branch;
pub use staged_table::{StagedTableMode, StagedTableTransaction};
mod sort_order;
pub use sort_order::ReplaceSortOrderAction;
mod update_location;
mod update_partition_spec;
mod update_partition_statistics;
mod update_properties;
mod update_schema;
mod update_schema_mapping;
mod update_statistics;
mod upgrade_format_version;
use std::collections::HashMap;
use std::sync::Arc;

use backon::RetryableWithContext;
use repark_iceberg_catalog::catalog::{Catalog, TableCommit, fresh_load};
use repark_iceberg_error::{Error, Result};
use repark_iceberg_format::catalog::{TableRequirement, TableUpdate};
use repark_iceberg_format::spec::{Snapshot, TableProperties};
use repark_iceberg_scan::events::{self, CreateSnapshotEvent};
use repark_iceberg_scan::table::Table;

use crate::transaction::action::BoxedTransactionAction;
use crate::transaction::commit_backoff::CommitRetryBackoff;
use crate::transaction::update_location::UpdateLocationAction;
use crate::transaction::update_partition_spec::UpdatePartitionSpecAction;
use crate::transaction::update_partition_statistics::UpdatePartitionStatisticsAction;
use crate::transaction::update_properties::UpdatePropertiesAction;
use crate::transaction::update_statistics::UpdateStatisticsAction;
use crate::transaction::upgrade_format_version::UpgradeFormatVersionAction;

/// Table transaction.
#[derive(Clone)]
pub struct Transaction {
    table: Table,
    /// The id of the table's current snapshot when this transaction was created (Java
    /// `SnapshotProducer.base.currentSnapshot()` captured at construction). This is the starting point for
    /// serializable-isolation conflict validation: an action's [`TransactionAction::validate`] enumerates the
    /// snapshots the refreshed base has that are NEWER than this id (the concurrent commits). It is captured
    /// ONCE in [`Transaction::new`] and is its OWN field precisely so it SURVIVES the staleness re-base in
    /// [`Transaction::do_commit`] (which overwrites `self.table` with the refreshed base, losing the original
    /// head). `None` means the table had no snapshots yet at transaction start.
    starting_snapshot_id: Option<i64>,
    starting_ref_snapshot_ids: HashMap<String, i64>,
    actions: Vec<BoxedTransactionAction>,
    latest_attempt_snapshot_ids: Vec<i64>,
    sent_ids: Vec<i64>,
}

impl Transaction {
    /// Creates a new transaction.
    pub fn new(table: &Table) -> Self {
        Self {
            table: table.clone(),
            starting_snapshot_id: table.metadata().current_snapshot_id(),
            starting_ref_snapshot_ids: table
                .metadata()
                .refs
                .iter()
                .map(|(name, reference)| (name.clone(), reference.snapshot_id))
                .collect(),
            actions: vec![],
            latest_attempt_snapshot_ids: vec![],
            sent_ids: vec![],
        }
    }
    fn starting_snapshot_for(&self, branch: &str) -> Option<i64> {
        self.starting_ref_snapshot_ids
            .get(branch)
            .copied()
            .or(self.starting_snapshot_id)
    }

    fn update_table_metadata(table: Table, updates: &[TableUpdate]) -> Result<Table> {
        let mut metadata_builder = table.metadata().clone().into_builder(None);
        for update in updates {
            metadata_builder = update.clone().apply(metadata_builder)?;
        }

        Ok(table.with_metadata(Arc::new(metadata_builder.build()?.metadata)))
    }

    /// Applies an [`ActionCommit`] to the given [`Table`], returning a new [`Table`] with updated metadata.
    /// Also appends any derived [`TableUpdate`]s and [`TableRequirement`]s to the provided vectors.
    fn apply(
        mut table: Table,
        mut action_commit: ActionCommit,
        existing_updates: &mut Vec<TableUpdate>,
        existing_requirements: &mut Vec<TableRequirement>,
    ) -> Result<Table> {
        let updates = action_commit.take_updates();
        let requirements = action_commit.take_requirements();
        for requirement in &requirements {
            requirement.check(Some(table.metadata()))?;
        }
        if !updates.is_empty() {
            table = Self::update_table_metadata(table, &updates)?;
        }
        existing_updates.extend(updates);
        existing_requirements.extend(requirements);
        Ok(table)
    }

    /// Sets table to a new version.
    pub fn upgrade_table_version(&self) -> UpgradeFormatVersionAction {
        UpgradeFormatVersionAction::new()
    }

    /// Update table's property.
    pub fn update_table_properties(&self) -> UpdatePropertiesAction {
        UpdatePropertiesAction::new()
    }

    /// Creates a fast append action.
    pub fn fast_append(&self) -> FastAppendAction {
        FastAppendAction::new()
    }

    /// Creates a merge-append action. It appends data files exactly like [`Self::fast_append`], then
    /// MERGES the manifest list into a minimal number of manifests. Java `MergeAppend`, which
    /// `Table.newAppend()` returns.
    ///
    /// The merge reads three table properties at commit time: `commit.manifest-merge.enabled`
    /// (default `true`; `false` behaves like a fast append), `commit.manifest.min-count-to-merge`
    /// (default 100), and `commit.manifest.target-size-bytes` (default 8 MB).
    ///
    /// Merged manifests preserve every carried-forward entry's provenance. This commit's added
    /// entries stay `Added` and re-inherit the new snapshot's sequence number. The live file set
    /// matches the equivalent fast append.
    ///
    /// **Deferred against Java:** delete-manifest merging, `appendManifest`, and the retry cache.
    pub fn merge_append(&self) -> MergeAppendAction {
        MergeAppendAction::new()
    }

    /// Creates a delete-files action (remove data files from the table by path / `DataFile`
    /// reference). Delete-by-row-filter / partition-predicate is not yet supported.
    pub fn delete_files(&self) -> DeleteFilesAction {
        DeleteFilesAction::new()
    }

    /// Creates an overwrite-files action (add data files AND remove data files in one snapshot). The
    /// recorded operation is dynamic, matching Java `BaseOverwriteFiles`: add-only → `Append`,
    /// delete-only → `Delete`, both → `Overwrite`. Opt-in filter-based concurrent-commit conflict
    /// validation is available via [`OverwriteFilesAction::validate_no_conflicting_data`]; overwrite-by-row-
    /// filter and `validateNoConflictingDeletes` are not yet supported.
    pub fn overwrite_files(&self) -> OverwriteFilesAction {
        OverwriteFilesAction::new()
    }

    /// Creates a replace-partitions action (dynamic partition overwrite). For every partition an added
    /// file belongs to, the action replaces all existing live data files in that same partition, then
    /// adds the new files, in one `Overwrite` snapshot (Java `BaseReplacePartitions`). On an unpartitioned
    /// table this is a full-table replace. Static `replaceByRowFilter` and concurrent-commit conflict
    /// validation are not yet supported.
    pub fn replace_partitions(&self) -> ReplacePartitionsAction {
        ReplacePartitionsAction::new()
    }

    /// Creates a rewrite-files action (the compaction-commit primitive): atomically replace a set of
    /// data files with a new set in one `Replace` snapshot (Java `BaseRewriteFiles`). The files to delete
    /// must be non-empty and present in the current snapshot. Rewriting DELETE files is not yet supported.
    ///
    /// **Preserving outstanding equality deletes.** By default the added files take a fresh, higher
    /// data sequence number, so an outstanding equality delete stops applying and silently
    /// resurrects rows. Call [`RewriteFilesAction::data_sequence_number`] with the max data seq of
    /// the replaced files. Without it this is the caller's responsibility, as in Java, which has no
    /// guard either.
    pub fn rewrite_files(
        &self,
        files_to_delete: impl IntoIterator<Item = repark_iceberg_format::spec::DataFile>,
        files_to_add: impl IntoIterator<Item = repark_iceberg_format::spec::DataFile>,
    ) -> RewriteFilesAction {
        RewriteFilesAction::new().rewrite_files(files_to_delete, files_to_add)
    }

    /// Creates a rewrite-manifests action: re-organize the table's manifests without changing its
    /// live data files, producing one `Operation::Replace` snapshot (Java `BaseRewriteManifests`). Use
    /// [`RewriteManifestsAction::cluster_by`] to re-group matching data manifests' live entries into new
    /// manifests (provenance preserved), and/or [`RewriteManifestsAction::add_manifest`] +
    /// [`RewriteManifestsAction::delete_manifest`] for explicit replacement. A no-op rewrite keeps every
    /// manifest as-is. The live set is identical before and after.
    ///
    /// **Deferred:** `add_manifest` on a V1 table (`FeatureUnsupported`), the parallel `scanManifestsWith`
    /// executor, and metadata-level interop with Java (this is a 🟡 unit-proven action).
    pub fn rewrite_manifests(&self) -> RewriteManifestsAction {
        RewriteManifestsAction::new()
    }

    /// Creates a row-delta action (the merge-on-read write commit): add data files AND add row-level
    /// DELETE files (position / equality / deletion vectors) in ONE snapshot (Java `BaseRowDelta`).
    /// The added delete files are written into a DELETE manifest alongside the DATA manifest, and
    /// inherit the new snapshot's sequence number so they apply to data from earlier snapshots. The
    /// recorded operation is dynamic, matching Java `BaseRowDelta`: adds-data-only → `Append`,
    /// adds-deletes-only → `Delete`, both → `Overwrite`.
    ///
    /// Added delete files are FORMAT-VERSION gated at commit: V1 rejects all deletes, V2 rejects
    /// Puffin deletion vectors, and V3 REQUIRES position deletes to be deletion vectors. Equality
    /// deletes are exempt at every version. The previous-deletes MERGE for DVs is deferred, so a DV
    /// add for a data file with a live position-scoped delete is rejected.
    pub fn row_delta(&self) -> RowDeltaAction {
        RowDeltaAction::new()
    }

    /// Creates replace sort order action.
    pub fn replace_sort_order(&self) -> ReplaceSortOrderAction {
        ReplaceSortOrderAction::new()
    }

    /// Creates a manage-snapshots action (branch/tag lifecycle, rollback, fast-forward, retention).
    pub fn manage_snapshots(&self) -> ManageSnapshotsAction {
        ManageSnapshotsAction::new()
    }
    /// Creates an expire-snapshots action: the METADATA retention semantics of Java
    /// `ExpireSnapshots`. It covers per-branch age and count retention, ref expiry where `main`
    /// never expires, unreferenced-snapshot retention, and explicit
    /// [`ExpireSnapshotsAction::expire_snapshot_id`].
    ///
    /// **THIS ACTION NEVER DELETES FILES.** Physical cleanup is the explicit post-commit step
    /// [`ExpireSnapshotsCleanup`]. Run it through [`ExpireSnapshotsCleanup::commit_and_clean`],
    /// which commits the transaction and cleans only on success.
    pub fn expire_snapshots(&self) -> ExpireSnapshotsAction {
        ExpireSnapshotsAction::new()
    }

    /// Creates a cherry-pick action: PUBLISH a staged snapshot onto `main` (write-audit-publish), mirroring
    /// Java `CherryPickOperation` (exposed in Java via `ManageSnapshots.cherrypick`). Given the id of a
    /// snapshot that exists in metadata but is not on `main` (e.g. a WAP audit job's staged snapshot), it
    /// either fast-forwards `main` to that snapshot (when its parent is the current head — no new snapshot) or
    /// replays its added (and, for a dynamic-overwrite snapshot, removed) data files into a new published
    /// snapshot tagged with `source-snapshot-id` / `published-wap-id`. Rejects an already-published snapshot,
    /// a double cherry-pick (via `source-snapshot-id`), and a duplicate `wap.id`. See
    /// [`crate::transaction::cherry_pick`] for the full contract.
    pub fn cherry_pick(&self, snapshot_id: i64) -> CherryPickAction {
        CherryPickAction::new(snapshot_id)
    }

    #[allow(missing_docs)]
    pub fn publish_changes(&self, wap_id: &str) -> PublishChangesAction {
        PublishChangesAction::new(wap_id)
    }
    /// Creates an update-partition-spec action (partition evolution: add/remove/rename fields).
    pub fn update_partition_spec(&self) -> UpdatePartitionSpecAction {
        UpdatePartitionSpecAction::new()
    }
    /// Creates an update-schema action (schema evolution: add/rename/update/delete/move columns,
    /// identifier fields, union-by-name).
    pub fn update_schema(&self) -> update_schema::UpdateSchemaAction {
        update_schema::UpdateSchemaAction::new()
    }
    /// Set the location of table
    pub fn update_location(&self) -> UpdateLocationAction {
        UpdateLocationAction::new()
    }
    /// Update the statistics of table
    pub fn update_statistics(&self) -> UpdateStatisticsAction {
        UpdateStatisticsAction::new()
    }
    /// Update the PARTITION statistics of the table (Java `Table.updatePartitionStatistics()` →
    /// `UpdatePartitionStatistics`). Set/remove [`PartitionStatisticsFile`](crate::spec::PartitionStatisticsFile)
    /// entries keyed by snapshot id; the commit attaches the table-UUID requirement (a non-snapshot
    /// metadata update). This is the partition-statistics analog of [`Self::update_statistics`].
    pub fn update_partition_statistics(&self) -> UpdatePartitionStatisticsAction {
        UpdatePartitionStatisticsAction::new()
    }

    /// Commit transaction.
    ///
    /// An [`ErrorKind::CommitStateUnknown`](crate::ErrorKind::CommitStateUnknown) outcome is never
    /// retried. It is RECONCILED by re-reading the catalog. Finding the attempt in reloaded
    /// metadata is SUCCESS. Otherwise the original error surfaces: the in-flight request may
    /// still land. A commit with no snapshot is not reconciled.
    pub async fn commit(self, catalog: &dyn Catalog) -> Result<Table> {
        if self.actions.is_empty() {
            // nothing to commit
            return Ok(self.table);
        }

        let table_props = self.table.metadata().table_properties()?;

        let backoff = Self::build_backoff(table_props);
        let attempt = self.table.file_io().attempt().cloned();
        let tx = self;

        let (tx, result) = (|mut tx: Transaction| async {
            let result = tx.do_commit(catalog).await;
            (tx, result)
        })
        .retry(backoff)
        .sleep(tokio::time::sleep)
        .context(tx)
        // An UNKNOWN-outcome commit failure is NEVER retried, even if a catalog erroneously
        // flags it retryable: retrying re-applies the actions on a refreshed base that may
        // already CONTAIN the first attempt's snapshot — the same `DataFile`s appended twice,
        // i.e. duplicate rows. The kind check (not the flag) decides, mirroring Java
        // `SnapshotProducer.commit()` (iceberg-core 1.10.0 bytecode:
        // `onlyRetryOn(CommitFailedException.class)` — class membership, not a flag — with
        // `catch (CommitStateUnknownException) { throw }` ahead of the cleanup catch). No
        // cleanup runs on this branch either: the commit path deletes nothing on failure, and
        // Java's unknown branch explicitly SKIPS the `cleanAll` that plain failures trigger.
        .when(|e| e.retryable() && e.kind() != repark_iceberg_error::ErrorKind::CommitStateUnknown)
        .await;

        let committed = match result {
            // ONLY the unknown-outcome kind is reconciled. A definite failure (e.g. a
            // CommitFailed-class conflict) proves the commit did NOT land — Java rethrows it
            // without ever invoking checkCommitStatus (`GlueTableOperations.doCommit` L162-163:
            // `catch (CommitFailedException e) { throw e; }` ahead of the reconciling catch).
            Err(error) if error.kind() == repark_iceberg_error::ErrorKind::CommitStateUnknown => {
                tx.reconcile_unknown_commit_outcome(catalog, error).await
            }
            other => other,
        };
        if committed.is_ok()
            && let Some(attempt) = &attempt
        {
            attempt.commit_landed();
        }
        committed
    }

    /// Resolve a [`ErrorKind::CommitStateUnknown`](crate::ErrorKind::CommitStateUnknown) outcome by
    /// re-reading the catalog. Java hosts `checkCommitStatus` per catalog; this fork funnels every
    /// catalog through one seam, so REST and SQL unknowns reconcile too. That is a read-only,
    /// outcome-improving divergence.
    ///
    /// - **Landed**: `Ok` with the reloaded table. No re-apply, because the commit already stands.
    /// - **Absent after a successful refresh**: the original error surfaces UNCHANGED. The
    ///   in-flight request may still land, so declaring failure invites a double commit.
    /// - **Still unknown**: the original error surfaces unchanged.
    async fn reconcile_unknown_commit_outcome(
        self,
        catalog: &dyn Catalog,
        original_error: Error,
    ) -> Result<Table> {
        if self.sent_ids.is_empty() {
            // No snapshot was attempted (metadata-only commit) — there is no client-visible
            // marker to look for, so the outcome stays unknown. (Named divergence: Java's
            // location-based check covers these; the metadata location is catalog-assigned and
            // unknown to this seam. See the `commit_status` module docs.)
            tracing::warn!(
                table = %self.table.identifier(),
                "commit outcome unknown and the attempt added no snapshot; skipping \
                 reconciliation-by-refresh (no snapshot evidence to search for)"
            );
            return Err(original_error);
        }

        // Bounded divergence: the `commit.status-check.*` knobs are read from the transaction's
        // BASE metadata, while Java reads `config.properties()` of the TO-BE-COMMITTED metadata
        // (`BaseMetastoreTableOperations.checkCommitStatus` L297-301, invoked from
        // `GlueTableOperations.doCommit` L174 with the new `TableMetadata`). Observable only when
        // a single commit both mutates those properties AND fails with an unknown outcome — the
        // check still runs, just under the pre-commit knobs.
        let config = match commit_status::StatusCheckConfig::from_properties(
            self.table.metadata().properties(),
        ) {
            Ok(config) => config,
            Err(config_error) => {
                // Surfacing the ORIGINAL unknown outcome is strictly safer than replacing it
                // with a config-parse error (Java would throw the NumberFormatException,
                // masking the may-have-landed state).
                tracing::warn!(
                    table = %self.table.identifier(),
                    ?config_error,
                    "invalid commit.status-check.* properties; surfacing the unknown commit \
                     outcome unreconciled"
                );
                return Err(original_error);
            }
        };

        match commit_status::check_commit_status_strict(
            catalog,
            self.table.identifier(),
            &self.sent_ids,
            &config,
        )
        .await
        {
            commit_status::CommitStatus::Success(reloaded) => Ok(*reloaded),
            commit_status::CommitStatus::Failure => {
                // The non-strict conversion (Java `checkCommitStatus` L71-78 / bytecode offsets
                // 11-34): strict FAILURE ⇒ UNKNOWN, "new metadata location is not current or in
                // history" — surfaced as the original unknown outcome, never as a retryable
                // failure (a pending in-flight request could still land the commit).
                tracing::warn!(
                    table = %self.table.identifier(),
                    "commit status check: the ambiguous commit is not current or in history; \
                     treating the commit state as unknown (a pending request may still land it)"
                );
                Err(original_error)
            }
            commit_status::CommitStatus::Unknown => Err(original_error),
        }
    }

    fn build_backoff(props: TableProperties) -> CommitRetryBackoff {
        CommitRetryBackoff::new(props)
    }

    async fn do_commit(&mut self, catalog: &dyn Catalog) -> Result<Table> {
        self.latest_attempt_snapshot_ids.clear();
        let refreshed = fresh_load(catalog.load_table(self.table.identifier())).await?;
        refuse_another_table_of_the_name(&self.table, &refreshed)?;
        if commit_status::rejected_attempt_landed(&refreshed, &self.sent_ids) {
            return Ok(refreshed);
        }

        // Location first (cheap string compare), then deep TableMetadata PartialEq only when
        // the catalog pointer is unchanged. Metadata files are immutable at a given location,
        // so a pointer mismatch is sufficient to re-base; a pointer match still falls through
        // to content equality as a defensive check against a malformed catalog.
        if is_transaction_base_stale(&self.table, &refreshed) {
            // current base is stale, use refreshed as base and re-apply transaction actions
            let written_with = self.table.file_io().clone();
            self.table = match written_with.attempt() {
                Some(_) => refreshed.with_file_io(written_with),
                None => refreshed,
            };
        }
        let mut current_table = self.table.clone();
        let mut existing_updates: Vec<TableUpdate> = vec![];
        let mut existing_requirements: Vec<TableRequirement> = vec![];

        // Serializable-isolation conflict validation (Java `SnapshotProducer.validate`): run each action's
        // `validate` against the REFRESHED base BEFORE re-applying any updates. `current_table` here is the
        // refreshed base, so an action can enumerate the snapshots it has that are newer than
        // `starting_snapshot_id` (the concurrent commits) and reject conflicts. A validation failure is
        // non-retryable, so it propagates out of the retry loop instead of looping (Java's
        // non-retryable `ValidationException`). The default `validate` is a no-op, so opt-out actions skip it.
        for action in &self.actions {
            let starting = self.starting_snapshot_for(action.target_ref());
            Arc::clone(action)
                .validate(starting, &current_table)
                .await?;
        }
        for action in &self.actions {
            let action_commit = Arc::clone(action).commit(&current_table).await?;
            // apply action commit to current_table
            current_table = Self::apply(
                current_table,
                action_commit,
                &mut existing_updates,
                &mut existing_requirements,
            )?;
        }
        if existing_updates.is_empty() {
            return Ok(current_table);
        }
        // Capture, BEFORE `existing_updates` is moved into the commit, the snapshots added by
        // this commit — one `CreateSnapshotEvent` is fired per `AddSnapshot` AFTER the commit
        // succeeds (Java `SnapshotProducer.notifyListeners`, called from `commit()` once
        // `ops.commit` returns). A property/schema-only commit adds no `AddSnapshot`, so it fires
        // nothing; a commit may add more than one. The table name is captured for the same reason.
        let table_name = self.table.identifier().to_string();
        let added_snapshots: Vec<Snapshot> = existing_updates
            .iter()
            .filter_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot.clone()),
                _ => None,
            })
            .collect();

        self.latest_attempt_snapshot_ids = added_snapshots
            .iter()
            .map(|snapshot| snapshot.snapshot_id())
            .collect();
        self.sent_ids.extend(&self.latest_attempt_snapshot_ids);

        let table_commit = TableCommit::builder()
            .ident(self.table.identifier().to_owned())
            .updates(existing_updates)
            .requirements(existing_requirements)
            // The base the commit was built (and re-applied) against — `self.table` is the refreshed
            // base after the staleness check above. An in-process catalog uses this for its
            // location-CAS; on a conflict the retry reloads, advancing this to the winner's location
            // so the next attempt's CAS matches (Java `BaseMetastoreTableOperations.commit` retry).
            .base_metadata_location(self.table.metadata_location().map(str::to_string))
            // Metastore catalogs (Glue / S3 Tables) may reuse this base and skip a second full
            // TableMetadata object-store read when the service pointer still matches
            // `base_metadata_location`. OCC still goes through version token / location CAS.
            .base_table(Some(self.table.clone()))
            .build();

        let attempt = self.table.file_io().attempt().cloned();
        if let Some(attempt) = &attempt {
            attempt.commit_sent();
        }
        let committed = catalog
            .update_table(table_commit)
            .await
            .inspect_err(|error| {
                if let Some(attempt) = &attempt
                    && (error.kind() == repark_iceberg_error::ErrorKind::CatalogCommitConflicts
                        || error.nothing_committed())
                {
                    attempt.commit_refused();
                }
            })?;

        // Notify listeners ONLY after the commit succeeded (Java fires from `commit()` after
        // `ops.commit`). BEST-EFFORT: a notification failure must NEVER fail a committed
        // transaction (Java wraps the call in a try/catch that only logs). Each per-snapshot
        // dispatch is isolated with `catch_unwind`, so a panicking listener is contained and the
        // commit still returns `Ok` — but the panic is NOT swallowed silently: a `tracing::warn`
        // records it (Java's best-effort `LOG.warn`). See the `events` module docs.
        for snapshot in &added_snapshots {
            let operation = snapshot.summary().operation.as_str().to_string();
            // Java's `CreateSnapshotEvent.summary()` is the in-memory `snapshot.summary()` map,
            // which EXCLUDES the `operation` key: `SnapshotProducer.summary(TableMetadata)` /
            // `SnapshotSummary.Builder.build()` build only the `total-*` / `added-*` /
            // `changed-partition-count` keys (no `operation` put), and `SnapshotParser.fromJson`
            // extracts `operation` to a separate field, skipping the summary `ImmutableMap`. Java
            // carries `operation` only via the separate `CreateSnapshotEvent.operation()` accessor.
            // Rust mirrors this exactly: `additional_properties` is that operation-free map, and the
            // typed `operation` field is the `operation()` accessor — so pass it through unchanged.
            let summary = snapshot.summary().additional_properties.clone();
            let event = CreateSnapshotEvent::new(
                table_name.clone(),
                operation,
                snapshot.snapshot_id(),
                snapshot.sequence_number(),
                summary,
            );
            let dispatch = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                events::notify_all(&event);
            }));
            if dispatch.is_err() {
                // A listener panicked. The commit already succeeded and MUST still return `Ok`
                // (Java's best-effort try/catch); we only record the failure. The panic payload is
                // deliberately NOT logged — it could carry caller data — so the message is generic
                // and the structured fields are the (non-sensitive) snapshot identifiers.
                tracing::warn!(
                    snapshot_id = snapshot.snapshot_id(),
                    sequence_number = snapshot.sequence_number(),
                    operation = %event.operation(),
                    table_name = %table_name,
                    "a listener panicked during CreateSnapshotEvent dispatch; the commit still \
                     succeeded (best-effort notification, panic contained)"
                );
            }
        }

        Ok(committed)
    }
}

fn refuse_another_table_of_the_name(started_on: &Table, refreshed: &Table) -> Result<()> {
    let in_one_directory = refreshed
        .metadata_location()
        .is_some_and(staged_table::hadoop_staged_location);
    let (current, found) = (started_on.metadata().uuid(), refreshed.metadata().uuid());
    if current == found || !in_one_directory {
        return Ok(());
    }
    Err(Error::new(
        repark_iceberg_error::ErrorKind::DataInvalid,
        format!(
            "Table UUID does not match: current={current} != refreshed={found}. Table {} was \
             dropped and created again while this change was prepared",
            refreshed.identifier()
        ),
    ))
}

/// Whether a transaction must re-base onto a catalog refresh before re-applying actions.
///
/// Compares `metadata_location` first (cheap) and only falls through to deep
/// [`TableMetadata`](crate::spec::TableMetadata) equality when the pointer is unchanged.
/// Exported for unit pins; production use is only inside [`Transaction::do_commit`].
pub(crate) fn is_transaction_base_stale(
    current: &repark_iceberg_scan::table::Table,
    refreshed: &repark_iceberg_scan::table::Table,
) -> bool {
    current.metadata_location() != refreshed.metadata_location()
        || current.metadata() != refreshed.metadata()
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::HashMap;
    use std::fs::File;
    use std::io::BufReader;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use repark_iceberg_catalog::catalog::{Catalog, MockCatalog};
    use repark_iceberg_error::{Error, ErrorKind};
    use repark_iceberg_format::catalog::{TableCreation, TableIdent};
    use repark_iceberg_format::spec::TableMetadata;
    use repark_iceberg_io::FileIO;
    use repark_iceberg_scan::table::Table;

    use crate::transaction::{ApplyTransactionAction, Transaction};
    pub(crate) mod output_spec_id_tests;
    pub fn make_v1_table() -> Table {
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV1Valid.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        Table::builder()
            .metadata(resp)
            .metadata_location("s3://bucket/test/location/metadata/v1.json".to_string())
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .build()
            .unwrap()
    }

    pub fn make_v2_table() -> Table {
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV2Valid.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        Table::builder()
            .metadata(resp)
            .metadata_location("s3://bucket/test/location/metadata/v1.json".to_string())
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .build()
            .unwrap()
    }

    pub fn make_v2_minimal_table() -> Table {
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV2ValidMinimal.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        Table::builder()
            .metadata(resp)
            .metadata_location("s3://bucket/test/location/metadata/v1.json".to_string())
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .build()
            .unwrap()
    }

    /// Create a fresh table in `catalog` from a minimal-metadata template (the shared body of
    /// [`make_v2_minimal_table_in_catalog`] / [`make_v3_minimal_table_in_catalog`]). The
    /// V2ValidMinimal and V3ValidMinimal templates carry the SAME schema fields (x/y/z longs;
    /// V3's `x` additionally has `initial-default`/`write-default` = 1, irrelevant to tests that
    /// write x explicitly) and the IDENTICAL partition spec (`identity(x)`), so a test can pick
    /// the format version its delete content requires (V2 ⇒ parquet position deletes, V3 ⇒
    /// deletion vectors — the `validateDeleteFileForVersion` gate) without changing any fixture
    /// data.
    async fn make_minimal_table_in_catalog(
        catalog: &impl Catalog,
        metadata_template: &str,
        format_version: repark_iceberg_format::spec::FormatVersion,
    ) -> Table {
        let table_ident =
            TableIdent::from_strs([format!("ns1-{}", uuid::Uuid::new_v4()), "test1".to_string()])
                .unwrap();

        catalog
            .create_namespace(table_ident.namespace(), HashMap::new())
            .await
            .unwrap();

        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            metadata_template
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let base_metadata = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        let table_creation = TableCreation::builder()
            .schema((**base_metadata.current_schema()).clone())
            .partition_spec((**base_metadata.default_partition_spec()).clone())
            .sort_order((**base_metadata.default_sort_order()).clone())
            .name(table_ident.name().to_string())
            .format_version(format_version)
            .build();

        catalog
            .create_table(table_ident.namespace(), table_creation)
            .await
            .unwrap()
    }

    /// A fresh V2 table in `catalog` — the fixture for tests that commit PARQUET position deletes
    /// (V3 requires deletion vectors instead: Java `validateDeleteFileForVersion`, "Must use DVs
    /// for position deletes in V3"). Same schema/spec as the V3 fixture.
    pub(crate) async fn make_v2_minimal_table_in_catalog(catalog: &impl Catalog) -> Table {
        make_minimal_table_in_catalog(
            catalog,
            "TableMetadataV2ValidMinimal.json",
            repark_iceberg_format::spec::FormatVersion::V2,
        )
        .await
    }

    pub(crate) async fn make_v3_minimal_table_in_catalog(catalog: &impl Catalog) -> Table {
        make_minimal_table_in_catalog(
            catalog,
            "TableMetadataV3ValidMinimal.json",
            repark_iceberg_format::spec::FormatVersion::V3,
        )
        .await
    }

    /// Pin: location-first stale check re-bases when the catalog pointer moved, without needing
    /// deep metadata content to differ (metadata files are immutable at a given location).
    #[test]
    fn test_is_transaction_base_stale_location_first() {
        let current = make_v2_table();
        let same_location = current.clone();
        assert!(
            !super::is_transaction_base_stale(&current, &same_location),
            "identical table is not stale"
        );

        let moved = current
            .clone()
            .with_metadata_location("s3://bucket/test/location/metadata/v2-moved.json".to_string());
        assert!(
            super::is_transaction_base_stale(&current, &moved),
            "a moved metadata_location must mark the base stale before any deep PartialEq"
        );
    }

    /// Pin: same catalog pointer + divergent TableMetadata content still forces re-base.
    /// Without this arm, Transaction would ship a stale in-memory base as `base_table` and
    /// metastore catalogs would ReuseProvided (location match) — silent wrong apply under a
    /// malformed catalog that rewrote metadata in place.
    #[test]
    fn test_is_transaction_base_stale_same_location_content_diverges() {
        // Fixtures intentionally share the same metadata_location string with different content.
        let v1 = make_v1_table();
        let v2 = make_v2_table();
        assert_eq!(
            v1.metadata_location(),
            v2.metadata_location(),
            "fixture precondition: same pointer string, different content"
        );
        assert_ne!(
            v1.metadata(),
            v2.metadata(),
            "fixture precondition: content must differ"
        );
        assert!(
            super::is_transaction_base_stale(&v1, &v2),
            "equal location + divergent content must mark the base stale"
        );
    }

    /// Pin: `do_commit` always ships `base_metadata_location` + `base_table` for the refreshed
    /// base so metastore catalogs can ReuseProvided without a second metadata JSON load.
    /// Dropping either field silently forces FullLoad or (worse) reuses a wrong base.
    #[tokio::test]
    async fn test_do_commit_ships_base_table_matching_base_metadata_location() {
        let table = setup_test_table("1");
        let expected_location = table
            .metadata_location()
            .expect("fixture table has metadata_location")
            .to_string();

        let mut mock_catalog = MockCatalog::new();
        let load_table = table.clone();
        mock_catalog
            .expect_load_table()
            .times(1)
            .returning_st(move |_| {
                let t = load_table.clone();
                Box::pin(async move { Ok(t) })
            });

        let expected_for_assert = expected_location.clone();
        let return_table = table.clone();
        mock_catalog
            .expect_update_table()
            .times(1)
            .withf(move |commit| {
                let base_loc = commit.base_metadata_location();
                let provided = commit.base_table();
                base_loc == Some(expected_for_assert.as_str())
                    && provided.is_some_and(|t| {
                        t.metadata_location() == Some(expected_for_assert.as_str())
                    })
            })
            .returning_st(move |_commit| {
                let out = return_table.clone();
                Box::pin(async move { Ok(out) })
            });

        let tx = create_test_transaction(&table);
        let result = tx.commit(&mock_catalog).await;
        assert!(
            result.is_ok(),
            "commit with base_table payload must succeed: {result:?}"
        );
    }

    /// Helper function to create a test table with retry properties
    pub(super) fn setup_test_table(num_retries: &str) -> Table {
        let table = make_v2_table();

        // Set retry properties
        let mut props = HashMap::new();
        props.insert("commit.retry.min-wait-ms".to_string(), "10".to_string());
        props.insert("commit.retry.max-wait-ms".to_string(), "100".to_string());
        props.insert(
            "commit.retry.total-timeout-ms".to_string(),
            "1000".to_string(),
        );
        props.insert(
            "commit.retry.num-retries".to_string(),
            num_retries.to_string(),
        );

        // Update table properties
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .set_properties(props)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        table.with_metadata(Arc::new(metadata))
    }

    /// Helper function to create a transaction with a simple update action
    fn create_test_transaction(table: &Table) -> Transaction {
        let tx = Transaction::new(table);
        tx.update_table_properties()
            .set("test.key".to_string(), "test.value".to_string())
            .apply(tx)
            .unwrap()
    }

    /// Helper function to set up a mock catalog with retryable errors
    fn setup_mock_catalog_with_retryable_errors(
        success_after_attempts: Option<u32>,
        expected_calls: usize,
    ) -> MockCatalog {
        let mut mock_catalog = MockCatalog::new();

        mock_catalog
            .expect_load_table()
            .returning_st(|_| Box::pin(async move { Ok(make_v2_table()) }));

        let attempts = AtomicU32::new(0);
        mock_catalog
            .expect_update_table()
            .times(expected_calls)
            .returning_st(move |_| {
                if let Some(success_after_attempts) = success_after_attempts {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    if attempts.load(Ordering::SeqCst) <= success_after_attempts {
                        Box::pin(async move {
                            Err(
                                Error::new(ErrorKind::CatalogCommitConflicts, "Commit conflict")
                                    .with_retryable(true),
                            )
                        })
                    } else {
                        Box::pin(async move { Ok(make_v2_table()) })
                    }
                } else {
                    // Always fail with retryable error
                    Box::pin(async move {
                        Err(
                            Error::new(ErrorKind::CatalogCommitConflicts, "Commit conflict")
                                .with_retryable(true),
                        )
                    })
                }
            });

        mock_catalog
    }

    /// Helper function to set up a mock catalog with non-retryable error
    fn setup_mock_catalog_with_non_retryable_error() -> MockCatalog {
        let mut mock_catalog = MockCatalog::new();

        mock_catalog
            .expect_load_table()
            .returning_st(|_| Box::pin(async move { Ok(make_v2_table()) }));

        mock_catalog
            .expect_update_table()
            .times(1) // Should only be called once since error is not retryable
            .returning_st(move |_| {
                Box::pin(async move {
                    Err(Error::new(ErrorKind::Unexpected, "Non-retryable error")
                        .with_retryable(false))
                })
            });

        mock_catalog
    }

    #[tokio::test]
    async fn test_commit_retryable_error() {
        // Create a test table with retry properties
        let table = setup_test_table("3");

        // Create a transaction with a simple update action
        let tx = create_test_transaction(&table);

        // Create a mock catalog that fails twice then succeeds
        let mock_catalog = setup_mock_catalog_with_retryable_errors(Some(2), 3);

        // Commit the transaction
        let result = tx.commit(&mock_catalog).await;

        // Verify the result
        assert!(result.is_ok(), "Transaction should eventually succeed");
    }

    #[tokio::test]
    async fn test_commit_non_retryable_error() {
        // Create a test table with retry properties
        let table = setup_test_table("3");

        // Create a transaction with a simple update action
        let tx = create_test_transaction(&table);

        // Create a mock catalog that fails with non-retryable error
        let mock_catalog = setup_mock_catalog_with_non_retryable_error();

        // Commit the transaction
        let result = tx.commit(&mock_catalog).await;

        // Verify the result
        assert!(result.is_err(), "Transaction should fail immediately");
        if let Err(err) = result {
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), "Non-retryable error");
            assert!(!err.retryable(), "Error should not be retryable");
        }
    }

    /// Risk: an UNKNOWN-outcome commit failure is either auto-RETRIED, which re-applies the action
    /// on a base that already contains attempt one's snapshot and duplicates the rows, or surfaced
    /// unresolved, which forces manual reconciliation for a commit that succeeded. Java retries only
    /// `CommitFailedException`, rethrows `CommitStateUnknownException`, and reconciles it by
    /// re-reading the catalog.
    ///
    /// Pins, on the observable post-commit state of a real in-memory catalog:
    ///
    /// 1. NO retry and NO re-apply: exactly one `update_table` call, and the commit resolves `Ok`.
    ///    Either mutation makes the call count 2 and doubles the snapshot.
    /// 2. The table is not double-committed: one new snapshot, and the file appears exactly once.
    /// 3. NO cleanup ran on the unknown branch: the attempt's manifest list and manifests are still
    ///    readable. Java skips `cleanAll` here, and this path must not introduce deletion.
    /// 4. The reconciliation is observable: exactly one extra `load_table`.
    #[tokio::test]
    async fn test_unknown_outcome_landed_commit_reconciles_to_success_without_reapply() {
        use repark_iceberg_catalog::catalog::memory::fixtures::new_memory_catalog;
        use repark_iceberg_format::spec::{
            DataContentType, DataFileBuilder, DataFileFormat, Literal, Struct,
        };

        let memory_catalog = Arc::new(new_memory_catalog().await);
        let table =
            crate::transaction::tests::make_v2_minimal_table_in_catalog(memory_catalog.as_ref())
                .await;

        // Enable fast retries so a MUTATED gate (unknown treated as retryable) genuinely loops
        // and turns assertions 1 and 2 red.
        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set("commit.retry.num-retries".to_string(), "3".to_string())
            .set("commit.retry.min-wait-ms".to_string(), "1".to_string())
            .set("commit.retry.max-wait-ms".to_string(), "5".to_string())
            .apply(tx)
            .expect("apply retry properties");
        let table = tx
            .commit(memory_catalog.as_ref())
            .await
            .expect("commit retry properties");
        let base_snapshot_count = table.metadata().snapshots().len();

        // A mock catalog that DELEGATES to the real memory catalog: `update_table` durably
        // applies the commit, then reports the outcome as UNKNOWN (the "response lost after the
        // request landed" shape). `load_table` delegates so a (mutated-in) retry would refresh
        // onto the already-committed base.
        let mut mock_catalog = MockCatalog::new();
        let load_calls = Arc::new(AtomicU32::new(0));
        let load_calls_in_mock = Arc::clone(&load_calls);
        let load_delegate = Arc::clone(&memory_catalog);
        mock_catalog.expect_load_table().returning_st(move |ident| {
            load_calls_in_mock.fetch_add(1, Ordering::SeqCst);
            let catalog = Arc::clone(&load_delegate);
            let ident = ident.clone();
            Box::pin(async move { catalog.load_table(&ident).await })
        });
        let update_calls = Arc::new(AtomicU32::new(0));
        let update_calls_in_mock = Arc::clone(&update_calls);
        let update_delegate = Arc::clone(&memory_catalog);
        mock_catalog
            .expect_update_table()
            .returning_st(move |commit| {
                let catalog = Arc::clone(&update_delegate);
                let calls = Arc::clone(&update_calls_in_mock);
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    // The update DURABLY LANDS in the catalog...
                    let _committed = catalog.update_table(commit).await?;
                    // ...but the response NEVER reaches the client (every attempt, so a
                    // mutated-in retry both double-commits observably and still ends unknown).
                    Err(Error::new(
                        ErrorKind::CommitStateUnknown,
                        "connection reset after the update request was sent; the commit \
                         state is unknown",
                    ))
                })
            });

        let appended_file_path = "test/unknown-outcome-42.parquet".to_string();
        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(appended_file_path.clone())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(42)
            .partition(Struct::from_iter([Some(Literal::long(0))]))
            .partition_spec_id(0)
            .build()
            .expect("build data file");

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![data_file]);
        let tx = action.apply(tx).expect("apply fast append");
        let returned_table = tx.commit(&mock_catalog).await.expect(
            "a durably-landed unknown-outcome commit must reconcile to SUCCESS \
             (Java CommitStatus.SUCCESS swallows the persist failure)",
        );

        // 1. + 4. Exactly one attempt, resolved by reconciliation — not by a retry.
        assert_eq!(
            update_calls.load(Ordering::SeqCst),
            1,
            "the unknown-outcome failure must NOT be retried or re-applied \
             (a second update_table is the double-commit corruption)"
        );
        assert_eq!(
            load_calls.load(Ordering::SeqCst),
            2,
            "reconciliation must be observable: do_commit's refresh + exactly ONE status-check \
             re-read (a successful refresh DECIDES — Java Tasks retries only thrown failures)"
        );

        // The RETURNED table is the reloaded state proving the commit landed.
        assert_eq!(
            returned_table.metadata().snapshots().len(),
            base_snapshot_count + 1,
            "the caller must receive the committed table (one new snapshot, committed once)"
        );

        // 2. + 3. The observable catalog state: the attempt landed exactly once, and its files
        // were NOT cleaned up (the manifest list and manifest still load).
        let committed_table = memory_catalog
            .load_table(table.identifier())
            .await
            .expect("load committed table");
        assert_eq!(
            committed_table.metadata().snapshots().len(),
            base_snapshot_count + 1,
            "exactly ONE new snapshot: the durably-landed attempt, committed once"
        );
        let manifest_list = committed_table
            .metadata()
            .current_snapshot()
            .expect("the durably-landed snapshot is current")
            .load_manifest_list(committed_table.file_io(), committed_table.metadata())
            .await
            .expect("no cleanup may run on the unknown branch: the manifest list must survive");
        assert_eq!(manifest_list.entries().len(), 1);
        let manifest = manifest_list.entries()[0]
            .load_manifest(committed_table.file_io())
            .await
            .expect("no cleanup may run on the unknown branch: the manifest must survive");
        let appended_entry_count = manifest
            .entries()
            .iter()
            .filter(|entry| entry.data_file().file_path() == appended_file_path)
            .count();
        assert_eq!(
            appended_entry_count, 1,
            "the appended file must appear exactly ONCE (twice = the duplicate-rows corruption)"
        );
    }

    /// Risk (GAP_MATRIX row R157, defense-in-depth): the retry gate trusts the `retryable` FLAG
    /// alone, so an unknown-outcome error a catalog erroneously marked retryable gets re-applied
    /// (the duplicate-commit footgun). Java decides by CLASS (`onlyRetryOn(CommitFailedException
    /// .class)`), never by a flag — the Rust gate must likewise refuse to retry on the KIND, even
    /// when the flag says retryable. `.times(1)` makes a second attempt fail the test.
    /// (The transaction is property-only, so reconciliation-by-refresh is skipped — no snapshot
    /// evidence — and the unknown error surfaces directly; the pin here is the retry GATE.)
    #[tokio::test]
    async fn test_unknown_outcome_not_retried_even_if_flagged_retryable() {
        let table = setup_test_table("3");
        let tx = create_test_transaction(&table);

        let mut mock_catalog = MockCatalog::new();
        mock_catalog
            .expect_load_table()
            .returning_st(|_| Box::pin(async move { Ok(make_v2_table()) }));
        mock_catalog
            .expect_update_table()
            .times(1) // a retry (second call) fails the expectation
            .returning_st(|_| {
                Box::pin(async move {
                    Err(Error::new(
                        ErrorKind::CommitStateUnknown,
                        "ambiguous outcome erroneously flagged retryable",
                    )
                    .with_retryable(true))
                })
            });

        let error = tx
            .commit(&mock_catalog)
            .await
            .expect_err("the unknown-outcome error must surface");
        assert_eq!(error.kind(), ErrorKind::CommitStateUnknown);
    }

    /// Shared fixture for the reconciliation scenarios: a fresh V2 table in a real in-memory
    /// catalog, plus the data file the transaction under test appends.
    async fn setup_reconciliation_table(
        memory_catalog: &impl Catalog,
    ) -> (Table, repark_iceberg_format::spec::DataFile, String) {
        use repark_iceberg_format::spec::{
            DataContentType, DataFileBuilder, DataFileFormat, Literal, Struct,
        };

        let table = make_v2_minimal_table_in_catalog(memory_catalog).await;
        let appended_file_path = "test/reconcile-me-7.parquet".to_string();
        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(appended_file_path.clone())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(7)
            .partition(Struct::from_iter([Some(Literal::long(0))]))
            .partition_spec_id(0)
            .build()
            .expect("build data file");
        (table, data_file, appended_file_path)
    }

    /// Risk: a landed check that compares only the CURRENT snapshot pointer reads a commit BURIED
    /// under a third-party commit as absent, so the caller is told "unknown" for a commit that
    /// succeeded. Java searches the metadata-log history for exactly this window. The Rust
    /// equivalent searches the reloaded snapshot SET for the attempted snapshot id.
    ///
    /// Shape: `update_table` durably lands, then a CONCURRENT writer commits another fast-append on
    /// top before the lost response is reconciled. The reloaded pointer is the concurrent writer's
    /// snapshot and ours is its parent, and the commit must still resolve LANDED with no re-apply.
    #[tokio::test]
    async fn test_unknown_outcome_commit_buried_by_concurrent_writer_still_reconciles_landed() {
        use repark_iceberg_catalog::catalog::memory::fixtures::new_memory_catalog;
        use repark_iceberg_format::spec::{
            DataContentType, DataFileBuilder, DataFileFormat, Literal, Struct,
        };

        let memory_catalog = Arc::new(new_memory_catalog().await);
        let (table, data_file, appended_file_path) =
            setup_reconciliation_table(memory_catalog.as_ref()).await;
        let base_snapshot_count = table.metadata().snapshots().len();

        let concurrent_file_path = "test/concurrent-writer-9.parquet".to_string();

        let mut mock_catalog = MockCatalog::new();
        let load_delegate = Arc::clone(&memory_catalog);
        mock_catalog.expect_load_table().returning_st(move |ident| {
            let catalog = Arc::clone(&load_delegate);
            let ident = ident.clone();
            Box::pin(async move { catalog.load_table(&ident).await })
        });
        let update_calls = Arc::new(AtomicU32::new(0));
        let update_calls_in_mock = Arc::clone(&update_calls);
        let update_delegate = Arc::clone(&memory_catalog);
        let concurrent_path_in_mock = concurrent_file_path.clone();
        mock_catalog
            .expect_update_table()
            .returning_st(move |commit| {
                let catalog = Arc::clone(&update_delegate);
                let calls = Arc::clone(&update_calls_in_mock);
                let concurrent_path = concurrent_path_in_mock.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    // OUR update durably lands...
                    let committed = catalog.update_table(commit).await?;
                    // ...then a THIRD-PARTY writer commits on top of it (through the real
                    // catalog), moving the current pointer past our snapshot...
                    let concurrent_file = DataFileBuilder::default()
                        .content(DataContentType::Data)
                        .file_path(concurrent_path)
                        .file_format(DataFileFormat::Parquet)
                        .file_size_in_bytes(100)
                        .record_count(9)
                        .partition(Struct::from_iter([Some(Literal::long(0))]))
                        .partition_spec_id(0)
                        .build()
                        .expect("build concurrent data file");
                    let concurrent_tx = Transaction::new(&committed);
                    let concurrent_tx = concurrent_tx
                        .fast_append()
                        .add_data_files(vec![concurrent_file])
                        .apply(concurrent_tx)
                        .expect("apply concurrent fast append");
                    concurrent_tx
                        .commit(catalog.as_ref())
                        .await
                        .expect("the concurrent writer's commit must succeed");
                    // ...and only OUR response is lost.
                    Err(Error::new(
                        ErrorKind::CommitStateUnknown,
                        "response lost after the update request landed",
                    ))
                })
            });

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![data_file]);
        let tx = action.apply(tx).expect("apply fast append");
        let returned_table = tx.commit(&mock_catalog).await.expect(
            "a landed commit buried under a concurrent writer must still reconcile LANDED \
             (Java searches history, not only the current pointer)",
        );

        assert_eq!(
            update_calls.load(Ordering::SeqCst),
            1,
            "resolving LANDED must not re-apply the transaction"
        );
        // The returned table is the CURRENT state: both commits present.
        assert_eq!(
            returned_table.metadata().snapshots().len(),
            base_snapshot_count + 2,
            "ours + the concurrent writer's snapshot must both be present"
        );
        // Live-set pin on the returned table's CURRENT snapshot: the appended file appears
        // exactly once (no duplicate re-apply), alongside the concurrent writer's file — which
        // also proves the current pointer moved PAST our snapshot.
        let manifest_list = returned_table
            .metadata()
            .current_snapshot()
            .expect("current snapshot")
            .load_manifest_list(returned_table.file_io(), returned_table.metadata())
            .await
            .expect("load manifest list");
        let mut our_file_count = 0usize;
        let mut concurrent_file_count = 0usize;
        for manifest_file in manifest_list.entries() {
            let manifest = manifest_file
                .load_manifest(returned_table.file_io())
                .await
                .expect("load manifest");
            for entry in manifest.entries() {
                if entry.data_file().file_path() == appended_file_path {
                    our_file_count += 1;
                } else if entry.data_file().file_path() == concurrent_file_path {
                    concurrent_file_count += 1;
                }
            }
        }
        assert_eq!(
            our_file_count, 1,
            "our appended file must appear exactly ONCE in the live set"
        );
        assert_eq!(
            concurrent_file_count, 1,
            "the current snapshot must be the concurrent writer's (pointer moved past ours)"
        );
    }

    /// Risk (GAP_MATRIX row R157 reconciliation): an ABSENT commit — the refresh succeeded and
    /// the attempted snapshot is NOT in the reloaded metadata — is resolved as landed (silent
    /// data loss reported as success) or as a retryable failure (the double-commit window: the
    /// still-in-flight request may land AFTER the check, and a retry then applies the commit
    /// twice). Java 1.10.0's production path (`BaseMetastoreOperations.checkCommitStatus`
    /// L71-78, bytecode offsets 11-34 — the only variant called from `GlueTableOperations`/
    /// `DynamoDbTableOperations`) converts strict-FAILURE to UNKNOWN: the outcome surfaces as
    /// `CommitStateUnknownException(persistFailure)` with the ORIGINAL failure as cause.
    ///
    /// Pins: NOT Ok, kind stays `CommitStateUnknown` (never a retryable failure kind), the
    /// ORIGINAL error message surfaces, and the deciding refresh happens exactly once (a
    /// successful read DECIDES — no absent-polling).
    #[tokio::test]
    async fn test_unknown_outcome_absent_commit_surfaces_unknown_never_success_or_retry() {
        use repark_iceberg_catalog::catalog::memory::fixtures::new_memory_catalog;

        let memory_catalog = Arc::new(new_memory_catalog().await);
        let (table, data_file, _) = setup_reconciliation_table(memory_catalog.as_ref()).await;

        let mut mock_catalog = MockCatalog::new();
        let load_calls = Arc::new(AtomicU32::new(0));
        let load_calls_in_mock = Arc::clone(&load_calls);
        let load_delegate = Arc::clone(&memory_catalog);
        mock_catalog.expect_load_table().returning_st(move |ident| {
            load_calls_in_mock.fetch_add(1, Ordering::SeqCst);
            let catalog = Arc::clone(&load_delegate);
            let ident = ident.clone();
            Box::pin(async move { catalog.load_table(&ident).await })
        });
        mock_catalog
            .expect_update_table()
            .times(1) // definite absence must not turn into a retry
            .returning_st(|_| {
                Box::pin(async move {
                    // The request never reached the catalog (nothing is applied), but the
                    // client cannot know that — the transport classified it unknown.
                    Err(Error::new(
                        ErrorKind::CommitStateUnknown,
                        "request timed out after send; the commit state is unknown",
                    ))
                })
            });

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![data_file]);
        let tx = action.apply(tx).expect("apply fast append");
        let error = tx.commit(&mock_catalog).await.expect_err(
            "an absent commit must NEVER resolve to success \
             (that reports a lost write as committed)",
        );

        assert_eq!(
            error.kind(),
            ErrorKind::CommitStateUnknown,
            "Java's production non-strict conversion: absent-after-refresh stays UNKNOWN \
             (a pending in-flight request may still land it) — never a retryable failure kind"
        );
        assert_eq!(
            error.message(),
            "request timed out after send; the commit state is unknown",
            "the ORIGINAL unknown-outcome error must surface (Java: \
             CommitStateUnknownException(persistFailure))"
        );
        assert_eq!(
            load_calls.load(Ordering::SeqCst),
            2,
            "do_commit's refresh + exactly ONE deciding status-check read: a SUCCESSFUL \
             refresh decides immediately (Java Tasks retries only thrown failures)"
        );
    }

    /// Risk (GAP_MATRIX row R157 reconciliation): the status-check loop is unbounded (hangs a
    /// writer on a dead catalog forever) or ignores the `commit.status-check.num-retries`
    /// property. With the property set to 2, the reconciliation budget is exactly 2 + 1 = 3
    /// refresh attempts (Java `Tasks.Builder.retry(n)` ⇒ n+1, Tasks.java L163) and the ORIGINAL
    /// `CommitStateUnknown` must then surface (Java `suppressFailureWhenFinished` ⇒ UNKNOWN ⇒
    /// `CommitStateUnknownException(persistFailure)`). Also pins the property NAME end-to-end:
    /// a renamed/ignored knob changes the observable attempt count.
    #[tokio::test]
    async fn test_unknown_outcome_status_checks_bounded_by_num_retries_property() {
        use repark_iceberg_catalog::catalog::memory::fixtures::new_memory_catalog;

        let memory_catalog = Arc::new(new_memory_catalog().await);
        let (table, data_file, _) = setup_reconciliation_table(memory_catalog.as_ref()).await;

        // Commit the status-check knobs onto the REAL table first (reconciliation reads them
        // from the transaction's base metadata, mirroring Java's `config.properties()`).
        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set(
                "commit.status-check.num-retries".to_string(),
                "2".to_string(),
            )
            .set(
                "commit.status-check.min-wait-ms".to_string(),
                "1".to_string(),
            )
            .set(
                "commit.status-check.max-wait-ms".to_string(),
                "2".to_string(),
            )
            .apply(tx)
            .expect("apply status-check properties");
        let table = tx
            .commit(memory_catalog.as_ref())
            .await
            .expect("commit status-check properties");

        let mut mock_catalog = MockCatalog::new();
        let load_calls = Arc::new(AtomicU32::new(0));
        let load_calls_in_mock = Arc::clone(&load_calls);
        let load_delegate = Arc::clone(&memory_catalog);
        mock_catalog.expect_load_table().returning_st(move |ident| {
            let call = load_calls_in_mock.fetch_add(1, Ordering::SeqCst) + 1;
            let catalog = Arc::clone(&load_delegate);
            let ident = ident.clone();
            Box::pin(async move {
                if call == 1 {
                    // do_commit's pre-update refresh succeeds...
                    catalog.load_table(&ident).await
                } else {
                    // ...but the catalog is unreachable for every status-check read.
                    Err(Error::new(
                        ErrorKind::Unexpected,
                        "catalog unreachable during the status check",
                    ))
                }
            })
        });
        mock_catalog
            .expect_update_table()
            .times(1)
            .returning_st(|_| {
                Box::pin(async move {
                    Err(Error::new(
                        ErrorKind::CommitStateUnknown,
                        "response lost; the commit state is unknown",
                    ))
                })
            });

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![data_file]);
        let tx = action.apply(tx).expect("apply fast append");
        let error = tx
            .commit(&mock_catalog)
            .await
            .expect_err("an unreconcilable outcome must surface as unknown");

        assert_eq!(error.kind(), ErrorKind::CommitStateUnknown);
        assert_eq!(
            load_calls.load(Ordering::SeqCst),
            4,
            "1 do_commit refresh + exactly 3 status-check attempts \
             (commit.status-check.num-retries = 2 ⇒ 2+1 attempts, then give up)"
        );
    }

    /// CONTROL (GAP_MATRIX row R157 reconciliation): a DEFINITE commit failure — the
    /// CommitFailed-class conflict kind — must NEVER trigger reconciliation-by-refresh; it
    /// retries through the normal loop exactly as before. Java rethrows
    /// `CommitFailedException` without invoking `checkCommitStatus`
    /// (`GlueTableOperations.doCommit` L162-163). Pin: with num-retries = 2, exactly 3
    /// `update_table` attempts and exactly 3 `load_table` calls (one refresh per attempt,
    /// ZERO reconciliation reads — a reconcile-on-every-error mutation adds a 4th load).
    #[tokio::test]
    async fn test_definite_commit_failed_never_triggers_reconciliation() {
        use repark_iceberg_catalog::catalog::memory::fixtures::new_memory_catalog;

        let memory_catalog = Arc::new(new_memory_catalog().await);
        let (table, data_file, _) = setup_reconciliation_table(memory_catalog.as_ref()).await;

        // Fast retry schedule so 3 genuine attempts run.
        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set("commit.retry.num-retries".to_string(), "2".to_string())
            .set("commit.retry.min-wait-ms".to_string(), "1".to_string())
            .set("commit.retry.max-wait-ms".to_string(), "5".to_string())
            .apply(tx)
            .expect("apply retry properties");
        let table = tx
            .commit(memory_catalog.as_ref())
            .await
            .expect("commit retry properties");

        let mut mock_catalog = MockCatalog::new();
        let load_calls = Arc::new(AtomicU32::new(0));
        let load_calls_in_mock = Arc::clone(&load_calls);
        let load_delegate = Arc::clone(&memory_catalog);
        mock_catalog.expect_load_table().returning_st(move |ident| {
            load_calls_in_mock.fetch_add(1, Ordering::SeqCst);
            let catalog = Arc::clone(&load_delegate);
            let ident = ident.clone();
            Box::pin(async move { catalog.load_table(&ident).await })
        });
        let update_calls = Arc::new(AtomicU32::new(0));
        let update_calls_in_mock = Arc::clone(&update_calls);
        mock_catalog.expect_update_table().returning_st(move |_| {
            update_calls_in_mock.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Err(
                    Error::new(ErrorKind::CatalogCommitConflicts, "Commit conflict")
                        .with_retryable(true),
                )
            })
        });

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![data_file]);
        let tx = action.apply(tx).expect("apply fast append");
        let error = tx
            .commit(&mock_catalog)
            .await
            .expect_err("a definite conflict must fail after the retry budget");

        assert_eq!(
            error.kind(),
            ErrorKind::CatalogCommitConflicts,
            "a definite failure surfaces as-is — reconciliation must not rewrite it"
        );
        assert_eq!(
            update_calls.load(Ordering::SeqCst),
            3,
            "definite failures retry exactly as before (num-retries = 2 ⇒ 3 attempts)"
        );
        assert_eq!(
            load_calls.load(Ordering::SeqCst),
            3,
            "one refresh per attempt and ZERO reconciliation reads: a definite \
             CommitFailed-class error must never trigger the status check"
        );
    }

    /// Risk (GAP_MATRIX row R157 reconciliation): a metadata-only commit (no `AddSnapshot`)
    /// carries NO client-visible marker to search a reloaded table for — reconciliation must be
    /// SKIPPED (zero status-check reads), and the unknown outcome must surface unchanged rather
    /// than being "resolved" from evidence that does not exist. (Named divergence: Java's
    /// location-based `checkCurrentMetadataLocation` covers these; the metadata location is
    /// catalog-assigned and unknown to this seam.)
    #[tokio::test]
    async fn test_unknown_outcome_metadata_only_commit_skips_reconciliation() {
        let table = setup_test_table("3");
        let tx = create_test_transaction(&table); // property-only: no AddSnapshot

        let mut mock_catalog = MockCatalog::new();
        let load_calls = Arc::new(AtomicU32::new(0));
        let load_calls_in_mock = Arc::clone(&load_calls);
        mock_catalog.expect_load_table().returning_st(move |_| {
            load_calls_in_mock.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(make_v2_table()) })
        });
        mock_catalog
            .expect_update_table()
            .times(1)
            .returning_st(|_| {
                Box::pin(async move {
                    Err(Error::new(
                        ErrorKind::CommitStateUnknown,
                        "response lost; the commit state is unknown",
                    ))
                })
            });

        let error = tx
            .commit(&mock_catalog)
            .await
            .expect_err("without snapshot evidence the unknown outcome must surface");
        assert_eq!(error.kind(), ErrorKind::CommitStateUnknown);
        assert_eq!(
            load_calls.load(Ordering::SeqCst),
            1,
            "only do_commit's refresh: no snapshot evidence ⇒ no reconciliation reads"
        );
    }

    /// Risk (GAP_MATRIX row R157 reconciliation): an unparsable `commit.status-check.*` property
    /// replaces the may-have-landed unknown outcome with a config-parse error (masking the
    /// ambiguity) or panics mid-recovery. The safe behavior: surface the ORIGINAL
    /// `CommitStateUnknown` unreconciled, with zero status-check reads. (Named divergence:
    /// Java's `PropertyUtil` would throw `NumberFormatException` out of `doCommit`, masking the
    /// unknown state — the Rust seam deliberately keeps the unknown outcome visible.)
    #[tokio::test]
    async fn test_unknown_outcome_invalid_status_check_property_surfaces_unknown() {
        use repark_iceberg_catalog::catalog::memory::fixtures::new_memory_catalog;

        let memory_catalog = Arc::new(new_memory_catalog().await);
        let (table, data_file, _) = setup_reconciliation_table(memory_catalog.as_ref()).await;

        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set(
                "commit.status-check.num-retries".to_string(),
                "not-a-number".to_string(),
            )
            .apply(tx)
            .expect("apply the malformed status-check property");
        let table = tx
            .commit(memory_catalog.as_ref())
            .await
            .expect("commit the malformed status-check property");

        let mut mock_catalog = MockCatalog::new();
        let load_calls = Arc::new(AtomicU32::new(0));
        let load_calls_in_mock = Arc::clone(&load_calls);
        let load_delegate = Arc::clone(&memory_catalog);
        mock_catalog.expect_load_table().returning_st(move |ident| {
            load_calls_in_mock.fetch_add(1, Ordering::SeqCst);
            let catalog = Arc::clone(&load_delegate);
            let ident = ident.clone();
            Box::pin(async move { catalog.load_table(&ident).await })
        });
        mock_catalog
            .expect_update_table()
            .times(1)
            .returning_st(|_| {
                Box::pin(async move {
                    Err(Error::new(
                        ErrorKind::CommitStateUnknown,
                        "response lost; the commit state is unknown",
                    ))
                })
            });

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![data_file]);
        let tx = action.apply(tx).expect("apply fast append");
        let error = tx
            .commit(&mock_catalog)
            .await
            .expect_err("a malformed status-check knob must not mask the unknown outcome");

        assert_eq!(
            error.kind(),
            ErrorKind::CommitStateUnknown,
            "the ORIGINAL unknown outcome surfaces — never the config-parse error"
        );
        assert_eq!(
            error.message(),
            "response lost; the commit state is unknown",
            "the original error must surface unchanged"
        );
        assert_eq!(
            load_calls.load(Ordering::SeqCst),
            1,
            "config parsing precedes any status-check read"
        );
    }

    #[tokio::test]
    async fn test_commit_max_retries_exceeded() {
        // Create a test table with retry properties (only allow 2 retries)
        let table = setup_test_table("2");

        // Create a transaction with a simple update action
        let tx = create_test_transaction(&table);

        // Create a mock catalog that always fails with retryable error
        let mock_catalog = setup_mock_catalog_with_retryable_errors(None, 3); // Initial attempt + 2 retries = 3 total attempts

        // Commit the transaction
        let result = tx.commit(&mock_catalog).await;

        // Verify the result
        assert!(result.is_err(), "Transaction should fail after max retries");
        if let Err(err) = result {
            assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts);
            assert_eq!(err.message(), "Commit conflict");
            assert!(err.retryable(), "Error should be retryable");
        }
    }
}

#[cfg(test)]
mod transaction_row_lineage_tests;

#[cfg(test)]
mod landed_commit_tests;

#[cfg(test)]
mod test_create_snapshot_event {
    //! A REAL commit genuinely fires a `CreateSnapshotEvent` — and only after success, only per
    //! added snapshot, and best-effort (a panicking listener never fails the commit).

    use std::fmt::Write as _;
    use std::sync::{Arc, Mutex};

    use repark_iceberg_catalog::catalog::memory::fixtures::new_memory_catalog;
    use repark_iceberg_format::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Literal, Struct,
    };
    use repark_iceberg_scan::events::{self, CreateSnapshotEvent, Listener};
    use tracing::field::{Field, Visit};
    use tracing::{Event, Subscriber};
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
    use tracing_subscriber::registry::LookupSpan;

    use crate::transaction::tests::make_v2_minimal_table_in_catalog;
    use crate::transaction::{ApplyTransactionAction, Transaction};

    /// A `tracing` [`Layer`] that formats each event (message + fields) into one line and pushes
    /// it onto a shared sink, so a test can assert on emitted log events.
    struct CapturingLayer {
        sink: Arc<Mutex<Vec<String>>>,
    }

    /// Formats an event's message and structured fields into a single string.
    #[derive(Default)]
    struct StringVisitor(String);

    impl Visit for StringVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            let _ = write!(self.0, " {}={:?}", field.name(), value);
        }
    }

    impl<S> Layer<S> for CapturingLayer
    where S: Subscriber + for<'a> LookupSpan<'a>
    {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            let mut visitor = StringVisitor::default();
            event.record(&mut visitor);
            self.sink
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(visitor.0);
        }
    }

    fn file_with_rows(record_count: u64) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!("test/{record_count}.parquet"))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(record_count)
            .partition(Struct::from_iter([Some(Literal::long(0))]))
            .partition_spec_id(0)
            .build()
            .unwrap()
    }

    struct Recorder {
        sink: Arc<Mutex<Vec<CreateSnapshotEvent>>>,
    }
    impl Listener<CreateSnapshotEvent> for Recorder {
        fn notify(&self, event: &CreateSnapshotEvent) {
            self.sink.lock().unwrap().push(event.clone());
        }
    }

    /// Risk: the commit emit is wired but never fires on a real commit, OR fires the wrong
    /// fields. Pins that a REAL `fast_append` commit fires exactly one `CreateSnapshotEvent`
    /// carrying the committed snapshot's operation / id / sequence number / summary, with the
    /// table name.
    #[tokio::test]
    async fn test_real_commit_fires_create_snapshot_event() {
        let _guard = events::test_support::lock();

        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;

        let sink = Arc::new(Mutex::new(Vec::new()));
        events::register::<CreateSnapshotEvent>(Arc::new(Recorder { sink: sink.clone() }));

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![file_with_rows(10)]);
        let tx = action.apply(tx).unwrap();
        let committed = tx.commit(&catalog).await.unwrap();

        let snapshot = committed.metadata().current_snapshot().unwrap();
        let events = sink.lock().unwrap();
        assert_eq!(
            events.len(),
            1,
            "one CreateSnapshotEvent per added snapshot"
        );
        let event = &events[0];
        assert_eq!(event.table_name(), &table.identifier().to_string());
        assert_eq!(event.operation(), "append");
        assert_eq!(event.snapshot_id(), snapshot.snapshot_id());
        assert_eq!(event.sequence_number(), snapshot.sequence_number());
        // The event summary IS the snapshot's `additional_properties` map — Java's
        // `snapshot.summary()` map (`SnapshotProducer.summary` / `SnapshotSummary.Builder.build`)
        // EXCLUDES the `operation` key, carrying it only via the separate `operation()` accessor
        // (already asserted above). Pin byte-for-byte equality AND that `operation` is absent, so a
        // regression that re-injects `operation` into the map FAILS.
        assert_eq!(event.summary(), &snapshot.summary().additional_properties);
        assert!(
            !event.summary().contains_key("operation"),
            "Java's CreateSnapshotEvent.summary() excludes the `operation` key (it is the \
             operation()-free snapshot.summary() map); operation is the separate operation() accessor"
        );
    }

    /// Risk: a property-only commit (no `AddSnapshot`) still fires a `CreateSnapshotEvent`,
    /// diverging from Java (`SnapshotProducer.notifyListeners` only fires when a snapshot is
    /// produced). Pins that a property-only commit fires NOTHING.
    #[tokio::test]
    async fn test_property_only_commit_fires_no_event() {
        let _guard = events::test_support::lock();

        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;

        let sink = Arc::new(Mutex::new(Vec::new()));
        events::register::<CreateSnapshotEvent>(Arc::new(Recorder { sink: sink.clone() }));

        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set("a.key".to_string(), "a.value".to_string())
            .apply(tx)
            .unwrap();
        let _committed = tx.commit(&catalog).await.unwrap();

        assert!(
            sink.lock().unwrap().is_empty(),
            "a property-only commit adds no snapshot and must fire no CreateSnapshotEvent"
        );
    }

    /// Risk: a panicking commit listener turns a SUCCESSFUL commit into an `Err` (or aborts the
    /// process), diverging from Java's best-effort `try/catch`. Pins that the commit still
    /// returns `Ok` and the snapshot is durably committed despite the panic — AND that the
    /// contained panic is NOT swallowed silently: a `tracing::warn` records it (the QUAL-01
    /// Site-1 fix). Removing the `warn!` in `do_commit` makes the log-assertion below fail, so
    /// the assertion is non-vacuous.
    #[tokio::test]
    async fn test_panicking_commit_listener_does_not_fail_commit() {
        let _guard = events::test_support::lock();

        struct Panicker;
        impl Listener<CreateSnapshotEvent> for Panicker {
            fn notify(&self, _event: &CreateSnapshotEvent) {
                panic!("commit listener boom");
            }
        }

        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        events::register::<CreateSnapshotEvent>(Arc::new(Panicker));

        // Capture emitted log events for the duration of this commit (scoped to this thread).
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let subscriber = tracing_subscriber::registry().with(CapturingLayer { sink: logs.clone() });
        let (captured, snapshot_id) = {
            let _log_guard = tracing::subscriber::set_default(subscriber);

            let tx = Transaction::new(&table);
            let action = tx.fast_append().add_data_files(vec![file_with_rows(7)]);
            let tx = action.apply(tx).unwrap();
            let committed = tx
                .commit(&catalog)
                .await
                .expect("a panicking listener must NOT fail a successful commit");

            // The snapshot is durably committed despite the listener panic.
            let snapshot = committed
                .metadata()
                .current_snapshot()
                .expect("a snapshot was committed")
                .snapshot_id();

            (
                logs.lock().unwrap_or_else(|p| p.into_inner()).clone(),
                snapshot,
            )
        };

        assert!(
            captured.iter().any(|line| {
                line.contains("a listener panicked during CreateSnapshotEvent dispatch")
                    && line.contains(&format!("snapshot_id={snapshot_id}"))
            }),
            "the contained listener panic must be warn-logged with the snapshot id: {captured:?}"
        );
        // The panic payload must NOT be logged (it could carry caller data).
        assert!(
            !captured
                .iter()
                .any(|line| line.contains("commit listener boom")),
            "the panic payload must not be logged: {captured:?}"
        );
    }
}
