use std::path::Path;

use iceberg::spec::{TableMetadata, TableMetadataRef};
use iceberg::table::Table;
use iceberg::{Error, ErrorKind, Result, TableCommit, TableIdent};
use uuid::Uuid;

use super::layout::{is_version_file, path_text, same_path};
use super::versions::{VERSION_HINT, hadoop_listing_stem, hadoop_metadata_file};
use super::{HadoopCatalog, refuse_relocated_metadata};

impl HadoopCatalog {
    pub(super) async fn commit_first_version(
        &self,
        ident: &TableIdent,
        metadata: TableMetadataRef,
    ) -> Result<Table> {
        refuse_relocated_metadata(metadata.properties())?;
        self.require_namespace(ident.namespace())?;
        self.refuse_view_name(ident).await?;
        if self.find(ident).await?.is_some() {
            return Err(table_exists(ident));
        }
        let location = self.version_location(ident, 1)?;
        match metadata
            .write_commit_metadata(&self.file_io, &location)
            .await
        {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::CatalogCommitConflicts => {
                return Err(table_exists(ident).with_source(error));
            }
            Err(error) => return Err(error),
        }
        self.committed(ident, 1, metadata).await
    }

    pub(super) async fn commit_update(&self, commit: TableCommit) -> Result<Table> {
        let ident = commit.identifier().clone();
        let base = commit.base_metadata_location().map(str::to_string);
        let current = self.find_existing(&ident).await?;
        let table = self.read_version(&ident, &current).await?;
        let recreated = commit
            .base_table()
            .is_some_and(|base| base.metadata().uuid() != table.metadata().uuid());
        if recreated || base.as_deref() != Some(current.location.as_str()) {
            return Err(moved_since(&ident, base.as_deref(), &current.location));
        }
        let staged = commit.apply(table)?;
        let location = staged.metadata_location_result()?.to_string();
        let version =
            version_of(&location).ok_or_else(|| outside_version_names(&ident, &location))?;
        self.refuse_version_gap(&ident, version).await?;
        staged
            .metadata()
            .write_commit_metadata(&self.file_io, &location)
            .await?;
        self.forget(&current.location).await;
        self.committed(&ident, version, staged.metadata_ref()).await
    }

    pub(super) async fn commit_replacement(
        &self,
        staged: &Table,
        expected: Option<&str>,
    ) -> Result<Table> {
        let ident = staged.identifier().clone();
        let staged_location = staged.metadata_location_result()?.to_string();
        let base = match expected {
            Some(expected) => expected.to_string(),
            None => self.find_existing(&ident).await?.location,
        };
        let version = version_of(&base)
            .and_then(|version| version.checked_add(1))
            .ok_or_else(|| outside_version_names(&ident, &base))?;
        let location = self.version_location(&ident, version)?;
        if !same_path(Path::new(&location), &staged_location) {
            if version_of(&staged_location).is_some() {
                self.discard_staged(&staged_location).await;
                return Err(outside_version_names(&ident, &staged_location));
            }
            let current = self.find_existing(&ident).await?;
            if current.location != base {
                return Err(moved_since(&ident, Some(&base), &current.location));
            }
            self.refuse_version_gap(&ident, version).await?;
            staged
                .metadata()
                .write_commit_metadata(&self.file_io, &location)
                .await?;
            self.discard_staged(&staged_location).await;
        } else if let Some(later) = self.later_version(&ident, version).await?
            && !self.follows(&later, &location, staged.metadata()).await?
        {
            self.file_io.delete(&location).await?;
            return Err(version_gap(&ident, version, &later));
        }
        self.forget(&base).await;
        self.committed(&ident, version, staged.metadata_ref()).await
    }

    pub(super) async fn discard_staged(&self, staged_location: &str) {
        if let Err(error) = self.file_io.delete(staged_location).await {
            tracing::warn!(
                ?error,
                staged_location,
                "failed to delete the file of a staged table that is published or refused"
            );
        }
    }

    pub(super) async fn remove_versions(&self, ident: &TableIdent, current: &str) -> Result<()> {
        let directory = self.metadata_directory(ident)?;
        let metadata_dir = path_text(&directory)?;
        self.forget(current).await;
        self.file_io.delete(current).await?;
        for name in super::layout::file_names(&directory)? {
            if is_version_file(&name) {
                let location = format!("{metadata_dir}/{name}");
                self.forget(&location).await;
                self.file_io.delete(&location).await?;
            }
        }
        self.file_io
            .delete(format!("{metadata_dir}/{VERSION_HINT}"))
            .await
    }

    pub(super) fn refuse_custom_location(
        &self,
        ident: &TableIdent,
        metadata: &TableMetadata,
    ) -> Result<()> {
        let expected = self.layout.table_path(ident)?;
        match custom_location_refusal(&expected, metadata.location()) {
            Some(refusal) => Err(Error::new(ErrorKind::DataInvalid, refusal)),
            None => Ok(()),
        }
    }

    fn version_location(&self, ident: &TableIdent, version: i32) -> Result<String> {
        let directory = path_text(&self.metadata_directory(ident)?)?;
        Ok(format!("{directory}/v{version}.metadata.json"))
    }

    async fn committed(
        &self,
        ident: &TableIdent,
        version: i32,
        metadata: TableMetadataRef,
    ) -> Result<Table> {
        let location = self.version_location(ident, version)?;
        if let Err(error) = self.publish_hint(ident, version).await {
            tracing::warn!(
                ?error,
                location,
                "committed Hadoop metadata but failed to write version-hint.text"
            );
        }
        self.remember(&location, metadata.clone()).await;
        self.table(ident, &location, metadata)
    }

    async fn publish_hint(&self, ident: &TableIdent, version: i32) -> Result<()> {
        let directory = self.metadata_directory(ident)?;
        let staged = directory.join(format!(".{VERSION_HINT}-tmp-{}", Uuid::new_v4()));
        self.file_io
            .new_output(path_text(&staged)?)?
            .write(version.to_string().into())
            .await?;
        std::fs::rename(&staged, directory.join(VERSION_HINT)).map_err(|error| {
            let _ = std::fs::remove_file(&staged);
            super::layout::io_failure("publish the version hint in", &directory, &error)
        })
    }

    async fn refuse_version_gap(&self, ident: &TableIdent, version: i32) -> Result<()> {
        let Some(later) = self.later_version(ident, version).await? else {
            return Ok(());
        };
        let metadata_dir = path_text(&self.metadata_directory(ident)?)?;
        match hadoop_metadata_file(&self.file_io, &metadata_dir, version).await? {
            Some(_) => Ok(()),
            None => Err(version_gap(ident, version, &later)),
        }
    }

    async fn later_version(&self, ident: &TableIdent, version: i32) -> Result<Option<String>> {
        let metadata_dir = path_text(&self.metadata_directory(ident)?)?;
        match version.checked_add(1) {
            Some(after) => hadoop_metadata_file(&self.file_io, &metadata_dir, after).await,
            None => Err(outside_version_names(ident, &version.to_string())),
        }
    }

    async fn follows(&self, later: &str, location: &str, own: &TableMetadata) -> Result<bool> {
        let metadata = TableMetadata::read_from(&self.file_io, later).await?;
        Ok(metadata.metadata_log().iter().any(|entry| {
            entry.timestamp_ms == own.last_updated_ms()
                && same_path(Path::new(location), &entry.metadata_file)
        }))
    }
}

#[must_use]
pub fn custom_location_refusal(expected: &Path, got: &str) -> Option<String> {
    (!same_path(expected, got)).then(|| {
        format!(
            "Cannot set a custom location for a path-based table. Expected {} but got {got}",
            expected.display()
        )
    })
}

fn version_gap(ident: &TableIdent, version: i32, later: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Cannot commit version {version} of table {ident}: that version is missing, but \
             {later} exists. The next reader would take the older file for the newest version and \
             this commit would be lost. Repair the metadata directory first: restore version \
             {version}, or move the later files away if they are not part of the table"
        ),
    )
}

fn version_of(location: &str) -> Option<i32> {
    let name = location.rsplit('/').next()?;
    is_version_file(name)
        .then(|| hadoop_listing_stem(name))
        .flatten()
}

fn outside_version_names(ident: &TableIdent, location: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("{location} does not name a next version of table {ident}"),
    )
}

fn table_exists(ident: &TableIdent) -> Error {
    Error::new(
        ErrorKind::TableAlreadyExists,
        format!("Cannot create table {ident:?}. Table already exists."),
    )
}

fn moved_since(ident: &TableIdent, base: Option<&str>, current: &str) -> Error {
    Error::new(
        ErrorKind::CatalogCommitConflicts,
        format!(
            "Cannot commit to table {ident:?} on the base {} because it has been concurrently \
             modified to {current}",
            base.unwrap_or("<none>")
        ),
    )
    .with_retryable(true)
}
