use std::borrow::Cow;
use std::sync::Arc;

use datafusion::datasource::TableProvider;
use datafusion::prelude::DataFrame;
use iceberg::io::{FileIO, FileInfo};
use iceberg::table::StaticTable;
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_datafusion::IcebergStaticTableProvider;
use repark_common::{Error, Result};
use repark_iceberg::catalog::hadoop_versions::{
    HADOOP_METADATA_SUFFIXES, HINT_WALK_LIMIT, TableVersion, hadoop_metadata_file,
    newest_listed_version, newest_version_after, read_version_hint,
};
#[cfg(test)]
use std::collections::HashMap;

#[cfg(test)]
use repark_iceberg::catalog::hadoop_versions::{hadoop_listing_stem, java_hint_version};

use crate::{ReparkSession, engine_err, iceberg_err};

impl ReparkSession {
    #[allow(clippy::missing_errors_doc)]
    pub async fn read_iceberg_path(&self, path: &str) -> Result<DataFrame> {
        refuse_file_authority(path)?;
        refuse_relative_file_path(path)?;
        let location = local_file_location(path);
        let settings = self.path_storage_settings()?;
        let file_io = repark_iceberg::catalog::file_io_for_location(&location, &settings)
            .map_err(engine_err)?;
        let metadata_location = resolve_metadata_location(&file_io, &location, path).await?;
        let table = StaticTable::from_metadata_file(
            &metadata_location,
            path_table_ident(&location),
            file_io,
        )
        .await
        .map_err(iceberg_err)?
        .into_table();
        let provider: Arc<dyn TableProvider> = Arc::new(
            IcebergStaticTableProvider::try_new_from_table(table)
                .await
                .map_err(iceberg_err)?
                .with_uuid_as_string(true),
        );
        self.context().read_table(provider).map_err(engine_err)
    }
}

fn refuse_file_authority(path: &str) -> Result<()> {
    let has_authority = path
        .strip_prefix("file://")
        .and_then(|rest| rest.chars().next())
        .is_some_and(|next| next != '/');
    if !has_authority {
        return Ok(());
    }
    let named = if path.ends_with(".metadata.json") {
        path.to_string()
    } else {
        format!("{}/metadata", path.strip_suffix('/').unwrap_or(path))
    };
    Err(Error::IllegalArgument(format!(
        "Wrong FS: {named}, expected: file:///"
    )))
}

fn refuse_relative_file_path(path: &str) -> Result<()> {
    let relative = path
        .strip_prefix("file:")
        .and_then(|rest| rest.chars().next())
        .is_some_and(|next| next != '/');
    if !relative {
        return Ok(());
    }
    Err(Error::IllegalArgument(format!(
        "java.net.URISyntaxException: Relative path in absolute URI: {}",
        path.strip_suffix('/').unwrap_or(path)
    )))
}

fn local_file_location(path: &str) -> Cow<'_, str> {
    let Some(rest) = path
        .get(..5)
        .filter(|scheme| scheme.eq_ignore_ascii_case("file:"))
        .and_then(|_| path.get(5..))
    else {
        return Cow::Borrowed(path);
    };
    if rest.starts_with("///") {
        return Cow::Owned(format!("file:{rest}"));
    }
    if rest.starts_with('/') && !rest.starts_with("//") {
        return Cow::Owned(format!("file://{rest}"));
    }
    Cow::Borrowed(path)
}

async fn resolve_metadata_location(file_io: &FileIO, location: &str, path: &str) -> Result<String> {
    if location.ends_with(".metadata.json") {
        return Ok(location.to_string());
    }
    let location = location.strip_suffix('/').unwrap_or(location);
    let metadata_dir = format!("{location}/metadata");
    let (version, found) = if let Some(version) = read_version_hint(file_io, &metadata_dir).await {
        (
            version,
            hadoop_metadata_file(file_io, &metadata_dir, version)
                .await
                .map_err(iceberg_err)?,
        )
    } else {
        let files = list_metadata_dir(file_io, &metadata_dir).await?;
        let Some((version, listed)) = listed_hadoop_version(&files) else {
            return latest_metadata_location(&files)
                .map(str::to_string)
                .ok_or_else(|| no_metadata_error(path));
        };
        (version, Some(listed))
    };
    let Some(found) = found else {
        return Err(if version == 0 {
            no_metadata_error(path)
        } else {
            missing_version_error(path, version)
        });
    };
    let hinted_name = found.rsplit('/').next().unwrap_or(&found).to_string();
    let found = TableVersion {
        version,
        location: found,
    };
    newest_version_after(file_io, &metadata_dir, found)
        .await
        .map_err(iceberg_err)?
        .map(|newest| newest.location)
        .ok_or_else(|| hint_walk_limit_error(path, &hinted_name))
}

async fn list_metadata_dir(file_io: &FileIO, metadata_dir: &str) -> Result<Vec<FileInfo>> {
    Ok(file_io
        .list(metadata_dir)
        .await
        .map_err(iceberg_err)?
        .into_iter()
        .filter(|file| is_direct_child(&file.location, metadata_dir))
        .collect())
}

fn listed_hadoop_version(files: &[FileInfo]) -> Option<(i32, String)> {
    let name_of = |file: &FileInfo| file.location.rsplit('/').next().map(str::to_string);
    let names: Vec<String> = files.iter().filter_map(name_of).collect();
    let (version, newest) = newest_listed_version(names.iter().map(String::as_str))?;
    files
        .iter()
        .find(|file| file.location.rsplit('/').next() == Some(newest.as_str()))
        .map(|file| (version, file.location.clone()))
}

fn java_int_version(digits: &str) -> Option<u64> {
    digits
        .parse::<i32>()
        .ok()
        .and_then(|version| u64::try_from(version).ok())
}

fn missing_version_error(path: &str, version: i32) -> Error {
    Error::Analysis(format!(
        "Metadata file for version {version} is missing under {}/metadata",
        path.strip_suffix('/').unwrap_or(path)
    ))
}

fn hint_walk_limit_error(path: &str, hinted_name: &str) -> Error {
    Error::Analysis(format!(
        "cannot resolve the Iceberg table at '{path}': more than {HINT_WALK_LIMIT} \
         metadata files follow '{hinted_name}', the version version-hint.text names"
    ))
}

fn no_metadata_error(path: &str) -> Error {
    Error::Analysis(format!(
        "no Iceberg table found at '{path}': expected metadata files under \
         '<location>/metadata' or a '<location>/metadata/version-hint.text'"
    ))
}

fn path_table_ident(path: &str) -> TableIdent {
    let trimmed = path.strip_suffix('/').unwrap_or(path);
    let base = trimmed.rsplit('/').next().unwrap_or(trimmed);
    let name = base.strip_suffix(".metadata.json").unwrap_or(base);
    TableIdent::new(NamespaceIdent::new("path".to_string()), name.to_string())
}

fn is_direct_child(location: &str, dir: &str) -> bool {
    let dir = dir.strip_prefix("file://").unwrap_or(dir);
    location
        .strip_prefix("file://")
        .unwrap_or(location)
        .rsplit_once('/')
        .is_some_and(|(parent, _)| parent == dir)
}

fn latest_metadata_location(files: &[FileInfo]) -> Option<&str> {
    files
        .iter()
        .filter_map(|file| {
            let name = file.location.rsplit('/').next()?;
            metadata_file_order(name).map(|order| (order, file.location.as_str()))
        })
        .max_by_key(|(order, _)| *order)
        .map(|(_, location)| location)
}

#[cfg(test)]
fn metadata_file_version(name: &str) -> Option<u64> {
    metadata_file_order(name).map(|(version, _)| version)
}

fn metadata_file_order(name: &str) -> Option<(u64, usize)> {
    let preferred = HADOOP_METADATA_SUFFIXES.len();
    for (index, suffix) in HADOOP_METADATA_SUFFIXES.iter().enumerate() {
        if let Some(digits) = name
            .strip_suffix(suffix)
            .and_then(|stem| stem.strip_prefix('v'))
            && is_ascii_number(digits)
        {
            return java_int_version(digits).map(|version| (version, preferred - index));
        }
    }
    let (leading, uuid) = name.strip_suffix(".metadata.json")?.split_once('-')?;
    if !is_ascii_number(leading) || !is_uuid(uuid) {
        return None;
    }
    leading.parse().ok().map(|version| (version, preferred))
}

fn is_ascii_number(candidate: &str) -> bool {
    !candidate.is_empty() && candidate.bytes().all(|byte| byte.is_ascii_digit())
}

fn is_uuid(candidate: &str) -> bool {
    const DASHES: [usize; 4] = [8, 13, 18, 23];
    if candidate.len() != 36 {
        return false;
    }
    candidate.bytes().enumerate().all(|(index, byte)| {
        if DASHES.contains(&index) {
            byte == b'-'
        } else {
            byte.is_ascii_hexdigit()
        }
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod hint_walk_tests;

#[cfg(test)]
mod discovery_rule_tests;

#[cfg(test)]
mod corpus_cells_tests;
