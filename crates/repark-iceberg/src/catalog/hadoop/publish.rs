use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind as IoErrorKind, Write};
use std::path::{Path, PathBuf};

use iceberg::{Error, ErrorKind, Result};
use uuid::Uuid;

use super::file_identity;
use super::layout::io_failure;

#[derive(Debug)]
pub(super) struct StagedFile {
    path: PathBuf,
    target: PathBuf,
}

impl StagedFile {
    pub(super) fn beside(target: &Path, bytes: &[u8]) -> Result<Self> {
        let name = target.file_name().unwrap_or_default().to_string_lossy();
        let staged = Self {
            path: target.with_file_name(format!(".{name}-tmp-{}", Uuid::new_v4())),
            target: target.to_path_buf(),
        };
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staged.path)
            .and_then(|mut file| file.write_all(bytes))
            .map_err(|error| staged.failure("stage", &error))?;
        Ok(staged)
    }

    pub(super) fn require(&self, file: &Path, identity: Option<&str>) -> Result<()> {
        match file_identity(file) {
            Some(found) if identity.is_none_or(|identity| identity == found) => Ok(()),
            _ => Err(table_is_gone(&self.target)),
        }
    }

    pub(super) fn publish(self) -> Result<Option<String>> {
        let identity = file_identity(&self.path);
        match fs::hard_link(&self.path, &self.target) {
            Ok(()) => Ok(identity),
            Err(error) if error.kind() == IoErrorKind::AlreadyExists => {
                match file_identity(&self.target) {
                    Some(existing) if Some(&existing) == identity.as_ref() => Ok(identity),
                    Some(_) => Err(Error::new(
                        ErrorKind::PreconditionFailed,
                        format!(
                            "Cannot create {}: file already exists",
                            self.target.display()
                        ),
                    )
                    .with_source(error)),
                    None => Err(table_is_gone(&self.target)),
                }
            }
            Err(error) => Err(self.failure("publish", &error)),
        }
    }

    pub(super) fn replace(self) -> Result<()> {
        fs::rename(&self.path, &self.target).map_err(|error| self.failure("publish", &error))
    }

    fn failure(&self, action: &str, error: &io::Error) -> Error {
        if error.kind() == IoErrorKind::NotFound {
            return table_is_gone(&self.target);
        }
        io_failure(action, &self.target, error)
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        match fs::remove_file(&self.path) {
            Err(error) if error.kind() != IoErrorKind::NotFound => tracing::warn!(
                %error,
                file = %self.path.display(),
                "could not remove a staging file"
            ),
            _ => {}
        }
    }
}

pub(super) fn table_is_gone(file: &Path) -> Error {
    Error::new(
        ErrorKind::TableNotFound,
        format!(
            "No such table: another session dropped or replaced it, so {} was not written",
            file.display()
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_link_that_reports_its_own_file_as_existing_is_a_success() {
        let directory = tempfile::TempDir::new().expect("directory");
        let target = directory.path().join("v2.metadata.json");
        let staged = StagedFile::beside(&target, b"own").expect("stage");
        fs::hard_link(&staged.path, &target).expect("the first link");
        assert!(staged.publish().expect("its own file").is_some());
        let other = StagedFile::beside(&target, b"own").expect("stage");
        let taken = other.publish().expect_err("another writer's file");
        assert_eq!(taken.kind(), ErrorKind::PreconditionFailed);
        assert_eq!(fs::read_dir(directory.path()).expect("list").count(), 1);
    }
}
