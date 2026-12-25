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

use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind as IoErrorKind, Write};
use std::path::{Path, PathBuf};

use repark_iceberg_error::{Error, ErrorKind, Result};
use uuid::Uuid;

use super::identity::VersionFile;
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
        if VersionFile::still_at(file, identity) {
            Ok(())
        } else {
            Err(table_is_gone(&self.target))
        }
    }

    pub(super) fn publish(self) -> Result<Option<fs::Metadata>> {
        let written = fs::metadata(&self.path).ok();
        match fs::hard_link(&self.path, &self.target) {
            Ok(()) => Ok(written),
            Err(error) if error.kind() == IoErrorKind::AlreadyExists => {
                if written
                    .as_ref()
                    .is_some_and(|written| self.is_linked(written))
                {
                    return Ok(written);
                }
                if fs::metadata(&self.target).is_err() {
                    return Err(table_is_gone(&self.target));
                }
                Err(Error::new(
                    ErrorKind::PreconditionFailed,
                    format!(
                        "Cannot create {}: file already exists",
                        self.target.display()
                    ),
                )
                .with_source(error))
            }
            Err(error) => Err(self.failure("publish", &error)),
        }
    }

    #[cfg(unix)]
    fn is_linked(&self, written: &fs::Metadata) -> bool {
        use std::os::unix::fs::MetadataExt;

        let leads_to_written = |path: &Path| {
            fs::metadata(path)
                .is_ok_and(|found| (found.dev(), found.ino()) == (written.dev(), written.ino()))
        };
        leads_to_written(&self.target) && leads_to_written(&self.path)
    }

    #[cfg(not(unix))]
    fn is_linked(&self, _written: &fs::Metadata) -> bool {
        matches!(
            (fs::read(&self.target), fs::read(&self.path)),
            (Ok(target), Ok(own)) if target == own
        )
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
                target: "repark_iceberg::catalog::hadoop::publish",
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

    fn version_text(uuid: &str) -> String {
        format!(r#"{{"format-version":2,"table-uuid":"{uuid}","last-updated-ms":1766400000000}}"#)
    }

    fn rewrite_in_place(file: &Path, text: &str) {
        let before = fs::metadata(file).expect("metadata");
        let mut opened = OpenOptions::new().write(true).open(file).expect("open");
        opened.write_all(text.as_bytes()).expect("write");
        opened
            .set_modified(before.modified().expect("time"))
            .expect("time");
    }

    #[cfg(unix)]
    #[test]
    fn a_base_rewritten_with_the_same_four_values_is_another_file() {
        use std::os::unix::fs::MetadataExt;

        let four = |file: &Path| {
            let found = fs::metadata(file).expect("metadata");
            (found.dev(), found.ino(), found.len(), found.modified().ok())
        };
        let directory = tempfile::TempDir::new().expect("directory");
        let base = directory.path().join("v1.metadata.json");
        let first = version_text("0f0e0d0c-0b0a-4908-8706-050403020100");
        fs::write(&base, &first).expect("write");
        let seen = VersionFile::read(&base).expect("read").expect("present");
        let identity = seen.object_version();
        let before = four(&base);
        rewrite_in_place(&base, &version_text("1f1e1d1c-1b1a-4918-8716-151413121110"));
        assert_eq!(four(&base), before);
        let staged =
            StagedFile::beside(&directory.path().join("v2.metadata.json"), b"next").expect("stage");
        let refused = staged
            .require(&base, identity.as_deref())
            .expect_err("another table's file");
        assert_eq!(refused.kind(), ErrorKind::TableNotFound);
        rewrite_in_place(&base, &first);
        assert_eq!(four(&base), before);
        staged
            .require(&base, identity.as_deref())
            .expect("the file it read");
    }
}
