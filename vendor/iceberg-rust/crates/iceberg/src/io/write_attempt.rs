use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use serde::{Serialize, Serializer};

use super::{FileInfo, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage};
use crate::{Error, ErrorKind, Result};

const DELETES_AT_ONCE: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Writing,
    Refused,
    Committing,
    Kept,
    Discarded,
}

#[derive(Debug)]
struct Opened {
    phase: Phase,
    paths: Vec<String>,
}

#[derive(Debug)]
pub(crate) struct AttemptFiles {
    storage: Arc<dyn Storage>,
    opened: Mutex<Opened>,
}

impl AttemptFiles {
    fn new(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            opened: Mutex::new(Opened {
                phase: Phase::Writing,
                paths: Vec::new(),
            }),
        }
    }

    pub(super) fn storage(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.storage)
    }

    fn lock(&self) -> MutexGuard<'_, Opened> {
        self.opened.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn commit_sent(&self) {
        let mut opened = self.lock();
        if matches!(opened.phase, Phase::Writing | Phase::Refused) {
            opened.phase = Phase::Committing;
        }
    }

    pub(crate) fn commit_refused(&self) {
        let mut opened = self.lock();
        if opened.phase == Phase::Committing {
            opened.phase = Phase::Refused;
        }
    }

    fn record(&self, path: &str) -> Result<()> {
        let mut opened = self.lock();
        match opened.phase {
            Phase::Writing | Phase::Refused => opened.paths.push(path.to_string()),
            Phase::Committing | Phase::Kept => {}
            Phase::Discarded => return Err(attempt_ended(path)),
        }
        Ok(())
    }

    async fn create<T: Send>(
        &self,
        path: &str,
        creation: impl Future<Output = Result<T>> + Send,
    ) -> Result<T> {
        self.record(path)?;
        let created = creation.await;
        if self.lock().phase == Phase::Discarded {
            self.storage.delete(path).await?;
            return Err(attempt_ended(path));
        }
        created
    }
}

fn attempt_ended(path: &str) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        format!("Cannot create {path}: the statement that writes it has ended"),
    )
}

#[allow(missing_docs)]
#[derive(Debug)]
#[must_use]
pub struct WriteAttempt {
    files: Arc<AttemptFiles>,
}

impl WriteAttempt {
    pub(super) fn begin(storage: Arc<dyn Storage>) -> (Self, Arc<AttemptFiles>) {
        let files = Arc::new(AttemptFiles::new(storage));
        let attempt = Self {
            files: Arc::clone(&files),
        };
        (attempt, files)
    }

    #[allow(missing_docs)]
    pub async fn finish<T, E>(
        self,
        outcome: std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        {
            let mut opened = self.files.lock();
            if outcome.is_ok() || opened.phase == Phase::Committing {
                opened.phase = Phase::Kept;
                opened.paths.clear();
                return outcome;
            }
            opened.phase = Phase::Discarded;
        }
        Box::pin(self.delete_opened()).await;
        outcome
    }

    async fn delete_opened(&self) {
        let paths = self.files.lock().paths.clone();
        let storage = &self.files.storage;
        futures::stream::iter(&paths)
            .for_each_concurrent(DELETES_AT_ONCE, |path| async move {
                if let Err(error) = storage.delete(path).await {
                    tracing::warn!(%path, %error, "a failed statement left a file behind");
                }
            })
            .await;
        self.files.lock().paths.clear();
    }
}

impl Drop for WriteAttempt {
    fn drop(&mut self) {
        let paths = {
            let mut opened = self.files.lock();
            if !matches!(opened.phase, Phase::Writing | Phase::Discarded) {
                return;
            }
            opened.phase = Phase::Discarded;
            std::mem::take(&mut opened.paths)
        };
        for path in paths {
            match self.files.storage.delete_now(&path) {
                Some(Ok(())) => {}
                Some(Err(error)) => {
                    tracing::warn!(%path, %error, "a cancelled statement left a file behind");
                }
                None => tracing::warn!(%path, "a cancelled statement left a file behind"),
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct RecordingStorage {
    files: Arc<AttemptFiles>,
}

impl RecordingStorage {
    pub(super) fn new(files: Arc<AttemptFiles>) -> Self {
        Self { files }
    }
}

impl Serialize for RecordingStorage {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.files.storage.serialize(serializer)
    }
}

#[async_trait]
impl Storage for RecordingStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.files.storage.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.files.storage.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.files.storage.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.files.storage.reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let written = self.files.storage.write(path, bs);
        self.files.create(path, written).await
    }

    async fn write_new(&self, path: &str, bs: Bytes) -> Result<()> {
        self.files.storage.write_new(path, bs).await?;
        self.files.create(path, std::future::ready(Ok(()))).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let opened = self.files.storage.writer(path);
        self.files.create(path, opened).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.files.storage.delete(path).await
    }

    fn delete_now(&self, path: &str) -> Option<Result<()>> {
        self.files.storage.delete_now(path)
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.files.storage.delete_prefix(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<FileInfo>> {
        self.files.storage.list(prefix).await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.files.storage.new_input(path)
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn typetag_name(&self) -> &'static str {
        "RecordingStorage"
    }

    fn typetag_deserialize(&self) {}
}

#[cfg(test)]
#[path = "write_attempt_tests.rs"]
mod tests;
