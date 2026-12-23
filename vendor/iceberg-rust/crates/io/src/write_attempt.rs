use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::channel::oneshot;
use repark_iceberg_error::{Error, ErrorKind, Result};
use serde::{Serialize, Serializer};

use super::{FileInfo, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage};

const DELETES_AT_ONCE: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Writing,
    Committing,
    Kept,
    Discarded,
}

#[derive(Debug)]
struct Opened {
    phase: Phase,
    paths: Vec<String>,
    in_flight: usize,
    settled: Vec<oneshot::Sender<()>>,
}

impl Opened {
    fn settled(&mut self) -> Option<oneshot::Receiver<()>> {
        if self.in_flight == 0 {
            return None;
        }
        let (sender, receiver) = oneshot::channel();
        self.settled.push(sender);
        Some(receiver)
    }
}

struct InFlight {
    files: Arc<AttemptFiles>,
}

impl InFlight {
    async fn unless_ended<T>(self, path: &str, outcome: Result<T>) -> Result<T> {
        if self.files.lock().phase == Phase::Discarded {
            self.files.storage.delete(path).await?;
            return Err(attempt_ended(path));
        }
        outcome
    }

    async fn write_new(self, path: &str, bs: Bytes) -> Result<()> {
        self.files.storage.write_new(path, bs).await?;
        if self.files.record_created(path) {
            return Ok(());
        }
        self.files.storage.delete(path).await?;
        Err(attempt_ended(path))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        let settled = {
            let mut opened = self.files.lock();
            opened.in_flight = opened.in_flight.saturating_sub(1);
            if opened.in_flight > 0 {
                return;
            }
            std::mem::take(&mut opened.settled)
        };
        for sender in settled {
            let _ = sender.send(());
        }
    }
}

#[derive(Debug)]
pub struct AttemptFiles {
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
                in_flight: 0,
                settled: Vec::new(),
            }),
        }
    }

    pub(super) fn storage(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.storage)
    }

    fn lock(&self) -> MutexGuard<'_, Opened> {
        self.opened.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn commit_sent(&self) {
        let mut opened = self.lock();
        if opened.phase == Phase::Writing {
            opened.phase = Phase::Committing;
        }
    }

    pub fn commit_refused(&self) {
        let mut opened = self.lock();
        if opened.phase == Phase::Committing {
            opened.phase = Phase::Writing;
        }
    }

    pub fn commit_landed(&self) {
        let mut opened = self.lock();
        if opened.phase == Phase::Committing {
            opened.paths.clear();
            opened.phase = Phase::Writing;
        }
    }

    fn enter(self: &Arc<Self>, path: &str, record: bool) -> Result<InFlight> {
        let mut opened = self.lock();
        match opened.phase {
            Phase::Writing if record => opened.paths.push(path.to_string()),
            Phase::Writing | Phase::Committing | Phase::Kept => {}
            Phase::Discarded => return Err(attempt_ended(path)),
        }
        opened.in_flight += 1;
        Ok(InFlight {
            files: Arc::clone(self),
        })
    }

    fn record_created(&self, path: &str) -> bool {
        let mut opened = self.lock();
        match opened.phase {
            Phase::Writing => opened.paths.push(path.to_string()),
            Phase::Committing | Phase::Kept => {}
            Phase::Discarded => return false,
        }
        true
    }

    async fn create<T: Send>(
        self: &Arc<Self>,
        path: &str,
        creation: impl Future<Output = Result<T>> + Send,
    ) -> Result<T> {
        let in_flight = self.enter(path, true)?;
        let created = creation.await;
        in_flight.unless_ended(path, created).await
    }
}

async fn detached<T: Send + 'static>(
    path: &str,
    call: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return call.await;
    };
    runtime.spawn(call).await.map_err(|error| {
        Error::new(
            ErrorKind::Unexpected,
            format!("The storage call for {path} stopped before it returned"),
        )
        .with_source(error)
    })?
}

fn writer_closed(path: &str) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        format!("Cannot write {path}: its writer is closed"),
    )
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
        let settled = {
            let mut opened = self.files.lock();
            if outcome.is_ok() || opened.phase == Phase::Committing {
                opened.phase = Phase::Kept;
                opened.paths.clear();
                return outcome;
            }
            opened.phase = Phase::Discarded;
            opened.settled()
        };
        if let Some(settled) = settled {
            let _ = settled.await;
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
        let in_flight = self.files.enter(path, true)?;
        let owned = path.to_string();
        detached(path, async move {
            let written = in_flight.files.storage.write(&owned, bs).await;
            in_flight.unless_ended(&owned, written).await
        })
        .await
    }

    async fn write_new(&self, path: &str, bs: Bytes) -> Result<()> {
        let in_flight = self.files.enter(path, false)?;
        let owned = path.to_string();
        detached(path, async move { in_flight.write_new(&owned, bs).await }).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let opened = self.files.storage.writer(path);
        let inner = self.files.create(path, opened).await?;
        Ok(Box::new(RecordingWrite {
            inner: Some(inner),
            files: Arc::clone(&self.files),
            path: path.to_string(),
        }))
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

struct RecordingWrite {
    inner: Option<Box<dyn FileWrite>>,
    files: Arc<AttemptFiles>,
    path: String,
}

#[async_trait]
impl FileWrite for RecordingWrite {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        let in_flight = self.files.enter(&self.path, false)?;
        let inner = self
            .inner
            .as_mut()
            .ok_or_else(|| writer_closed(&self.path))?;
        let written = inner.write(bs).await;
        in_flight.unless_ended(&self.path, written).await
    }

    async fn close(&mut self) -> Result<()> {
        let in_flight = self.files.enter(&self.path, false)?;
        let mut inner = self.inner.take().ok_or_else(|| writer_closed(&self.path))?;
        let path = self.path.clone();
        detached(&self.path, async move {
            let closed = inner.close().await;
            in_flight.unless_ended(&path, closed).await
        })
        .await
    }
}

#[cfg(test)]
#[path = "write_attempt_tests.rs"]
mod tests;
