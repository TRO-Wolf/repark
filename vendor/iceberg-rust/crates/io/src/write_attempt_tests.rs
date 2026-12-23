use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::task::Poll;

use bytes::Bytes;
use futures::poll;
use tempfile::TempDir;

use super::*;
use crate::{FileIO, LocalFsStorage, MemoryStorage};

type Outcome = std::result::Result<(), &'static str>;

const FAILED: Outcome = Err("the statement failed");

async fn one_closed_and_one_open(file_io: &FileIO, folder: &Path) -> Box<dyn FileWrite> {
    for name in ["single", "closed"] {
        let output = file_io
            .new_output(path(folder, name).to_str().expect("utf-8"))
            .expect("output");
        if name == "single" {
            output.write(Bytes::from_static(b"1")).await.expect("write");
            continue;
        }
        let mut writer = output.writer().await.expect("open");
        writer.write(Bytes::from_static(b"2")).await.expect("write");
        writer.close().await.expect("close");
    }
    file_io
        .new_output(path(folder, "open").to_str().expect("utf-8"))
        .expect("output")
        .writer()
        .await
        .expect("open")
}

fn path(folder: &Path, name: &str) -> PathBuf {
    folder.join("data").join(name)
}

fn files(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(folder.join("data"))
        .expect("folder")
        .map(|entry| {
            let name = entry.expect("entry").file_name();
            name.into_string().expect("utf-8")
        })
        .collect();
    names.sort();
    names
}

const WRITTEN: [&str; 3] = ["closed", "open", "single"];
const NOTHING: [&str; 0] = [];

#[tokio::test]
async fn a_failed_statement_deletes_every_file_it_opened_and_no_other() {
    let folder = TempDir::new().expect("folder");
    let plain = FileIO::new_with_fs();
    let before = path(folder.path(), "before");
    let output = plain.new_output(before.to_str().expect("utf-8"));
    let output = output.expect("output");
    output.write(Bytes::new()).await.expect("write");
    let (file_io, attempt) = plain.begin_write().expect("attempt");
    let _open = one_closed_and_one_open(&file_io, folder.path()).await;
    assert_eq!(files(folder.path()).len(), 4);
    assert_eq!(attempt.finish(FAILED).await, FAILED);
    assert_eq!(files(folder.path()), ["before"]);
}

#[tokio::test]
async fn a_finished_statement_keeps_its_files() {
    let folder = TempDir::new().expect("folder");
    let (file_io, attempt) = FileIO::new_with_fs().begin_write().expect("attempt");
    let _open = one_closed_and_one_open(&file_io, folder.path()).await;
    attempt.finish(Outcome::Ok(())).await.expect("finished");
    assert_eq!(files(folder.path()), WRITTEN);
}

#[tokio::test]
async fn a_dropped_statement_deletes_its_files_unless_its_commit_was_sent() {
    let folder = TempDir::new().expect("folder");
    let (file_io, attempt) = FileIO::new_with_fs().begin_write().expect("attempt");
    let _open = one_closed_and_one_open(&file_io, folder.path()).await;
    drop(attempt);
    assert_eq!(files(folder.path()), NOTHING);

    for (refused, left) in [(false, &WRITTEN[..]), (true, &NOTHING[..])] {
        let folder = TempDir::new().expect("folder");
        let (file_io, attempt) = FileIO::new_with_fs().begin_write().expect("attempt");
        let _open = one_closed_and_one_open(&file_io, folder.path()).await;
        let sent = file_io.attempt().expect("attempt");
        sent.commit_sent();
        if refused {
            sent.commit_refused();
        }
        drop(attempt);
        assert_eq!(files(folder.path()), left, "refused={refused}");
    }
}

#[tokio::test]
async fn only_a_refused_commit_lets_a_failed_statement_delete_its_files() {
    for (refused, left) in [(false, &WRITTEN[..]), (true, &NOTHING[..])] {
        let folder = TempDir::new().expect("folder");
        let (file_io, attempt) = FileIO::new_with_fs().begin_write().expect("attempt");
        let _open = one_closed_and_one_open(&file_io, folder.path()).await;
        let sent = file_io.attempt().expect("attempt");
        sent.commit_sent();
        if refused {
            sent.commit_refused();
        }
        assert_eq!(attempt.finish(FAILED).await, FAILED);
        assert_eq!(files(folder.path()), left, "refused={refused}");
    }
}

#[tokio::test]
async fn a_task_that_outlives_its_statement_cannot_leave_a_file() {
    let folder = TempDir::new().expect("folder");
    let (file_io, attempt) = FileIO::new_with_fs().begin_write().expect("attempt");
    drop(one_closed_and_one_open(&file_io, folder.path()).await);
    let files_of_attempt = Arc::clone(file_io.attempt().expect("attempt"));
    let late = path(folder.path(), "late");
    let late = late.to_str().expect("utf-8");
    let slow_open = files_of_attempt.create(late, async {
        std::fs::write(late, b"").expect("open");
        drop(attempt);
        assert_eq!(files(folder.path()), NOTHING);
        std::fs::write(late, b"").expect("open");
        Ok(())
    });
    let error = slow_open.await.expect_err("the statement has ended");
    assert!(error.to_string().contains("has ended"), "{error}");
    let output = file_io.new_output(late).expect("output");
    assert!(output.writer().await.is_err());
    assert_eq!(files(folder.path()), NOTHING);
}

#[tokio::test]
async fn an_attempt_on_a_recording_file_io_has_its_own_files() {
    let folder = TempDir::new().expect("folder");
    let (first, first_attempt) = FileIO::new_with_fs().begin_write().expect("attempt");
    let (second, second_attempt) = first.begin_write().expect("attempt");
    let _open = one_closed_and_one_open(&second, folder.path()).await;
    drop(first_attempt);
    assert_eq!(files(folder.path()), WRITTEN);
    drop(second_attempt);
    assert_eq!(files(folder.path()), NOTHING);
}

#[tokio::test]
async fn a_storage_that_must_wait_to_delete_is_cleaned_after_a_failure_only() {
    let folder = Path::new("/warehouse");
    let file = path(folder, "single");
    let file = file.to_str().expect("utf-8");
    let plain = FileIO::new_with_memory();
    let (file_io, attempt) = plain.begin_write().expect("attempt");
    drop(one_closed_and_one_open(&file_io, folder).await);
    drop(attempt);
    assert!(plain.exists(file).await.expect("exists"));
    let (file_io, attempt) = plain.begin_write().expect("attempt");
    drop(one_closed_and_one_open(&file_io, folder).await);
    assert_eq!(attempt.finish(FAILED).await, FAILED);
    assert!(!plain.exists(file).await.expect("exists"));
}

#[derive(Debug)]
struct Held {
    arrived: oneshot::Sender<()>,
    open: oneshot::Receiver<()>,
    served: oneshot::Sender<()>,
}

struct Gate {
    arrived: oneshot::Receiver<()>,
    open: oneshot::Sender<()>,
    served: oneshot::Receiver<()>,
}

impl Gate {
    fn release(self) {
        self.open.send(()).expect("open");
    }
}

#[derive(Debug, Default)]
struct Gates(Mutex<VecDeque<Held>>);

impl Gates {
    fn hold(&self) -> Gate {
        let (arrived, arrival) = oneshot::channel();
        let (opening, open) = oneshot::channel();
        let (served, service) = oneshot::channel();
        self.0.lock().expect("gates").push_back(Held {
            arrived,
            open,
            served,
        });
        Gate {
            arrived: arrival,
            open: opening,
            served: service,
        }
    }

    async fn pass<T>(&self, work: impl Future<Output = T>) -> T {
        let held = self.0.lock().expect("gates").pop_front();
        let Some(held) = held else {
            return work.await;
        };
        let _ = held.arrived.send(());
        held.open.await.expect("opened");
        let done = work.await;
        let _ = held.served.send(());
        done
    }
}

async fn served<T: Send + 'static>(
    gates: &Arc<Gates>,
    request: impl Future<Output = T> + Send + 'static,
) -> T {
    let gates = Arc::clone(gates);
    tokio::spawn(async move { gates.pass(request).await })
        .await
        .expect("served")
}

#[derive(Debug)]
struct GatedStorage {
    inner: Arc<dyn Storage>,
    gates: Arc<Gates>,
}

impl Serialize for GatedStorage {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.inner.serialize(serializer)
    }
}

#[async_trait]
impl Storage for GatedStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.inner.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        self.inner.reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let (inner, path) = (Arc::clone(&self.inner), path.to_string());
        served(&self.gates, async move { inner.write(&path, bs).await }).await
    }

    async fn write_new(&self, path: &str, bs: Bytes) -> Result<()> {
        let (inner, path) = (Arc::clone(&self.inner), path.to_string());
        served(&self.gates, async move { inner.write_new(&path, bs).await }).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let inner = self.gates.pass(self.inner.writer(path)).await?;
        self.gates.pass(async {}).await;
        Ok(Box::new(GatedWrite {
            inner: Some(inner),
            gates: Arc::clone(&self.gates),
        }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.inner.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.inner.delete_prefix(path).await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.inner.new_input(path)
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.inner.new_output(path)
    }

    fn typetag_name(&self) -> &'static str {
        "GatedStorage"
    }

    fn typetag_deserialize(&self) {}
}

struct GatedWrite {
    inner: Option<Box<dyn FileWrite>>,
    gates: Arc<Gates>,
}

#[async_trait]
impl FileWrite for GatedWrite {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        self.inner.as_mut().expect("open").write(bs).await
    }

    async fn close(&mut self) -> Result<()> {
        let mut inner = self.inner.take().expect("open");
        served(&self.gates, async move { inner.close().await }).await
    }
}

fn gated(inner: Arc<dyn Storage>) -> (WriteAttempt, RecordingStorage, Arc<Gates>) {
    let gates = Arc::new(Gates::default());
    let storage = Arc::new(GatedStorage {
        inner,
        gates: Arc::clone(&gates),
    });
    let (attempt, files) = WriteAttempt::begin(storage);
    (attempt, RecordingStorage::new(files), gates)
}

fn finished<T>(first: Poll<T>) -> Option<T> {
    match first {
        Poll::Ready(outcome) => Some(outcome),
        Poll::Pending => None,
    }
}

#[tokio::test]
async fn a_failed_statement_ends_after_the_file_it_was_still_creating_is_gone() {
    let folder = TempDir::new().expect("folder");
    let (attempt, storage, gates) = gated(Arc::new(LocalFsStorage::new()));
    let (before, after) = (gates.hold(), gates.hold());
    let file = path(folder.path(), "late");
    let file = file.to_str().expect("utf-8");
    let mut creating = storage.writer(file);
    assert!(poll!(creating.as_mut()).is_pending());
    let mut finishing = Box::pin(attempt.finish(FAILED));
    let ended = poll!(finishing.as_mut()).is_ready();
    before.release();
    assert!(poll!(creating.as_mut()).is_pending());
    assert!(
        !(ended && Path::new(file).exists()),
        "a file appeared after its failed statement had ended"
    );
    after.release();
    let error = creating.await.err().expect("the statement has ended");
    assert!(error.to_string().contains("has ended"), "{error}");
    assert_eq!(finishing.await, FAILED);
    assert_eq!(files(folder.path()), NOTHING);
    assert!(storage.writer(file).await.is_err());
    assert_eq!(files(folder.path()), NOTHING);
}

#[tokio::test]
async fn a_cancelled_creation_does_not_hold_its_failed_statement() {
    let folder = TempDir::new().expect("folder");
    let (attempt, storage, gates) = gated(Arc::new(LocalFsStorage::new()));
    let _held = gates.hold();
    let file = path(folder.path(), "cancelled");
    let file = file.to_str().expect("utf-8");
    let mut creating = storage.writer(file);
    assert!(poll!(creating.as_mut()).is_pending());
    let mut finishing = Box::pin(attempt.finish(FAILED));
    assert!(poll!(finishing.as_mut()).is_pending());
    drop(creating);
    assert_eq!(finishing.await, FAILED);
    assert!(!Path::new(file).exists());
}

#[tokio::test]
async fn a_file_written_new_while_its_statement_fails_is_removed() {
    let folder = TempDir::new().expect("folder");
    std::fs::create_dir_all(folder.path().join("data")).expect("data");
    let (attempt, storage, gates) = gated(Arc::new(LocalFsStorage::new()));
    let gate = gates.hold();
    let file = path(folder.path(), "new");
    let file = file.to_str().expect("utf-8");
    let mut writing = storage.write_new(file, Bytes::from_static(b"1"));
    assert!(poll!(writing.as_mut()).is_pending());
    gate.arrived.await.expect("arrived");
    let mut finishing = Box::pin(attempt.finish(FAILED));
    let first = poll!(finishing.as_mut());
    gate.open.send(()).expect("open");
    gate.served.await.expect("served");
    assert!(
        !(first.is_ready() && Path::new(file).exists()),
        "a file written after its failed statement had ended stayed"
    );
    assert!(writing.await.is_err());
    let outcome = match finished(first) {
        Some(outcome) => outcome,
        None => finishing.await,
    };
    assert_eq!(outcome, FAILED);
    assert_eq!(files(folder.path()), NOTHING);
}

#[tokio::test]
async fn an_upload_that_completes_after_its_statement_failed_leaves_no_object() {
    let memory: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let (attempt, storage, gates) = gated(Arc::clone(&memory));
    let (late, landing) = ("/warehouse/data/late", "/warehouse/data/landing");
    let mut late_writer = storage.writer(late).await.expect("open");
    late_writer
        .write(Bytes::from_static(b"1"))
        .await
        .expect("write");
    let mut landing_writer = storage.writer(landing).await.expect("open");
    landing_writer
        .write(Bytes::from_static(b"2"))
        .await
        .expect("write");
    let gate = gates.hold();
    let mut closing = landing_writer.close();
    assert!(poll!(closing.as_mut()).is_pending());
    let mut finishing = Box::pin(attempt.finish(FAILED));
    let ended = poll!(finishing.as_mut()).is_ready();
    gate.release();
    let closed = closing.await;
    assert!(
        !(ended && memory.exists(landing).await.expect("exists")),
        "an upload completed after its failed statement had ended"
    );
    assert!(closed.is_err());
    assert_eq!(finishing.await, FAILED);
    assert!(late_writer.close().await.is_err());
    for object in [late, landing] {
        assert!(!memory.exists(object).await.expect("exists"), "{object}");
    }
}

#[tokio::test]
async fn a_request_whose_caller_stopped_waiting_is_removed_once_it_lands() {
    let memory: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
    let (attempt, storage, gates) = gated(Arc::clone(&memory));
    let (uploaded, put) = ("/warehouse/data/uploaded", "/warehouse/data/put");
    let mut writer = storage.writer(uploaded).await.expect("open");
    writer.write(Bytes::from_static(b"1")).await.expect("write");
    let (upload, single) = (gates.hold(), gates.hold());
    let mut closing = writer.close();
    assert!(poll!(closing.as_mut()).is_pending());
    let mut putting = storage.write(put, Bytes::from_static(b"2"));
    assert!(poll!(putting.as_mut()).is_pending());
    upload.arrived.await.expect("arrived");
    single.arrived.await.expect("arrived");
    drop((closing, putting));
    let mut finishing = Box::pin(attempt.finish(FAILED));
    let first = poll!(finishing.as_mut());
    upload.open.send(()).expect("open");
    single.open.send(()).expect("open");
    upload.served.await.expect("served");
    single.served.await.expect("served");
    let mut landed = Vec::new();
    for object in [uploaded, put] {
        if memory.exists(object).await.expect("exists") {
            landed.push(object);
        }
    }
    assert!(
        !first.is_ready() || landed.is_empty(),
        "{landed:?} landed after their failed statement had ended"
    );
    let outcome = match finished(first) {
        Some(outcome) => outcome,
        None => finishing.await,
    };
    assert_eq!(outcome, FAILED);
    for object in [uploaded, put] {
        assert!(!memory.exists(object).await.expect("exists"), "{object}");
    }
}
