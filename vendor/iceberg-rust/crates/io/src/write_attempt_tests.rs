use std::path::{Path, PathBuf};

use bytes::Bytes;
use tempfile::TempDir;

use super::*;
use crate::FileIO;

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
