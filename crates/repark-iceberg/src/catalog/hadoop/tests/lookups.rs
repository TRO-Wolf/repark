use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use uuid::Uuid;

use super::races::is_gone;
use super::*;
use crate::catalog::hadoop::identity::VersionFile;

#[derive(Clone, Copy, Debug)]
enum Entry {
    Load,
    Exists,
    Drop,
    Create,
    Commit,
}

const ENTRIES: [Entry; 5] = [
    Entry::Load,
    Entry::Exists,
    Entry::Drop,
    Entry::Create,
    Entry::Commit,
];

async fn call(catalog: &HadoopCatalog, entry: Entry, count: usize) -> iceberg::Result<bool> {
    let ident = name("t");
    match entry {
        Entry::Load => catalog.load_table(&ident).await.map(|_| true),
        Entry::Exists => catalog.table_exists(&ident).await,
        Entry::Drop => catalog.drop_table(&ident).await.map(|()| true),
        Entry::Create => catalog
            .create_table(&space("ns"), creation("t"))
            .await
            .map(|_| true),
        Entry::Commit => {
            let table = catalog.load_table(&ident).await?;
            set_property(catalog, &table, &format!("k{count}"))
                .await
                .map(|_| true)
        }
    }
}

fn expected(entry: Entry, error: &iceberg::Error) -> bool {
    match entry {
        Entry::Load | Entry::Exists | Entry::Drop => error.kind() == ErrorKind::TableNotFound,
        Entry::Create => {
            error.kind() == ErrorKind::TableAlreadyExists
                || error
                    .message()
                    .contains("removed its directory while it was written")
        }
        Entry::Commit => is_gone(error) || error.kind() == ErrorKind::CatalogCommitConflicts,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn every_lookup_ends_with_the_table_that_is_there_or_none_while_the_name_is_dropped_and_created()
 {
    const CYCLES: usize = 300;
    let bed = Arc::new(Bed::new());
    bed.with_table().await;
    let stop = Arc::new(AtomicBool::new(false));
    let answered = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();
    for entry in ENTRIES {
        let catalog = bed.catalog().await;
        let (stop, answered) = (Arc::clone(&stop), Arc::clone(&answered));
        tasks.push(tokio::spawn(async move {
            let mut count = 0;
            while !stop.load(Ordering::Relaxed) {
                count += 1;
                match call(&catalog, entry, count).await {
                    Ok(true) => {
                        answered.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(false) => {}
                    Err(error) => assert!(expected(entry, &error), "{entry:?}: {error}"),
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    let churn = bed.catalog().await;
    for count in 0..CYCLES {
        for entry in [Entry::Drop, Entry::Create] {
            if let Err(error) = call(&churn, entry, count).await {
                assert!(expected(entry, &error), "churn {entry:?}: {error}");
            }
        }
        tokio::task::yield_now().await;
    }
    stop.store(true, Ordering::Relaxed);
    for task in tasks {
        task.await.expect("a session");
    }
    assert!(answered.load(Ordering::Relaxed) > 0);
    let last = bed.catalog().await;
    if last.table_exists(&name("t")).await.expect("exists") {
        last.drop_table(&name("t")).await.expect("drop");
    }
    last.drop_namespace(&space("ns"))
        .await
        .expect("nothing is left");
}

async fn staged_create(catalog: &HadoopCatalog, location: &str) -> iceberg::Result<()> {
    let creation = TableCreation {
        location: Some(location.to_string()),
        ..creation("t")
    };
    let staged =
        crate::catalog::begin_staged_create(catalog.file_io.clone(), name("t"), creation).await?;
    commit_staged(staged, Vec::new(), catalog).await.map(|_| ())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_staged_create_ends_with_the_table_or_words_to_act_on_while_the_name_is_dropped_and_created()
 {
    const ATTEMPTS: usize = 300;
    let bed = Arc::new(Bed::new());
    bed.with_table().await;
    let location = bed.path("ns/t").to_str().expect("utf-8").to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(AtomicUsize::new(0));
    let created = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();
    for _ in 0..3 {
        let catalog = bed.catalog().await;
        let (stop, attempts) = (Arc::clone(&stop), Arc::clone(&attempts));
        let (created, location) = (Arc::clone(&created), location.clone());
        tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                match staged_create(&catalog, &location).await {
                    Ok(()) => {
                        created.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(error) => assert!(expected(Entry::Create, &error), "{error}"),
                }
                attempts.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        }));
    }
    let churn = bed.catalog().await;
    let mut count = 0;
    while attempts.load(Ordering::Relaxed) < ATTEMPTS
        && tasks.iter().any(|task| !task.is_finished())
    {
        count += 1;
        if let Err(error) = call(&churn, Entry::Drop, count).await {
            assert!(expected(Entry::Drop, &error), "churn: {error}");
        }
        tokio::task::yield_now().await;
    }
    stop.store(true, Ordering::Relaxed);
    for task in tasks {
        task.await.expect("a session");
    }
    assert!(created.load(Ordering::Relaxed) > 0);
}

#[tokio::test]
async fn a_version_gap_is_a_damaged_table_only_while_the_base_is_the_file_the_commit_read() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let first = catalog.load_table(&name("t")).await.expect("load");
    let second = set_property(catalog.as_ref(), &first, "second")
        .await
        .expect("commit");
    set_property(catalog.as_ref(), &second, "third")
        .await
        .expect("commit");
    fs::remove_file(bed.path("ns/t/metadata/v2.metadata.json")).expect("remove");
    let base = bed.path("ns/t/metadata/v1.metadata.json");
    let identity = VersionFile::read(&base)
        .expect("read")
        .expect("present")
        .object_version();
    let gap = catalog
        .refuse_version_gap(&name("t"), 2, (&base, identity.as_deref()))
        .await
        .expect_err("a gap");
    assert!(gap.message().contains("this commit would be lost"), "{gap}");
    let text = fs::read_to_string(&base).expect("read");
    let uuid = first.metadata().uuid().to_string();
    fs::write(&base, text.replace(&uuid, &Uuid::from_u128(7).to_string())).expect("write");
    let replaced = catalog
        .refuse_version_gap(&name("t"), 2, (&base, identity.as_deref()))
        .await
        .expect_err("another table");
    fs::remove_file(&base).expect("remove");
    let dropped = catalog
        .refuse_version_gap(&name("t"), 2, (&base, identity.as_deref()))
        .await
        .expect_err("no table");
    for refused in [replaced, dropped] {
        assert_eq!(refused.kind(), ErrorKind::TableNotFound, "{refused}");
    }
}

#[tokio::test]
async fn a_replacement_never_deletes_a_version_of_the_table_created_since() {
    for same_moment in [false, true] {
        let bed = Bed::new();
        let catalog = bed.with_table().await;
        let base = catalog.load_table(&name("t")).await.expect("load");
        let base_location = base.metadata_location().map(str::to_string);
        let staged = StagedTableTransaction::begin_replace(&base, creation("t"))
            .await
            .expect("stage");
        let other = bed.catalog().await;
        other.drop_table(&name("t")).await.expect("drop");
        let created = other
            .create_table(&space("ns"), creation("t"))
            .await
            .expect("create");
        let second = set_property(other.as_ref(), &created, "second")
            .await
            .expect("commit");
        set_property(other.as_ref(), &second, "third")
            .await
            .expect("commit");
        if same_moment {
            let later = bed.path("ns/t/metadata/v3.metadata.json");
            let text = fs::read_to_string(&later).expect("read");
            let moment = |at: i64| format!("\"timestamp-ms\":{at}");
            let entry = moment(second.metadata().last_updated_ms());
            assert!(text.contains(&entry), "{text}");
            let own = moment(staged.table().metadata().last_updated_ms());
            fs::write(&later, text.replace(&entry, &own)).expect("write");
        }
        let written = bed.path("ns/t/metadata/v2.metadata.json");
        let kept = fs::read(&written).expect("read");
        let replacement = staged
            .table()
            .clone()
            .with_metadata_location(written.to_str().expect("utf-8").to_string());
        let refused = catalog
            .publish_replace_table(replacement, base_location)
            .await
            .expect_err("the base table is gone");
        assert_eq!(refused.kind(), ErrorKind::TableNotFound, "{refused}");
        assert_eq!(fs::read(&written).expect("read"), kept);
        assert_eq!(
            bed.versions("ns/t"),
            ["v1.metadata.json", "v2.metadata.json", "v3.metadata.json"]
        );
    }
}
