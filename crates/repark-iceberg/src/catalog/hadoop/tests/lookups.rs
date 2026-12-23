use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::races::is_gone;
use super::*;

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
