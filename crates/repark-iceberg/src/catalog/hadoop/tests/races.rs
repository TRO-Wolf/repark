use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat, Struct};

use super::*;

#[derive(Clone, Copy, Debug)]
pub(super) enum Meanwhile {
    Dropped,
    Replaced,
}

pub(super) async fn drop_and_maybe_create(bed: &Bed, meanwhile: Meanwhile) -> Vec<String> {
    let other = bed.catalog().await;
    other.drop_table(&name("t")).await.expect("drop");
    if matches!(meanwhile, Meanwhile::Replaced) {
        other
            .create_table(&space("ns"), creation("t"))
            .await
            .expect("create");
    }
    left_behind(bed)
}

pub(super) fn left_behind(bed: &Bed) -> Vec<String> {
    let mut found = Vec::new();
    let mut pending = vec![bed.path("ns")];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path.clone());
            }
            let relative = path.strip_prefix(bed.warehouse.path()).expect("inside");
            found.push(relative.display().to_string());
        }
    }
    found.sort();
    found
}

pub(super) async fn assert_only_the_new_table(bed: &Bed, meanwhile: Meanwhile) {
    let reader = bed.catalog().await;
    match reader.load_table(&name("t")).await {
        Ok(table) => {
            assert!(matches!(meanwhile, Meanwhile::Replaced));
            assert_eq!(version_name(&table), "v1.metadata.json");
            assert_eq!(fs::read_to_string(bed.hint("ns/t")).expect("hint"), "1");
        }
        Err(error) => {
            assert!(matches!(meanwhile, Meanwhile::Dropped), "{error}");
            assert_eq!(error.kind(), ErrorKind::TableNotFound);
            assert!(
                reader
                    .list_tables(&space("ns"))
                    .await
                    .expect("list")
                    .is_empty()
            );
        }
    }
}

#[tokio::test]
async fn a_commit_never_brings_a_dropped_table_back() {
    for meanwhile in [Meanwhile::Dropped, Meanwhile::Replaced] {
        let bed = Bed::new();
        let catalog = bed.with_table().await;
        let base = catalog.load_table(&name("t")).await.expect("load");
        let after = drop_and_maybe_create(&bed, meanwhile).await;
        let lost = set_property(catalog.as_ref(), &base, "late").await;
        match meanwhile {
            Meanwhile::Dropped => {
                assert_eq!(lost.expect_err("dropped").kind(), ErrorKind::TableNotFound);
                assert_eq!(left_behind(&bed), after);
                assert_only_the_new_table(&bed, meanwhile).await;
            }
            Meanwhile::Replaced => {
                let refused = lost.expect_err("another table");
                assert!(
                    refused.message().contains("Table UUID does not match"),
                    "{refused}"
                );
                assert_eq!(left_behind(&bed), after);
                assert_only_the_new_table(&bed, meanwhile).await;
            }
        }
    }
}

#[tokio::test]
async fn a_staged_version_needs_the_table_it_was_staged_on() {
    for meanwhile in [Meanwhile::Dropped, Meanwhile::Replaced] {
        for beside in [false, true] {
            let bed = Bed::new();
            let catalog = bed.with_table().await;
            let base = catalog.load_table(&name("t")).await.expect("load");
            let base_location = base.metadata_location().map(str::to_string);
            let staged = StagedTableTransaction::begin_replace(&base, creation("t"))
                .await
                .expect("stage");
            let refused = if beside {
                let staging = staged_publish_table(&staged, true).expect("staging table");
                drop_and_maybe_create(&bed, meanwhile).await;
                let replacement = staged_property(&staging).await;
                catalog
                    .publish_replace_table(replacement, base_location)
                    .await
            } else {
                drop_and_maybe_create(&bed, meanwhile).await;
                staged.commit(catalog.as_ref()).await
            };
            let Err(refused) = refused else {
                panic!("published on a table that is gone: {meanwhile:?} {beside}");
            };
            assert!(
                is_gone(&refused) || refused.kind() == ErrorKind::CatalogCommitConflicts,
                "{refused}"
            );
            assert_only_the_new_table(&bed, meanwhile).await;
            let staging_files = left_behind(&bed)
                .into_iter()
                .filter(|path| path.contains("-tmp-") || path.contains("/00000-"))
                .count();
            assert_eq!(staging_files, 0, "{meanwhile:?} {beside}");
        }
    }
}

pub(super) fn data_file(path: &Path) -> DataFile {
    fs::create_dir_all(path.parent().expect("parent")).expect("directory");
    fs::write(path, "rows").expect("file");
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.to_str().expect("utf-8").to_string())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .record_count(1)
        .file_size_in_bytes(4)
        .partition_spec_id(0)
        .build()
        .expect("data file")
}

#[tokio::test]
async fn a_create_that_lost_its_files_to_a_drop_is_refused() {
    for lost in [false, true] {
        let bed = Bed::new();
        let catalog = bed.catalog().await;
        let ident = name("t");
        catalog
            .create_namespace(&space("ns"), HashMap::new())
            .await
            .expect("namespace");
        let location = bed.path("ns/t").to_str().expect("utf-8").to_string();
        let creation_here = TableCreation {
            location: Some(location),
            ..creation("t")
        };
        let staged = StagedTableTransaction::begin_create(
            catalog.file_io.clone(),
            ident.clone(),
            creation_here,
        )
        .await
        .expect("stage");
        let file = data_file(&bed.path("ns/t/data/row.parquet"));
        let path = file.file_path().to_string();
        if lost {
            let other = bed.catalog().await;
            other
                .create_table(&space("ns"), creation("t"))
                .await
                .expect("create");
            other.drop_table(&ident).await.expect("drop");
        }
        let published = staged.add_data_files([file]).commit(catalog.as_ref()).await;
        if lost {
            let refused = published.expect_err("no data");
            assert!(refused.message().contains(&path), "{refused}");
            assert_only_the_new_table(&bed, Meanwhile::Dropped).await;
        } else {
            published.expect("published");
            assert_eq!(bed.versions("ns/t"), ["v1.metadata.json"]);
        }
    }
}

async fn written_create(bed: &Bed, catalog: &HadoopCatalog, file: &str) -> Table {
    let location = bed.path("ns/t").to_str().expect("utf-8").to_string();
    let creation_here = TableCreation {
        location: Some(location),
        ..creation("t")
    };
    let staged =
        StagedTableTransaction::begin_create(catalog.file_io.clone(), name("t"), creation_here)
            .await
            .expect("stage");
    let transaction = Transaction::new(staged.table());
    transaction
        .fast_append()
        .add_data_files([data_file(&bed.path(file))])
        .apply(transaction)
        .expect("append")
        .apply_locally()
        .await
        .expect("written")
}

#[tokio::test]
async fn a_create_whose_manifest_list_went_with_a_drop_is_refused() {
    let bed = Bed::new();
    let catalog = bed.catalog().await;
    catalog
        .create_namespace(&space("ns"), HashMap::new())
        .await
        .expect("namespace");
    let first = written_create(&bed, &catalog, "ns/t/data/first.parquet").await;
    let snapshot = first.metadata().current_snapshot().expect("snapshot");
    let list = snapshot.manifest_list().to_string();
    let other = bed.catalog().await;
    other
        .create_table(&space("ns"), creation("t"))
        .await
        .expect("create");
    other.drop_table(&name("t")).await.expect("drop");
    let second = written_create(&bed, &catalog, "ns/t/data/second.parquet").await;
    let refused = catalog
        .publish_create_table(first)
        .await
        .expect_err("its files went with the drop");
    assert!(refused.message().contains(&list), "{refused}");
    assert!(bed.versions("ns/t").is_empty());
    let published = catalog.publish_create_table(second).await.expect("whole");
    assert_eq!(bed.versions("ns/t"), ["v1.metadata.json"]);
    let loaded = bed.catalog().await.load_table(&name("t")).await;
    let current = loaded.expect("load").metadata().current_snapshot_id();
    assert_eq!(current, published.metadata().current_snapshot_id());
}

#[tokio::test]
async fn an_append_whose_file_went_with_a_drop_is_refused() {
    for lost in [false, true] {
        let bed = Bed::new();
        let catalog = bed.with_table().await;
        let file = data_file(&bed.path("ns/t/data/row.parquet"));
        let path = file.file_path().to_string();
        if lost {
            drop_and_maybe_create(&bed, Meanwhile::Replaced).await;
        }
        let table = catalog.load_table(&name("t")).await.expect("load");
        let transaction = Transaction::new(&table);
        let committed = transaction
            .fast_append()
            .add_data_files([file])
            .apply(transaction)
            .expect("append")
            .commit(catalog.as_ref())
            .await;
        if lost {
            let refused = committed.expect_err("the file is gone");
            assert_eq!(refused.kind(), ErrorKind::DataInvalid, "{refused}");
            assert!(refused.message().contains(&path), "{refused}");
            assert_only_the_new_table(&bed, Meanwhile::Replaced).await;
        } else {
            committed.expect("committed");
            assert_eq!(bed.versions("ns/t").len(), 2);
        }
    }
}

pub(super) fn is_gone(error: &iceberg::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound
    ) || error.message().contains("Table UUID does not match")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn sessions_that_use_a_table_while_another_drops_it_see_a_whole_table_or_none() {
    const DROPS: usize = 150;
    let bed = Arc::new(Bed::new());
    bed.with_table().await;
    let stop = Arc::new(AtomicBool::new(false));
    let (loads, commits) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let mut tasks = Vec::new();
    for reader in 0..3 {
        let catalog = bed.catalog().await;
        let (stop, loads) = (Arc::clone(&stop), Arc::clone(&loads));
        tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let seen = match reader {
                    0 => catalog.load_table(&name("t")).await.map(|_| true),
                    1 => catalog.table_exists(&name("t")).await,
                    _ => catalog
                        .list_tables(&space("ns"))
                        .await
                        .map(|tables| !tables.is_empty()),
                };
                match seen {
                    Ok(true) => {
                        loads.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(false) => {}
                    Err(error) => assert!(is_gone(&error), "{error}"),
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    for writer in 0..2 {
        let catalog = bed.catalog().await;
        let (stop, commits) = (Arc::clone(&stop), Arc::clone(&commits));
        tasks.push(tokio::spawn(async move {
            let mut count = 0;
            while !stop.load(Ordering::Relaxed) {
                count += 1;
                if let Ok(table) = catalog.load_table(&name("t")).await {
                    match set_property(catalog.as_ref(), &table, &format!("w{writer}.{count}"))
                        .await
                    {
                        Ok(_) => {
                            commits.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(error) => assert!(
                            is_gone(&error) || error.kind() == ErrorKind::CatalogCommitConflicts,
                            "{error}"
                        ),
                    }
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    let dropper = bed.catalog().await;
    for _ in 0..DROPS {
        let seen = commits.load(Ordering::Relaxed);
        for _ in 0..200 {
            if commits.load(Ordering::Relaxed) > seen {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_micros(50)).await;
        }
        dropper.drop_table(&name("t")).await.expect("drop");
        let after = bed.catalog().await;
        assert!(!after.table_exists(&name("t")).await.expect("exists"));
        assert!(!bed.path("ns/t").exists(), "{:?}", left_behind(&bed));
        dropper
            .create_table(&space("ns"), creation("t"))
            .await
            .expect("create");
    }
    stop.store(true, Ordering::Relaxed);
    for task in tasks {
        task.await.expect("a session");
    }
    assert!(loads.load(Ordering::Relaxed) > 0);
    assert!(commits.load(Ordering::Relaxed) > 0);
    dropper.drop_table(&name("t")).await.expect("drop");
    dropper
        .drop_namespace(&space("ns"))
        .await
        .expect("nothing is left");
}

#[tokio::test]
async fn a_create_below_a_link_to_nothing_is_answered_at_once_with_the_directory_error() {
    let bed = Bed::new();
    let catalog = bed.catalog().await;
    catalog
        .create_namespace(&space("ns"), HashMap::new())
        .await
        .expect("namespace");
    std::os::unix::fs::symlink(bed.path("nowhere"), bed.path("ns/t")).expect("link");
    let refused = catalog
        .create_table(&space("ns"), creation("t"))
        .await
        .expect_err("the link blocks the directory");
    assert_eq!(refused.kind(), ErrorKind::Unexpected, "{refused}");
    assert!(refused.message().contains("File exists"), "{refused}");
}
