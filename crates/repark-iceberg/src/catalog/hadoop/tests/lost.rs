use iceberg::spec::{DataFile, ManifestStatus};

use super::races::data_file;
use super::*;

#[derive(Clone, Copy, Debug)]
enum Write {
    MergedAppend,
    Delete,
    RewriteManifests,
    Expire,
}

struct LostFile {
    catalog: Arc<HadoopCatalog>,
    lost: String,
    kept: String,
}

async fn a_table_that_lost_a_file(bed: &Bed) -> LostFile {
    let catalog = bed.catalog().await;
    catalog
        .create_namespace(&space("ns"), HashMap::new())
        .await
        .expect("namespace");
    let merge = ("commit.manifest.min-count-to-merge", "2");
    let creation = TableCreation {
        properties: HashMap::from([(merge.0.to_string(), merge.1.to_string())]),
        ..creation("t")
    };
    catalog
        .create_table(&space("ns"), creation)
        .await
        .expect("table");
    let lost = data_file(&bed.path("ns/t/data/lost.parquet"));
    let kept = data_file(&bed.path("ns/t/data/kept.parquet"));
    let paths = (lost.file_path().to_string(), kept.file_path().to_string());
    append(&catalog, [lost, kept]).await.expect("append");
    append(&catalog, [data_file(&bed.path("ns/t/data/second.parquet"))])
        .await
        .expect("append");
    fs::remove_file(&paths.0).expect("lost by hand");
    LostFile {
        catalog,
        lost: paths.0,
        kept: paths.1,
    }
}

async fn append(
    catalog: &Arc<HadoopCatalog>,
    files: impl IntoIterator<Item = DataFile>,
) -> iceberg::Result<Table> {
    let table = catalog.load_table(&name("t")).await?;
    let transaction = Transaction::new(&table);
    transaction
        .fast_append()
        .add_data_files(files)
        .apply(transaction)?
        .commit(catalog.as_ref())
        .await
}

async fn status_in_new_manifests(table: &Table, path: &str) -> Vec<ManifestStatus> {
    let snapshot = table.metadata().current_snapshot().expect("snapshot");
    let list = snapshot
        .load_manifest_list(table.file_io(), table.metadata())
        .await
        .expect("manifest list");
    let mut found = Vec::new();
    for manifest in list.entries() {
        if manifest.added_snapshot_id != snapshot.snapshot_id() {
            continue;
        }
        let entries = manifest.load_manifest(table.file_io()).await.expect("read");
        for entry in entries.entries() {
            if entry.file_path() == path {
                found.push(entry.status());
            }
        }
    }
    found
}

#[tokio::test]
async fn a_table_that_lost_a_file_takes_commits_that_carry_it_over() {
    for write in [
        Write::MergedAppend,
        Write::Delete,
        Write::RewriteManifests,
        Write::Expire,
    ] {
        let bed = Bed::new();
        let LostFile {
            catalog,
            lost,
            kept,
        } = a_table_that_lost_a_file(&bed).await;
        let table = catalog.load_table(&name("t")).await.expect("load");
        let transaction = Transaction::new(&table);
        let applied = match write {
            Write::MergedAppend => transaction
                .merge_append()
                .add_data_files([data_file(&bed.path("ns/t/data/new.parquet"))])
                .apply(transaction),
            Write::Delete => transaction
                .delete_files()
                .delete_file(kept.clone())
                .apply(transaction),
            Write::RewriteManifests => transaction
                .rewrite_manifests()
                .cluster_by(|_| String::new())
                .apply(transaction),
            Write::Expire => transaction
                .expire_snapshots()
                .expire_older_than(i64::MAX)
                .retain_last(1)
                .apply(transaction),
        };
        let versions = bed.versions("ns/t").len();
        let committed = applied
            .expect("apply")
            .commit(catalog.as_ref())
            .await
            .unwrap_or_else(|error| panic!("{write:?}: {error}"));
        assert_eq!(bed.versions("ns/t").len(), versions + 1, "{write:?}");
        let reloaded = bed.catalog().await.load_table(&name("t")).await;
        let reloaded = reloaded.expect("load");
        assert_eq!(reloaded.metadata_location(), committed.metadata_location());
        let carried = status_in_new_manifests(&committed, &lost).await;
        match write {
            Write::Expire => assert_eq!(committed.metadata().snapshots().count(), 1),
            _ => assert_eq!(carried, [ManifestStatus::Existing], "{write:?}"),
        }
    }
}

#[tokio::test]
async fn a_commit_whose_own_file_is_gone_names_that_file() {
    let bed = Bed::new();
    let LostFile { catalog, lost, .. } = a_table_that_lost_a_file(&bed).await;
    let own = data_file(&bed.path("ns/t/data/own.parquet"));
    let own_path = own.file_path().to_string();
    fs::remove_file(&own_path).expect("gone before the commit");
    let table = catalog.load_table(&name("t")).await.expect("load");
    let before = bed.versions("ns/t");
    let transaction = Transaction::new(&table);
    let refused = transaction
        .merge_append()
        .add_data_files([own])
        .apply(transaction)
        .expect("apply")
        .commit(catalog.as_ref())
        .await
        .expect_err("its own file is gone");
    assert_eq!(refused.kind(), ErrorKind::DataInvalid, "{refused}");
    assert!(refused.message().contains(&own_path), "{refused}");
    assert!(!refused.message().contains(&lost), "{refused}");
    assert!(!refused.message().contains("No such table"), "{refused}");
    assert_eq!(bed.versions("ns/t"), before);
    let reloaded = bed.catalog().await.load_table(&name("t")).await;
    assert_eq!(
        reloaded.expect("load").metadata_location(),
        table.metadata_location()
    );
}
