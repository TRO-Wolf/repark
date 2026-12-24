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

use std::collections::BTreeMap;
use std::io;
use std::os::unix::fs::{PermissionsExt, symlink};

use uuid::Uuid;

use super::super::drop::{
    TableDirectory, discard, droppable, refuse_new_table_inside, remove_table, set_aside,
};
use super::super::layout::WarehouseLayout;
use super::*;

type Tree = BTreeMap<PathBuf, String>;

fn tree(root: &Path) -> Tree {
    let mut found = Tree::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).expect("directory") {
            let path = entry.expect("entry").path();
            let kind = fs::symlink_metadata(&path).expect("metadata").file_type();
            let content = if kind.is_symlink() {
                format!("-> {}", fs::read_link(&path).expect("link").display())
            } else if kind.is_dir() {
                pending.push(path.clone());
                "directory".to_string()
            } else {
                String::from_utf8_lossy(&fs::read(&path).expect("file")).into_owned()
            };
            found.insert(path, content);
        }
    }
    found
}

fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("directory");
    for entry in fs::read_dir(from).expect("directory") {
        let path = entry.expect("entry").path();
        let target = to.join(path.file_name().expect("name"));
        if path.is_dir() {
            copy(&path, &target);
        } else {
            fs::copy(&path, &target).expect("copy");
        }
    }
}

fn put(path: &Path) {
    fs::create_dir_all(path.parent().expect("parent")).expect("directory");
    fs::write(path, "content").expect("file");
}

fn mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("mode");
}

fn dropped(bed: &Bed) -> Vec<PathBuf> {
    fs::read_dir(bed.path("ns"))
        .expect("namespace")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| {
            let name = path.file_name().expect("name").to_string_lossy();
            name.starts_with(".repark-dropped-")
        })
        .collect()
}

async fn refused(bed: &Bed, table: &str, names: &[&Path]) -> String {
    let before = tree(bed.warehouse.path());
    let error = bed
        .catalog()
        .await
        .drop_table(&name(table))
        .await
        .expect_err("refused");
    let message = error.message().to_string();
    for path in names {
        let path = path.to_str().expect("utf-8");
        assert!(message.contains(path), "{path} is not in: {message}");
    }
    assert!(message.contains("Nothing was deleted"), "{message}");
    assert_eq!(tree(bed.warehouse.path()), before, "{message}");
    message
}

async fn assert_absent(bed: &Bed) {
    let other = bed.catalog().await;
    assert!(
        other
            .list_tables(&space("ns"))
            .await
            .expect("list")
            .is_empty()
    );
    assert!(!other.table_exists(&name("t")).await.expect("exists"));
    let missing = other.load_table(&name("t")).await.expect_err("dropped");
    assert_eq!(missing.kind(), ErrorKind::TableNotFound);
    assert_eq!(
        other.list_namespaces(None).await.expect("list"),
        [space("ns")]
    );
    assert!(
        other
            .list_namespaces(Some(&space("ns")))
            .await
            .expect("list")
            .is_empty()
    );
}

#[tokio::test]
async fn a_drop_removes_the_directory_and_no_target_of_a_link() {
    let bed = Bed::new();
    let outside = TempDir::new().expect("outside");
    let catalog = bed.with_table().await;
    put(&outside.path().join("data/row.parquet"));
    put(&outside.path().join("file"));
    put(&bed.path("ns/t/own/deep/notes.txt"));
    put(&bed.path("ns/t/data/part=1/row.parquet"));
    put(&bed.path("ns/beside"));
    symlink(outside.path().join("data"), bed.path("ns/t/data/elsewhere")).expect("link");
    symlink(outside.path().join("file"), bed.path("ns/t/file")).expect("link");
    symlink(outside.path().join("absent"), bed.path("ns/t/dangling")).expect("link");
    symlink(bed.path("ns/t"), bed.path("ns/t/loop")).expect("link");
    let before = tree(outside.path());
    catalog.drop_table(&name("t")).await.expect("drop");
    assert_absent(&bed).await;
    assert_eq!(tree(outside.path()), before);
    assert_eq!(
        tree(bed.warehouse.path()).into_keys().collect::<Vec<_>>(),
        [bed.path("ns"), bed.path("ns/beside")]
    );
    let again = catalog.drop_table(&name("t")).await.expect_err("gone");
    assert_eq!(again.kind(), ErrorKind::TableNotFound);
}

#[tokio::test]
async fn a_dropped_name_is_created_again_in_an_empty_directory() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    put(&bed.path("ns/t/data/old.parquet"));
    catalog.drop_table(&name("t")).await.expect("drop");
    catalog
        .create_table(&space("ns"), creation("t"))
        .await
        .expect("create");
    let mut files = tree(&bed.path("ns/t"));
    files.retain(|_, content| content != "directory");
    assert_eq!(
        files.into_keys().collect::<Vec<_>>(),
        [bed.path("ns/t/metadata/v1.metadata.json"), bed.hint("ns/t")]
    );
    catalog.drop_table(&name("t")).await.expect("drop");
    catalog
        .drop_namespace(&space("ns"))
        .await
        .expect("nothing is left");
    assert!(!bed.path("ns").exists());
}

#[tokio::test]
async fn a_link_to_the_warehouse_a_namespace_or_outside_is_refused() {
    let bed = Bed::new();
    let outside = TempDir::new().expect("outside");
    bed.with_table().await;
    let root = fs::canonicalize(bed.warehouse.path()).expect("root");
    let elsewhere = fs::canonicalize(outside.path()).expect("outside");
    for target in [
        root.clone(),
        root.join("other"),
        root.join("ns"),
        elsewhere.join("t"),
        elsewhere.clone(),
    ] {
        copy(&bed.path("ns/t/metadata"), &target.join("metadata"));
        let link = bed.path("ns/link");
        symlink(&target, &link).expect("link");
        let before = tree(outside.path());
        let message = refused(&bed, "link", &[&link, &target]).await;
        assert_eq!(tree(outside.path()), before);
        let reason = if target == root {
            "is the warehouse root"
        } else if target.starts_with(&root) {
            "is a namespace directory"
        } else {
            "lies outside the warehouse"
        };
        assert!(message.contains(reason), "{message}");
        fs::remove_file(link).expect("remove");
        fs::remove_dir_all(target.join("metadata")).expect("remove");
    }
}

#[tokio::test]
async fn a_namespace_that_leads_elsewhere_is_no_way_around_the_rules() {
    let bed = Bed::new();
    let outside = TempDir::new().expect("outside");
    bed.with_table().await;
    let elsewhere = fs::canonicalize(outside.path()).expect("outside");
    copy(&bed.path("ns/t"), &elsewhere.join("space/t"));
    symlink(elsewhere.join("space"), bed.path("away")).expect("link");
    copy(&bed.path("ns/t/metadata"), &bed.path("ns").join("metadata"));
    symlink(bed.warehouse.path(), bed.path("self")).expect("link");
    let catalog = bed.catalog().await;
    for (namespace, table, reason) in [
        ("away", "t", "lies outside the warehouse"),
        ("self", "ns", "is a namespace directory"),
    ] {
        let before = (tree(bed.warehouse.path()), tree(outside.path()));
        let ident = TableIdent::new(space(namespace), table.to_string());
        catalog.load_table(&ident).await.expect("loads");
        let error = catalog.drop_table(&ident).await.expect_err("refused");
        assert!(error.message().contains(reason), "{error}");
        assert_eq!((tree(bed.warehouse.path()), tree(outside.path())), before);
    }
}

#[tokio::test]
async fn a_directory_that_holds_another_table_is_refused() {
    let bed = Bed::new();
    bed.with_table().await;
    for (inner, file) in [
        ("ns/t/inner", "v1.metadata.json"),
        ("ns/t/data/a/b", "00001-x.metadata.json"),
        ("ns/t/metadata/deep", "v3.metadata.json.gz"),
    ] {
        let inner = bed.path(inner);
        put(&inner.join("metadata").join(file));
        let message = refused(&bed, "t", &[&bed.path("ns/t"), &inner]).await;
        assert!(message.contains("holds another table"), "{message}");
        fs::remove_dir_all(&inner).expect("remove");
    }
    let closed = bed.path("ns/t/closed");
    fs::create_dir(&closed).expect("directory");
    mode(&closed, 0o000);
    if fs::read_dir(&closed).is_err() {
        let error = bed
            .catalog()
            .await
            .drop_table(&name("t"))
            .await
            .expect_err("unknown");
        assert!(error.message().contains("could not be searched"), "{error}");
    }
    mode(&closed, 0o755);
    let catalog = bed.catalog().await;
    catalog.load_table(&name("t")).await.expect("loads");
    catalog.drop_table(&name("t")).await.expect("drop");
    assert_absent(&bed).await;
}

#[tokio::test]
async fn a_link_to_another_table_is_removed_and_the_table_stays() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let before = tree(bed.warehouse.path());
    symlink(bed.path("ns/t"), bed.path("ns/link")).expect("link");
    catalog.load_table(&name("link")).await.expect("loads");
    catalog.drop_table(&name("link")).await.expect("drop");
    assert_eq!(tree(bed.warehouse.path()), before);
    catalog.load_table(&name("t")).await.expect("loads");
}

#[tokio::test]
async fn a_registered_table_is_dropped_without_the_table_it_came_from() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let before = tree(bed.warehouse.path());
    let source = catalog.load_table(&name("t")).await.expect("load");
    let file = source.metadata_location().expect("location").to_string();
    let copy = catalog
        .register_table(&name("copy"), file)
        .await
        .expect("register");
    assert_eq!(copy.metadata().location(), source.metadata().location());
    catalog.drop_table(&name("copy")).await.expect("drop");
    assert_eq!(tree(bed.warehouse.path()), before);
}

#[tokio::test]
async fn a_table_that_does_not_load_is_not_dropped() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    fs::write(bed.path("ns/t/metadata/v2.metadata.json"), "{\"form").expect("file");
    let before = tree(bed.warehouse.path());
    assert!(catalog.drop_table(&name("t")).await.is_err());
    fs::write(bed.hint("ns/t"), "9").expect("hint");
    assert!(catalog.drop_table(&name("t")).await.is_err());
    fs::write(bed.hint("ns/t"), "1").expect("hint");
    assert_eq!(tree(bed.warehouse.path()), before);
}

#[tokio::test]
async fn a_table_that_cannot_be_moved_is_not_touched() {
    let bed = Bed::new();
    bed.with_table().await;
    mode(&bed.path("ns"), 0o555);
    let writable = fs::write(bed.path("ns/probe"), "").is_ok();
    if !writable {
        let message = refused(&bed, "t", &[&bed.path("ns/t")]).await;
        assert!(message.contains("could not be moved aside"), "{message}");
    }
    mode(&bed.path("ns"), 0o755);
}

#[tokio::test]
async fn what_a_drop_cannot_delete_is_hidden_and_removed_by_the_next_one() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    put(&bed.path("ns/t/data/row.parquet"));
    put(&bed.path("ns/t/closed/file"));
    mode(&bed.path("ns/t/closed"), 0o555);
    if fs::write(bed.path("ns/t/closed/probe"), "").is_ok() {
        return;
    }
    catalog.drop_table(&name("t")).await.expect("drop");
    assert_absent(&bed).await;
    let left = dropped(&bed);
    assert_eq!(left.len(), 1);
    let mut files = tree(&left[0]);
    files.retain(|_, content| content != "directory");
    let closed = left[0].join("t/closed");
    assert_eq!(files.into_keys().collect::<Vec<_>>(), [closed.join("file")]);
    let refused = catalog
        .drop_namespace(&space("ns"))
        .await
        .expect_err("a file is left");
    assert_eq!(refused.kind(), ErrorKind::NamespaceNotEmpty);
    mode(&closed, 0o755);
    catalog
        .create_table(&space("ns"), creation("u"))
        .await
        .expect("create");
    catalog.drop_table(&name("u")).await.expect("drop");
    assert!(dropped(&bed).is_empty());
}

fn full(_: &Path) -> io::Result<()> {
    Err(io::ErrorKind::StorageFull.into())
}

#[tokio::test]
async fn a_process_that_dies_in_a_drop_leaves_the_table_or_nothing_that_is_listed() {
    for step in [
        "checked",
        "created",
        "moved",
        "moved on a full disk",
        "half",
    ] {
        for finisher in ["drop table", "drop namespace"] {
            let bed = Bed::new();
            let catalog = bed.with_table().await;
            put(&bed.path("ns/t/data/row.parquet"));
            let before = tree(&bed.path("ns/t"));
            let layout = WarehouseLayout::new(bed.warehouse.path().to_path_buf());
            let ident = name("t");
            let TableDirectory::Own(directory) = droppable(&layout, &ident).expect("checked")
            else {
                panic!("not a link");
            };
            match step {
                "created" => {
                    let holder = bed.path(&format!("ns/.repark-dropped-{}", Uuid::new_v4()));
                    fs::create_dir(holder).expect("holder");
                }
                "moved" => {
                    set_aside(&ident, &directory, |holder| fs::create_dir(holder)).expect("moved");
                }
                "moved on a full disk" => {
                    set_aside(&ident, &directory, full).expect("moved");
                }
                "half" => {
                    let aside = set_aside(&ident, &directory, |holder| fs::create_dir(holder))
                        .expect("moved");
                    fs::remove_dir_all(aside.table.join("metadata")).expect("half");
                }
                "emptied" => {
                    let aside = set_aside(&ident, &directory, |holder| fs::create_dir(holder))
                        .expect("moved");
                    fs::remove_dir_all(aside.table).expect("emptied");
                }
                _ => {}
            }
            let kept = matches!(step, "checked" | "created");
            if kept {
                assert_eq!(tree(&bed.path("ns/t")), before, "{step}");
                let other = bed.catalog().await;
                assert_eq!(
                    other.list_tables(&space("ns")).await.expect("list"),
                    [name("t")],
                    "{step}"
                );
                other.load_table(&name("t")).await.expect("loads");
                assert!(
                    other
                        .list_namespaces(Some(&space("ns")))
                        .await
                        .expect("list")
                        .is_empty()
                );
            } else {
                assert_absent(&bed).await;
                assert_eq!(dropped(&bed).len(), 1, "{step}");
            }
            if finisher == "drop table" {
                catalog
                    .create_table(&space("ns"), creation("u"))
                    .await
                    .expect("create");
                catalog.drop_table(&name("u")).await.expect("drop");
                assert!(dropped(&bed).is_empty(), "{step}");
            }
            if kept {
                catalog.drop_table(&name("t")).await.expect("drop");
            }
            catalog
                .drop_namespace(&space("ns"))
                .await
                .expect("nothing is left");
            assert!(!bed.path("ns").exists(), "{step} {finisher}");
        }
    }
}

#[tokio::test]
async fn a_holder_that_another_session_swept_is_made_again() {
    let bed = Bed::new();
    bed.with_table().await;
    let swept = std::cell::Cell::new(0);
    let aside = set_aside(&name("t"), &bed.path("ns/t"), |holder| {
        swept.set(swept.get() + 1);
        if swept.get() < 3 {
            return Ok(());
        }
        fs::create_dir(holder)
    })
    .expect("the third holder stays");
    assert_eq!(swept.get(), 3);
    assert!(aside.table.join("metadata/v1.metadata.json").exists());
    assert_eq!(dropped(&bed), [aside.holder]);
}

#[tokio::test]
async fn a_table_created_inside_after_the_check_brings_the_directory_back() {
    let bed = Bed::new();
    bed.with_table().await;
    let ident = name("t");
    for create in [full, |holder: &Path| fs::create_dir(holder)] {
        let directory = bed.path("ns/t");
        put(&bed.path("ns/t/inner/metadata/v1.metadata.json"));
        let before = tree(bed.warehouse.path());
        let aside = set_aside(&ident, &directory, create).expect("moved");
        assert!(!directory.exists());
        let refused = refuse_new_table_inside(&ident, &aside).expect_err("another table");
        let inner = bed.path("ns/t/inner");
        assert!(
            refused.message().contains(inner.to_str().expect("utf-8")),
            "{refused}"
        );
        assert_eq!(tree(bed.warehouse.path()), before);
    }
}

#[tokio::test]
async fn only_directories_of_earlier_drops_are_removed() {
    let bed = Bed::new();
    let outside = TempDir::new().expect("outside");
    bed.with_table().await;
    let id = Uuid::new_v4();
    let of_a_drop = || format!("ns/.repark-dropped-{}", Uuid::new_v4());
    let two = of_a_drop();
    let link = bed.path(&of_a_drop());
    symlink(outside.path(), &link).expect("link");
    let kept = [
        bed.path("ns/.repark-dropped-not-an-id/t/file"),
        bed.path(&format!("ns/repark-dropped-{id}/t/file")),
        bed.path(&format!("ns/.repark-dropped-{id}")),
        bed.path(&format!("other/.repark-dropped-{id}/t/file")),
        bed.path(&of_a_drop())
            .join("t/inner/metadata/v1.metadata.json"),
        bed.path(&two).join("one/file"),
        bed.path(&two).join("two/file"),
        outside.path().join("t/file"),
    ];
    let finished = bed.path(&of_a_drop());
    for path in kept.iter().chain([&finished.join("t/file")]) {
        put(path);
    }
    let layout = WarehouseLayout::new(bed.warehouse.path().to_path_buf());
    remove_table(&layout, &name("t")).expect("drop");
    assert!(!bed.path("ns/t").exists());
    assert!(!finished.exists());
    for path in &kept {
        assert!(path.exists(), "{}", path.display());
    }
    assert!(link.is_symlink());
}

#[tokio::test]
async fn a_namespace_drop_finishes_earlier_drops_only_inside_the_warehouse() {
    let bed = Bed::new();
    let outside = TempDir::new().expect("outside");
    let catalog = bed.with_table().await;
    let left = outside
        .path()
        .join(format!(".repark-dropped-{}/t/file", Uuid::new_v4()));
    put(&left);
    symlink(outside.path(), bed.path("away")).expect("link");
    assert!(catalog.drop_namespace(&space("away")).await.is_err());
    assert!(left.exists());
}

#[tokio::test]
async fn names_of_dropped_directories_are_reserved() {
    let bed = Bed::new();
    let catalog = bed.with_table().await;
    let reserved = ".repark-dropped-x";
    let refused = catalog
        .create_table(&space("ns"), creation(reserved))
        .await
        .expect_err("reserved");
    assert!(refused.message().contains("reserved"), "{refused}");
    assert!(catalog.load_table(&name(reserved)).await.is_err());
    let namespace = NamespaceIdent::new(reserved.to_string());
    assert!(
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .is_err()
    );
    assert!(!bed.path(reserved).exists());
}

#[tokio::test]
async fn a_directory_that_is_already_gone_is_no_error() {
    let bed = Bed::new();
    bed.with_table().await;
    let aside = set_aside(&name("t"), &bed.path("ns/t"), |holder| {
        fs::create_dir(holder)
    })
    .expect("moved");
    fs::remove_dir_all(&aside.holder).expect("another process was faster");
    refuse_new_table_inside(&name("t"), &aside).expect("nothing inside");
    discard(&aside.holder, &aside.table);
    let gone = set_aside(&name("t"), &bed.path("ns/t"), |holder| {
        fs::create_dir(holder)
    })
    .expect_err("gone");
    assert_eq!(gone.kind(), ErrorKind::TableNotFound);
    assert!(dropped(&bed).is_empty());
}

#[tokio::test]
async fn a_link_in_the_place_of_the_moved_directory_is_not_followed() {
    let bed = Bed::new();
    let outside = TempDir::new().expect("directory");
    put(&outside.path().join("kept/file"));
    put(&outside.path().join("kept/inner/file"));
    let before = tree(outside.path());
    let holder = bed.path("ns/.repark-dropped-link");
    fs::create_dir_all(&holder).expect("holder");
    let table = holder.join("t");
    symlink(outside.path().join("kept"), &table).expect("link");
    mode(&holder, 0o555);
    let writable = fs::write(holder.join("probe"), "").is_ok();
    if !writable {
        discard(&holder, &table);
        assert!(table.is_symlink());
    }
    mode(&holder, 0o755);
    assert_eq!(tree(outside.path()), before);
    discard(&holder, &table);
    assert!(!holder.exists());
    assert_eq!(tree(outside.path()), before);
}
