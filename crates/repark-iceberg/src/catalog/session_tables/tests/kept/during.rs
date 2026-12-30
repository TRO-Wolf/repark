use super::*;

#[tokio::test]
async fn a_register_of_an_earlier_file_is_recorded_when_a_result_of_the_state_held_lands_during_it()
{
    let bed = hadoop_bed().await;
    let first = bed.session.load_table(&ident()).await.expect("load");
    let aside = TempDir::new().expect("a folder outside the table");
    let copy = aside.path().join("v1.metadata.json");
    let first_file = first.metadata_location().expect("a metadata file");
    std::fs::copy(first_file.trim_start_matches("file://"), &copy)
        .expect("copy the first metadata file");
    let held = bed.raw.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let base = first.clone();
    let commit = tokio::spawn(async move { written_data_commit(session.as_ref(), &base).await });
    held.reached.notified().await;
    let loaded = bed
        .session
        .load_table(&ident())
        .await
        .expect("a load of the applied commit");
    assert!(lists(&loaded, &first));
    assert!(holds(&bed.tables, &loaded));
    bed.raw
        .drop_table(&ident())
        .await
        .expect("another handle drops the table");
    let entered = bed.raw.hold(Hold::Commit);
    let session = Arc::clone(&bed.session);
    let path = copy.to_str().expect("utf-8 path").to_string();
    let registering = tokio::spawn(async move { session.register_table(&ident(), path).await });
    entered.reached.notified().await;
    held.open.notify_one();
    let committed = commit.await.expect("the commit");
    assert!(same_state(&committed, &loaded));
    entered.open.notify_one();
    let registered = registering
        .await
        .expect("the register")
        .expect("registered");
    assert!(same_state(&registered, &first));
    assert!(holds(&bed.tables, &registered));
}

#[tokio::test]
async fn a_register_of_an_earlier_file_is_recorded_when_a_held_back_result_lands_during_it() {
    let bed = hadoop_bed().await;
    let first = bed.session.load_table(&ident()).await.expect("load");
    let aside = TempDir::new().expect("a folder outside the table");
    let copy = aside.path().join("v1.metadata.json");
    let first_file = first.metadata_location().expect("a metadata file");
    std::fs::copy(first_file.trim_start_matches("file://"), &copy)
        .expect("copy the first metadata file");
    let held = bed.raw.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let base = first.clone();
    let commit = tokio::spawn(async move { written_data_commit(session.as_ref(), &base).await });
    held.reached.notified().await;
    let current = bed
        .raw
        .load_table(&ident())
        .await
        .expect("the raw catalog's state");
    let other = written_data_commit(bed.raw.as_ref(), &current).await;
    let loaded = bed
        .session
        .load_table(&ident())
        .await
        .expect("a load of the other handle's commit");
    assert!(same_state(&loaded, &other));
    assert!(holds(&bed.tables, &other));
    bed.raw
        .drop_table(&ident())
        .await
        .expect("another handle drops the table");
    let entered = bed.raw.hold(Hold::Commit);
    let session = Arc::clone(&bed.session);
    let path = copy.to_str().expect("utf-8 path").to_string();
    let registering = tokio::spawn(async move { session.register_table(&ident(), path).await });
    entered.reached.notified().await;
    held.open.notify_one();
    let committed = commit.await.expect("the commit");
    assert!(lists(&other, &committed));
    assert!(holds(&bed.tables, &other));
    entered.open.notify_one();
    let registered = registering
        .await
        .expect("the register")
        .expect("registered");
    assert!(same_state(&registered, &first));
    assert!(holds(&bed.tables, &registered));
}

#[tokio::test]
async fn a_register_of_an_earlier_file_is_recorded_when_a_refresh_of_the_state_held_lands_during_it()
 {
    let bed = hadoop_bed().await;
    let first = bed.session.load_table(&ident()).await.expect("load");
    let newest = written_states(&bed, 2).await;
    let aside = TempDir::new().expect("a folder outside the table");
    let copy = aside.path().join("v1.metadata.json");
    let first_file = first.metadata_location().expect("a metadata file");
    std::fs::copy(first_file.trim_start_matches("file://"), &copy)
        .expect("copy the first metadata file");
    let loaded = bed.raw.hold(Hold::Loaded);
    let session = Arc::clone(&bed.session);
    let refresh = tokio::spawn(async move { refresh_load(&session, &ident()).await });
    loaded.reached.notified().await;
    bed.raw
        .drop_table(&ident())
        .await
        .expect("another handle drops the table");
    let entered = bed.raw.hold(Hold::Commit);
    let session = Arc::clone(&bed.session);
    let path = copy.to_str().expect("utf-8 path").to_string();
    let registering = tokio::spawn(async move { session.register_table(&ident(), path).await });
    entered.reached.notified().await;
    loaded.open.notify_one();
    let refreshed = refresh
        .await
        .expect("the refresh")
        .expect("a refresh of the state held");
    assert!(same_state(&refreshed, &newest));
    assert!(holds(&bed.tables, &newest));
    entered.open.notify_one();
    let registered = registering
        .await
        .expect("the register")
        .expect("registered");
    assert!(same_state(&registered, &first));
    assert!(holds(&bed.tables, &registered));
}
