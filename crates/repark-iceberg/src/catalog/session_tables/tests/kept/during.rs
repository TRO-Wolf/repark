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

#[tokio::test]
async fn a_register_result_that_arrives_after_a_later_commits_result_leaves_the_later_one() {
    let bed = hadoop_bed().await;
    let first = bed.session.load_table(&ident()).await.expect("load");
    let aside = TempDir::new().expect("a folder outside the table");
    let copy = aside.path().join("v1.metadata.json");
    let first_file = first.metadata_location().expect("a metadata file");
    std::fs::copy(first_file.trim_start_matches("file://"), &copy)
        .expect("copy the first metadata file");
    bed.raw
        .drop_table(&ident())
        .await
        .expect("another handle drops the table");
    let gate = bed.raw.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let path = copy.to_str().expect("utf-8 path").to_string();
    let registering = tokio::spawn(async move { session.register_table(&ident(), path).await });
    gate.reached.notified().await;
    let loaded = bed
        .session
        .load_table(&ident())
        .await
        .expect("a load of the registered table");
    let later = written_data_commit(bed.session.as_ref(), &loaded).await;
    assert!(holds(&bed.tables, &later));
    gate.open.notify_one();
    let registered = registering
        .await
        .expect("the register")
        .expect("registered");
    assert!(same_state(&registered, &loaded));
    assert!(lists(&later, &registered));
    assert!(holds(&bed.tables, &later));
}

#[tokio::test]
async fn a_replace_result_that_arrives_after_a_later_commits_result_leaves_the_later_one() {
    let bed = bed().await;
    let tables = tables(&bed);
    let base = bed.session.load_table(&ident()).await.expect("load");
    let gate = bed.counted.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let replacing = tokio::spawn(async move { replaced(session.as_ref(), &base).await });
    gate.reached.notified().await;
    let loaded = bed
        .session
        .load_table(&ident())
        .await
        .expect("a load of the replacement");
    let later = data_commit(bed.session.as_ref(), &loaded).await;
    assert!(holds(&tables, &later));
    gate.open.notify_one();
    let replacement = replacing.await.expect("the replace");
    assert!(same_state(&loaded, &replacement));
    assert!(lists(&later, &replacement));
    assert!(holds(&tables, &later));
}

#[tokio::test]
async fn a_published_create_result_that_arrives_after_a_later_commits_result_leaves_the_later_one()
{
    let bed = bed().await;
    let tables = tables(&bed);
    let source = bed.session.load_table(&ident()).await.expect("load");
    let named = TableIdent::from_strs(["ns", "u"]).expect("ident");
    let mut creation = plain_creation();
    creation.name = "u".to_string();
    creation.location = Some(format!("{}-published", source.metadata().location()));
    let staged =
        StagedTableTransaction::begin_create(source.file_io().clone(), named.clone(), creation)
            .await
            .expect("stage a create");
    let gate = bed.counted.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let publishing = tokio::spawn(async move { staged.commit(session.as_ref()).await });
    gate.reached.notified().await;
    let loaded = bed
        .session
        .load_table(&named)
        .await
        .expect("a load of the published table");
    let later = data_commit(bed.session.as_ref(), &loaded).await;
    assert!(holds_at(&tables, &named, &later));
    gate.open.notify_one();
    let published = publishing.await.expect("the publish").expect("published");
    assert!(same_state(&published, &loaded));
    assert!(lists(&later, &published));
    assert!(holds_at(&tables, &named, &later));
}

#[tokio::test]
async fn a_commit_is_recorded_when_a_load_of_its_own_state_is_recorded_during_it() {
    let bed = bed().await;
    let tables = tables(&bed);
    let base = bed.session.load_table(&ident()).await.expect("load");
    let gate = bed.counted.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let commit = tokio::spawn(async move { data_commit(session.as_ref(), &base).await });
    gate.reached.notified().await;
    let before = tables.epoch("c", &ident());
    let fresh = bed
        .session
        .load_table(&ident())
        .await
        .expect("a load of the applied commit");
    assert!(tables.epoch("c", &ident()) > before);
    assert!(holds(&tables, &fresh));
    gate.open.notify_one();
    let committed = commit.await.expect("the commit");
    assert!(same_state(&fresh, &committed));
    assert!(holds(&tables, &committed));
}

#[tokio::test]
async fn a_commit_is_recorded_when_a_refresh_of_its_base_is_recorded_during_it() {
    let bed = bed().await;
    let tables = tables(&bed);
    let base = bed.session.load_table(&ident()).await.expect("load");
    let gate = bed.counted.hold(Hold::Commit);
    let session = Arc::clone(&bed.session);
    let commit = tokio::spawn(async move { data_commit(session.as_ref(), &base).await });
    gate.reached.notified().await;
    let before = tables.epoch("c", &ident());
    let refreshed = refresh_load(&bed.session, &ident())
        .await
        .expect("a refresh during the commit");
    assert!(tables.epoch("c", &ident()) > before);
    assert!(holds(&tables, &refreshed));
    gate.open.notify_one();
    let committed = commit.await.expect("the commit");
    assert!(lists(&committed, &refreshed));
    assert!(holds(&tables, &committed));
}

#[tokio::test]
async fn a_commit_retried_after_a_conflict_is_recorded_over_the_state_its_refresh_recorded() {
    let bed = bed().await;
    let tables = tables(&bed);
    let base = bed.session.load_table(&ident()).await.expect("load");
    let gate = bed.counted.hold(Hold::Commit);
    let session = Arc::clone(&bed.session);
    let commit = tokio::spawn(async move { data_commit(session.as_ref(), &base).await });
    gate.reached.notified().await;
    let current = bed
        .counted
        .load_table(&ident())
        .await
        .expect("the raw catalog's state");
    let other = snapshot_commit(bed.counted.as_ref(), &current)
        .await
        .expect("another writer's commit");
    gate.open.notify_one();
    let committed = commit.await.expect("the commit after its retry");
    assert!(lists(&committed, &other));
    assert!(holds(&tables, &committed));
}

#[tokio::test]
async fn two_session_handles_of_one_catalog_name_keep_the_later_of_two_commits() {
    let bed = bed().await;
    let tables = tables(&bed);
    let (second, _) = session_catalog_provider(&bed.context, "c", Arc::clone(&bed.guarded))
        .await
        .expect("a second handle of the name");
    let base = bed.session.load_table(&ident()).await.expect("load");
    let gate = bed.counted.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let first = tokio::spawn(async move { data_commit(session.as_ref(), &base).await });
    gate.reached.notified().await;
    let later = set_property(&second, "later").await;
    assert!(holds(&tables, &later));
    gate.open.notify_one();
    let first = first.await.expect("the first commit");
    assert!(lists(&later, &first));
    assert!(holds(&tables, &later));
}

#[tokio::test]
async fn a_register_of_an_earlier_file_over_the_live_table_is_refused_and_leaves_the_record() {
    let bed = hadoop_bed().await;
    let first = bed.session.load_table(&ident()).await.expect("load");
    let newest = written_states(&bed, 2).await;
    let aside = TempDir::new().expect("a folder outside the table");
    let copy = aside.path().join("v1.metadata.json");
    let first_file = first.metadata_location().expect("a metadata file");
    std::fs::copy(first_file.trim_start_matches("file://"), &copy)
        .expect("copy the first metadata file");
    let refused = bed
        .session
        .register_table(&ident(), copy.to_str().expect("utf-8 path").to_string())
        .await;
    assert!(refused.is_err());
    assert!(holds(&bed.tables, &newest));
}

#[tokio::test]
async fn a_register_result_that_arrives_after_a_later_commit_rewrote_the_held_states_file_name_leaves_the_later_one()
 {
    let bed = hadoop_bed().await;
    let first = bed.session.load_table(&ident()).await.expect("load");
    let aside = TempDir::new().expect("a folder outside the table");
    let copy = aside.path().join("v1.metadata.json");
    let first_file = first.metadata_location().expect("a metadata file");
    std::fs::copy(first_file.trim_start_matches("file://"), &copy)
        .expect("copy the first metadata file");
    let second = written_data_commit(bed.session.as_ref(), &first).await;
    assert!(holds(&bed.tables, &second));
    bed.raw
        .drop_table(&ident())
        .await
        .expect("another handle drops the table");
    let gate = bed.raw.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let path = copy.to_str().expect("utf-8 path").to_string();
    let registering = tokio::spawn(async move { session.register_table(&ident(), path).await });
    gate.reached.notified().await;
    let current = bed
        .raw
        .load_table(&ident())
        .await
        .expect("the registered table");
    let other = written_data_commit(bed.raw.as_ref(), &current).await;
    assert_eq!(other.metadata_location(), second.metadata_location());
    assert_eq!(other.metadata().uuid(), second.metadata().uuid());
    assert_ne!(
        other.metadata().last_updated_ms(),
        second.metadata().last_updated_ms()
    );
    let loaded = bed
        .session
        .load_table(&ident())
        .await
        .expect("a load of the other handle's commit");
    assert!(same_state(&loaded, &other));
    assert!(holds(&bed.tables, &other));
    gate.open.notify_one();
    let registered = registering
        .await
        .expect("the register")
        .expect("registered");
    assert!(same_state(&registered, &first));
    assert!(lists(&other, &registered));
    assert!(holds(&bed.tables, &other));
}

#[tokio::test]
async fn a_commit_result_that_arrives_after_a_refresh_recorded_a_later_commit_leaves_the_later_one()
{
    let bed = bed().await;
    let tables = tables(&bed);
    let base = bed.session.load_table(&ident()).await.expect("load");
    let gate = bed.counted.hold(Hold::Result);
    let session = Arc::clone(&bed.session);
    let commit = tokio::spawn(async move { data_commit(session.as_ref(), &base).await });
    gate.reached.notified().await;
    let current = bed
        .counted
        .load_table(&ident())
        .await
        .expect("the applied commit");
    let other = data_commit(bed.counted.as_ref(), &current).await;
    let refreshed = refresh_load(&bed.session, &ident())
        .await
        .expect("a refresh of the other handle's commit");
    assert!(same_state(&refreshed, &other));
    assert!(holds(&tables, &other));
    gate.open.notify_one();
    let committed = commit.await.expect("the commit");
    assert!(lists(&other, &committed));
    assert!(holds(&tables, &other));
}
