use crate::capability::{Capabilities, Capability, RowChange, RowMode};

#[test]
fn a_capability_set_is_sorted_and_distinct() {
    let set = Capabilities::new([
        Capability::TimeTravel,
        Capability::Read,
        Capability::Read,
        Capability::Delete(RowMode::MergeOnRead),
    ])
    .unwrap();
    assert_eq!(
        set.iter().collect::<Vec<_>>(),
        vec![
            Capability::Read,
            Capability::TimeTravel,
            Capability::Delete(RowMode::MergeOnRead)
        ]
    );
    assert!(set.supports(Capability::TimeTravel));
    assert!(!set.supports(Capability::Branches));
    assert!(!set.supports(Capability::Delete(RowMode::CopyOnWrite)));
    assert_eq!(set.mode(RowChange::Delete), Some(RowMode::MergeOnRead));
    assert_eq!(set.mode(RowChange::Update), None);
    assert!(set.changes_rows());
}

#[test]
fn a_row_change_has_one_mode() {
    let error = Capabilities::new([
        Capability::Update(RowMode::CopyOnWrite),
        Capability::Update(RowMode::MergeOnRead),
    ])
    .unwrap_err();
    assert!(error.message().contains("Update is declared in two modes"));
    let mixed = Capabilities::new([
        Capability::Delete(RowMode::MergeOnRead),
        Capability::Update(RowMode::CopyOnWrite),
    ])
    .unwrap();
    assert_eq!(mixed.mode(RowChange::Delete), Some(RowMode::MergeOnRead));
    assert_eq!(mixed.mode(RowChange::Update), Some(RowMode::CopyOnWrite));
    assert!(!Capabilities::default().changes_rows());
}
