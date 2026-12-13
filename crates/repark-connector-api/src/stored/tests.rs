use std::collections::BTreeMap;

use repark_error::text::{print_value, read_value};
use repark_plan_logical::Selector;

use crate::capability::{Capabilities, Capability, RowMode};
use crate::describe::tests::{iceberg_table, temporary_view};
use crate::describe::{
    Relation, SortField, TableDescription, TimeTravel, Transform, Version, ViewKind,
};
use crate::name::RelationName;

fn round_trip(relation: &Relation) {
    let text = print_value(relation).expect("a stored text");
    let back: Relation = read_value(&text).unwrap();
    assert_eq!(&back, relation, "{text}");
    assert_eq!(print_value(&back).expect("a stored text"), text);
}

#[test]
fn a_table_and_a_view_read_back_equal() {
    let mut table = iceberg_table();
    table.sort_order = vec![SortField {
        source: vec![2, 0],
        transform: Transform::Truncate(2),
        ascending: false,
        nulls_first: false,
    }];
    table.properties =
        BTreeMap::from([("write.delete.mode".to_string(), "copy-on-write".to_string())]);
    table.version = Version {
        selector: Selector::Timestamp(1_700_000_000_000_000),
        snapshot: Some(2),
    };
    round_trip(&Relation::Table(table.clone()));
    table.name.catalog = repark_plan_logical::CatalogRef::Session;
    table.version = Version::current(None);
    round_trip(&Relation::Table(table));
    let mut view = temporary_view("tv", "SELECT 'a\"b' AS src");
    view.settings = BTreeMap::from([("spark.sql.ansi.enabled".to_string(), "false".to_string())]);
    view.temporaries = vec![vec!["t".to_string()]];
    round_trip(&Relation::View(view.clone()));
    view.kind = ViewKind::Permanent;
    view.temporaries.clear();
    view.name = RelationName::named("spark_catalog", &["default"], "pv");
    round_trip(&Relation::View(view));
    let travel = TimeTravel::Timestamp(-5);
    assert_eq!(
        read_value::<TimeTravel>(&print_value(&travel).expect("a stored text")).unwrap(),
        travel
    );
}

fn printed_broken(change: impl FnOnce(&mut TableDescription)) -> String {
    let mut table = iceberg_table();
    change(&mut table);
    assert!(table.check().is_err());
    print_value(&Relation::Table(table)).expect("a stored text")
}

#[test]
fn a_damaged_text_is_refused() {
    let mut mixed = iceberg_table();
    mixed.capabilities = Capabilities::new([
        Capability::Delete(RowMode::MergeOnRead),
        Capability::Update(RowMode::CopyOnWrite),
    ])
    .unwrap();
    let mixed = print_value(&Relation::Table(mixed)).expect("a stored text");
    let text = print_value(&Relation::Table(iceberg_table())).expect("a stored text");
    let damaged = [
        text.replacen("(table", "(relation", 1),
        text.replacen(":identity", ":identiti", 1),
        text.replacen("time_travel", "time_trip", 1),
        text.replacen("(named", "(nameless", 1),
        mixed.replacen("(update", "(delete", 1),
        printed_broken(|table| table.partitioning[0].transform = Transform::Bucket(0)),
        printed_broken(|table| table.row_id = None),
        printed_broken(|table| {
            table.version = Version {
                selector: Selector::Snapshot(3),
                snapshot: Some(2),
            };
        }),
        text[..text.len() / 2].to_string(),
        format!("{text} extra"),
        String::new(),
    ];
    for bad in damaged {
        assert_ne!(bad, text);
        assert!(read_value::<Relation>(&bad).is_err(), "{bad}");
    }
}
