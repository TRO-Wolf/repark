use repark_error::Condition;
use repark_plan_logical::Selector;
use repark_types::{DataType, Field, FieldId, Schema};

use crate::capability::{Capabilities, Capability, RowMode};
use crate::describe::{
    PartitionField, RowIdentifier, TableDescription, TimeTravel, Transform, Version,
    ViewDescription, ViewKind,
};
use crate::name::RelationName;

fn id(value: i32) -> FieldId {
    FieldId::new(value)
}

pub(crate) fn iceberg_metadata() -> Schema {
    Schema::new(vec![
        Field::new("_file", DataType::string(), false).with_id(id(2_147_483_646)),
        Field::new("_pos", DataType::Long, false).with_id(id(2_147_483_645)),
        Field::new("_spec_id", DataType::Integer, true).with_id(id(2_147_483_643)),
        Field::new(
            "_partition",
            DataType::Struct(vec![Field::new("id_bucket", DataType::Integer, true)]),
            true,
        )
        .with_id(id(2_147_483_642)),
        Field::new("_deleted", DataType::Boolean, false).with_id(id(2_147_483_644)),
    ])
}

pub(crate) fn iceberg_table() -> TableDescription {
    let schema = Schema::new(vec![
        Field::new("src", DataType::string(), true).with_id(id(1)),
        Field::new("id", DataType::Long, false)
            .with_id(id(2))
            .with_comment("the key"),
        Field::new(
            "p",
            DataType::Struct(vec![
                Field::new("a", DataType::Integer, true).with_id(id(4)),
                Field::new("b", DataType::array(DataType::string(), true), true).with_id(id(5)),
            ]),
            true,
        )
        .with_id(id(3)),
    ]);
    let mut table = TableDescription::new(RelationName::named("ice", &["ns"], "t"), "u-1", schema);
    table.metadata = iceberg_metadata();
    table.row_id = Some(RowIdentifier {
        columns: vec![0, 1],
    });
    table.partitioning = vec![PartitionField {
        source: vec![1],
        transform: Transform::Bucket(4),
        name: "id_bucket".to_string(),
    }];
    table.version = Version::current(Some(2));
    table.capabilities = Capabilities::new([
        Capability::Read,
        Capability::Append,
        Capability::OverwriteByFilter,
        Capability::OverwriteDynamic,
        Capability::TimeTravel,
        Capability::Branches,
        Capability::Tags,
        Capability::SchemaEvolution,
        Capability::Delete(RowMode::CopyOnWrite),
        Capability::Update(RowMode::CopyOnWrite),
        Capability::Merge(RowMode::CopyOnWrite),
    ])
    .unwrap();
    table
}

pub(crate) fn temporary_view(name: &str, text: &str) -> ViewDescription {
    ViewDescription::new(
        RelationName::session(&[], name),
        ViewKind::Temporary,
        text,
        ("spark_catalog", &["default"]),
        Schema::new(vec![Field::new("src", DataType::string(), false)]),
    )
}

#[test]
fn a_well_formed_table_and_view_pass_the_check() {
    iceberg_table().check().unwrap();
    temporary_view("tv", "SELECT 'temp.tv' AS src")
        .check()
        .unwrap();
}

#[test]
fn a_version_answers_only_the_travel_it_was_asked_for() {
    let snapshot = Version {
        selector: Selector::Snapshot(7),
        snapshot: Some(7),
    };
    assert!(snapshot.answers(&TimeTravel::Version("7".to_string())));
    assert!(!snapshot.answers(&TimeTravel::Version("8".to_string())));
    assert!(!snapshot.answers(&TimeTravel::Timestamp(7)));
    let branch = Version {
        selector: Selector::Branch("b".to_string()),
        snapshot: Some(1),
    };
    assert!(branch.answers(&TimeTravel::Version("b".to_string())));
    assert!(!Version::current(Some(1)).answers(&TimeTravel::Version("1".to_string())));
}

#[test]
fn a_version_built_for_a_travel_answers_that_travel_and_no_other() {
    let travels = [
        TimeTravel::Version("7".to_string()),
        TimeTravel::Version("audit".to_string()),
        TimeTravel::Timestamp(1_700_000_000_000_000),
    ];
    for (index, travel) in travels.iter().enumerate() {
        let version = Version::answering(travel);
        assert_eq!(version.snapshot, None);
        for (other, asked) in travels.iter().enumerate() {
            assert_eq!(
                version.answers(asked),
                index == other,
                "{travel:?} {asked:?}"
            );
        }
    }
}

#[test]
fn two_versions_of_one_table_share_its_identity() {
    let current = iceberg_table();
    let mut older = iceberg_table();
    older.version = Version {
        selector: Selector::Snapshot(1),
        snapshot: Some(1),
    };
    assert!(current.same_table(&older));
    assert_ne!(current, older);
    let mut other = iceberg_table();
    other.identity = "u-2".to_string();
    assert!(!current.same_table(&other));
}

#[test]
fn the_check_refuses_broken_descriptions() {
    let refused = |table: TableDescription| {
        let error = table.check().unwrap_err();
        assert_eq!(error.condition(), Condition::InternalError);
        error.message()
    };
    let mut no_row_id = iceberg_table();
    no_row_id.row_id = None;
    assert!(refused(no_row_id).contains("without a row identifier"));
    let mut twice = iceberg_table();
    twice.metadata = Schema::new(vec![
        Field::new("_file", DataType::string(), false).with_id(id(1)),
        Field::new("_pos", DataType::Long, false),
    ]);
    assert!(refused(twice).contains("field id 1 is used twice"));
    let mut bad_snapshot = iceberg_table();
    bad_snapshot.version = Version {
        selector: Selector::Snapshot(3),
        snapshot: Some(4),
    };
    assert!(refused(bad_snapshot).contains("snapshot selector 3"));
    let mut no_branches = iceberg_table();
    no_branches.capabilities = Capabilities::new([Capability::Read]).unwrap();
    no_branches.row_id = None;
    no_branches.version = Version {
        selector: Selector::Branch("b".to_string()),
        snapshot: Some(1),
    };
    assert!(refused(no_branches).contains("Branches"));
    let mut bad_partition = iceberg_table();
    bad_partition.partitioning[0].source = vec![2, 9];
    assert!(refused(bad_partition).contains("partition field"));
    let mut zero = iceberg_table();
    zero.partitioning[0].transform = Transform::Bucket(0);
    assert!(refused(zero).contains("width 0"));
    let mut row_id = iceberg_table();
    row_id.row_id = Some(RowIdentifier {
        columns: vec![0, 0],
    });
    assert!(refused(row_id).contains("row identifier"));
}

#[test]
fn a_view_must_fit_its_kind() {
    let mut permanent = temporary_view("pv", "SELECT 1");
    permanent.kind = ViewKind::Permanent;
    assert!(permanent.check().is_err());
    permanent.name = RelationName::named("spark_catalog", &["default"], "pv");
    permanent.check().unwrap();
    permanent.temporaries = vec![vec!["tv".to_string()]];
    assert!(permanent.check().is_err());
    let mut global = temporary_view("gv", "SELECT 1");
    global.kind = ViewKind::GlobalTemporary;
    assert!(global.check().is_err());
    global.name = RelationName::session(&["global_temp"], "gv");
    global.check().unwrap();
    let mut empty = temporary_view("tv", " ");
    assert!(empty.check().is_err());
    empty.text = "SELECT 1".to_string();
    empty.query_columns.clear();
    assert!(empty.check().is_err());
}
