use std::collections::BTreeMap;

use repark_connector_api::{
    Capabilities, Capability, PartitionField, Relation, RelationName, RowIdentifier, RowMode,
    SortField, TableDescription, Transform, Version, ViewDescription, ViewKind,
};
use repark_error::Error;
use repark_types::{DataType, Field, FieldId, Schema};

use super::{MemoryCatalog, Ref, Style};

pub const S1: i64 = 2_974_806_625_477_109_419;
pub const S2: i64 = 2_924_205_806_943_440_871;
pub const T1: i64 = 1_765_134_000_000_000;
pub const T2: i64 = 1_765_134_060_000_000;

fn id(value: i32) -> FieldId {
    FieldId::new(value)
}

#[must_use]
pub fn iceberg_metadata() -> Vec<Field> {
    vec![
        Field::new("_file", DataType::string(), false).with_id(id(2_147_483_646)),
        Field::new("_pos", DataType::Long, false).with_id(id(2_147_483_645)),
        Field::new("_spec_id", DataType::Integer, true).with_id(id(2_147_483_643)),
        Field::new("_partition", DataType::Struct(Vec::new()), true).with_id(id(2_147_483_642)),
        Field::new("_deleted", DataType::Boolean, false).with_id(id(2_147_483_644)),
    ]
}

#[must_use]
pub fn iceberg_v3_metadata() -> Vec<Field> {
    let mut fields = iceberg_metadata();
    fields.pop();
    fields.push(Field::new("_row_id", DataType::Long, true).with_id(id(2_147_483_540)));
    fields.push(
        Field::new("_last_updated_sequence_number", DataType::Long, true)
            .with_id(id(2_147_483_539)),
    );
    fields
}

fn string(name: &str) -> Field {
    Field::new(name, DataType::string(), true)
}

fn modes(delete: RowMode, update: RowMode, merge: RowMode) -> Vec<Capability> {
    vec![
        Capability::Read,
        Capability::Append,
        Capability::OverwriteByFilter,
        Capability::OverwriteDynamic,
        Capability::TimeTravel,
        Capability::Branches,
        Capability::Tags,
        Capability::SchemaEvolution,
        Capability::Delete(delete),
        Capability::Update(update),
        Capability::Merge(merge),
    ]
}

fn iceberg(
    namespace: &str,
    name: &str,
    fields: Vec<Field>,
    capabilities: Vec<Capability>,
    metadata: Vec<Field>,
) -> Result<TableDescription, Error> {
    let mut table = TableDescription::new(
        RelationName::named("ice", &[namespace], name),
        &format!("uuid-{namespace}-{name}"),
        Schema::new(fields),
    );
    table.metadata = Schema::new(metadata);
    table.row_id = Some(RowIdentifier {
        columns: vec![0, 1],
    });
    table.capabilities = Capabilities::new(capabilities)?;
    table.properties = BTreeMap::from([(
        "write.parquet.compression-codec".to_string(),
        "zstd".to_string(),
    )]);
    Ok(table)
}

fn session_table(namespace: &str, name: &str) -> Result<TableDescription, Error> {
    let mut table = TableDescription::new(
        RelationName::named("spark_catalog", &[namespace], name),
        &format!("spark_catalog.{namespace}.{name}"),
        Schema::new(vec![string("src")]),
    );
    table.capabilities = Capabilities::new([Capability::Read, Capability::Append])?;
    table.properties = BTreeMap::from([("provider".to_string(), "parquet".to_string())]);
    Ok(table)
}

fn temporary(name: &str, text: &str) -> Relation {
    Relation::View(ViewDescription::new(
        RelationName::session(&[], name),
        ViewKind::Temporary,
        text,
        ("spark_catalog", &["default"]),
        Schema::new(vec![Field::new("src", DataType::string(), false)]),
    ))
}

fn t_fields(added: bool) -> Vec<Field> {
    let mut fields = vec![
        string("src").with_id(id(1)),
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
    ];
    if added {
        fields.push(Field::new("added", DataType::Integer, true).with_id(id(6)));
    }
    fields
}

fn sorted() -> Result<TableDescription, Error> {
    let mut sorted = iceberg(
        "ns",
        "sorted",
        vec![
            Field::new("id", DataType::Long, true).with_id(id(1)),
            string("v").with_id(id(2)),
            Field::new("d", DataType::Date, true).with_id(id(3)),
        ],
        modes(
            RowMode::CopyOnWrite,
            RowMode::CopyOnWrite,
            RowMode::CopyOnWrite,
        ),
        iceberg_metadata(),
    )?;
    sorted.partitioning = vec![
        PartitionField {
            source: vec![2],
            transform: Transform::Day,
            name: "d_day".to_string(),
        },
        PartitionField {
            source: vec![1],
            transform: Transform::Truncate(2),
            name: "v_trunc".to_string(),
        },
    ];
    sorted.sort_order = vec![
        SortField {
            source: vec![0],
            transform: Transform::Identity,
            ascending: false,
            nulls_first: false,
        },
        SortField {
            source: vec![1],
            transform: Transform::Identity,
            ascending: true,
            nulls_first: true,
        },
    ];
    Ok(sorted)
}

fn add_iceberg(catalog: &mut MemoryCatalog) -> Result<(), Error> {
    let cow = RowMode::CopyOnWrite;
    let mor = RowMode::MergeOnRead;
    let mut t = iceberg(
        "ns",
        "t",
        t_fields(false),
        modes(cow, cow, cow),
        iceberg_metadata(),
    )?;
    t.partitioning = vec![PartitionField {
        source: vec![1],
        transform: Transform::Bucket(4),
        name: "id_bucket".to_string(),
    }];
    t.version = Version::current(Some(S1));
    let name = t.name.clone();
    catalog.table(t, T1)?;
    catalog.commit(&name, Schema::new(t_fields(true)), S2, T2)?;
    catalog.reference(&name, Ref::Branch("b".to_string()), S1)?;
    catalog.reference(&name, Ref::Tag("tg".to_string()), S1)?;
    let mut merge_on_read = iceberg(
        "ns",
        "mor",
        vec![string("v")],
        modes(mor, mor, mor),
        iceberg_metadata(),
    )?;
    for change in ["delete", "update", "merge"] {
        merge_on_read
            .properties
            .insert(format!("write.{change}.mode"), "merge-on-read".to_string());
    }
    catalog.table(merge_on_read, T1)?;
    let mut mixed = iceberg(
        "ns",
        "mixed",
        vec![string("v")],
        modes(mor, cow, cow),
        iceberg_metadata(),
    )?;
    mixed
        .properties
        .insert("write.delete.mode".to_string(), "merge-on-read".to_string());
    mixed
        .properties
        .insert("write.update.mode".to_string(), "copy-on-write".to_string());
    catalog.table(mixed, T1)?;
    let mut v3 = modes(cow, cow, cow);
    v3.push(Capability::RowLineage);
    catalog.table(
        iceberg("ns", "t3", vec![string("src")], v3, iceberg_v3_metadata())?,
        T1,
    )?;
    catalog.table(sorted()?, T1)?;
    catalog.table(
        iceberg(
            "other",
            "t",
            vec![string("src").with_id(id(1))],
            modes(cow, cow, cow),
            iceberg_metadata(),
        )?,
        T1,
    )
}

pub fn suite_catalog() -> Result<MemoryCatalog, Error> {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"], &["sdb"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"], &["other"]]);
    catalog.table(session_table("default", "t")?, 0)?;
    catalog.table(session_table("sdb", "t")?, 0)?;
    catalog.view(ViewDescription::new(
        RelationName::named("spark_catalog", &["default"], "pv"),
        ViewKind::Permanent,
        "SELECT src FROM t",
        ("spark_catalog", &["default"]),
        Schema::new(vec![string("src")]),
    ))?;
    add_iceberg(&mut catalog)?;
    catalog.temporary(temporary("t", "SELECT 'temp.t' AS src"))?;
    catalog.temporary(temporary("tv", "SELECT 'temp.tv' AS src"))?;
    catalog.temporary(Relation::View(ViewDescription::new(
        RelationName::session(&["global_temp"], "gv"),
        ViewKind::GlobalTemporary,
        "SELECT 'global' AS src",
        ("spark_catalog", &["default"]),
        Schema::new(vec![Field::new("src", DataType::string(), false)]),
    )))?;
    Ok(catalog)
}
