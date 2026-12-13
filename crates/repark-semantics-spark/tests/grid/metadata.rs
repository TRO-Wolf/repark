use repark_analyzer::{Inputs, ViewBodies, analyze, refers, travel_of};
use repark_conf::Settings;
use repark_connector_api::{
    Capabilities, Capability, Context, Descriptions, Reference, Relation, RelationLookup,
    RelationName, TableDescription, Version, ViewDescription, ViewKind,
};
use repark_error::Error;
use repark_parser_spark::{ParseOptions, parse_statement};
use repark_plan_logical::{ColumnId, Node, Plan, ScanSource, Statement, validate, walk};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Ref, Style, iceberg_v3_metadata};
use repark_types::{DataType, Field, FieldId, Schema};

use crate::support::{World, bind, every_function, fixture, is_not_yet};

const VR: &str = "SELECT id, _row_id FROM ice.ns.t3";

const T2: [i64; 2] = [1_765_432_522_870_424_601, 506_710_073_317_909_273];
const T3: [i64; 4] = [
    1_040_374_968_222_567_241,
    5_297_523_693_718_846_686,
    4_509_846_894_797_435_095,
    6_650_815_180_417_673_237,
];

fn hidden(name: &str, data_type: DataType, nullable: bool, id: i32) -> Field {
    Field::new(name, data_type, nullable).with_id(FieldId::new(id))
}

fn metadata(third: bool, partition: Vec<Field>) -> Schema {
    let mut fields = vec![
        hidden("_spec_id", DataType::Integer, true, 2_147_483_643),
        hidden(
            "_partition",
            DataType::Struct(partition),
            true,
            2_147_483_642,
        ),
        hidden("_file", DataType::string(), false, 2_147_483_646),
        hidden("_pos", DataType::Long, false, 2_147_483_645),
        hidden("_deleted", DataType::Boolean, false, 2_147_483_644),
    ];
    if third {
        fields.push(hidden("_row_id", DataType::Long, true, 2_147_483_540));
        fields.push(hidden(
            "_last_updated_sequence_number",
            DataType::Long,
            true,
            2_147_483_539,
        ));
    }
    Schema::new(fields)
}

fn data(columns: &[(&str, DataType)]) -> Schema {
    Schema::new(
        columns
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
            .collect(),
    )
}

fn sales() -> Schema {
    data(&[
        ("id", DataType::Integer),
        ("cat", DataType::string()),
        ("v", DataType::Long),
    ])
}

fn place(
    catalog: &mut MemoryCatalog,
    name: &str,
    schema: &Schema,
    hidden: Schema,
    history: &[i64],
) {
    let relation = RelationName::named("ice", &["ns"], name);
    let mut table =
        TableDescription::new(relation.clone(), &format!("uuid-{name}"), schema.clone());
    table.metadata = hidden;
    table.capabilities = Capabilities::new([
        Capability::Read,
        Capability::TimeTravel,
        Capability::Branches,
        Capability::Tags,
    ])
    .unwrap();
    table.version = Version::current(history.first().copied());
    catalog.table(table, 1).unwrap();
    for (at, snapshot) in (2_i64..).zip(history.iter().skip(1)) {
        catalog
            .commit(&relation, schema.clone(), *snapshot, at)
            .unwrap();
    }
}

fn measured() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let cat = || Field::new("cat", DataType::string(), true);
    let bucket = Field::new("id_bucket_2", DataType::Integer, true);
    place(
        &mut catalog,
        "t2",
        &sales(),
        metadata(false, Vec::new()),
        &T2,
    );
    place(
        &mut catalog,
        "t3",
        &sales(),
        metadata(true, vec![cat()]),
        &T3,
    );
    let t3 = RelationName::named("ice", &["ns"], "t3");
    catalog
        .reference(&t3, Ref::Branch("b1".to_string()), T3[0])
        .unwrap();
    let t4 = data(&[("id", DataType::Integer), ("w", DataType::string())]);
    place(&mut catalog, "t4", &t4, metadata(true, Vec::new()), &[6]);
    let tu = data(&[("id", DataType::Integer), ("_deleted", DataType::Boolean)]);
    place(&mut catalog, "tu", &tu, metadata(false, Vec::new()), &[1]);
    let tuf = data(&[("id", DataType::Integer), ("_file", DataType::string())]);
    place(&mut catalog, "tuf", &tuf, metadata(false, Vec::new()), &[2]);
    let tu3 = data(&[("id", DataType::Integer), ("_row_id", DataType::string())]);
    place(&mut catalog, "tu3", &tu3, metadata(true, Vec::new()), &[3]);
    let te = data(&[("id", DataType::Integer), ("cat", DataType::string())]);
    place(
        &mut catalog,
        "te",
        &te,
        metadata(false, vec![cat(), bucket]),
        &[4],
    );
    let view = |name: RelationName, kind: ViewKind, text: &str, schema: Schema| {
        ViewDescription::new(name, kind, text, ("spark_catalog", &["default"]), schema)
    };
    let lineage = data(&[("id", DataType::Integer), ("_row_id", DataType::Long)]);
    for (name, text, schema) in [
        ("vt3", "SELECT * FROM ice.ns.t3", sales()),
        ("vr", VR, lineage),
    ] {
        let temporary = view(
            RelationName::session(&[], name),
            ViewKind::Temporary,
            text,
            schema,
        );
        catalog.temporary(Relation::View(temporary)).unwrap();
    }
    let pv = RelationName::named("spark_catalog", &["default"], "pv");
    catalog
        .view(view(
            pv,
            ViewKind::Permanent,
            "SELECT * FROM ice.ns.t3",
            sales(),
        ))
        .unwrap();
    World {
        catalog,
        context: Context::spark(&["ice"]),
    }
}

fn outcome(world: &World, sql: &str) -> Result<Statement, String> {
    match bind(world, sql, false, &every_function()) {
        Ok(statement) => Ok(statement),
        Err(error) if is_not_yet(&error) => Err(format!(
            "fall:{}",
            error.parameter("construct").unwrap_or_default()
        )),
        Err(error) => {
            eprintln!("{sql}: {error}");
            Err(format!("error:{}", error.condition().name()))
        }
    }
}

fn shown(statement: &Statement) -> [String; 3] {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| column.column.data_type.simple_string())
        .collect();
    let nullable: Vec<String> = output
        .iter()
        .map(|column| column.column.nullable.to_string())
        .collect();
    [names.join("|"), types.join("|"), nullable.join("|")]
}

fn travelled(world: &World, sql: &str) -> Result<Statement, Error> {
    let statement = parse_statement(sql, &ParseOptions::default())?;
    let settings = Settings::new().snapshot();
    let references: Vec<Reference> = refers(&statement)
        .relations
        .iter()
        .map(|written| Reference {
            parts: written.parts.clone(),
            travel: written
                .time_travel
                .as_ref()
                .and_then(|clause| travel_of(clause, &Spark, &settings).ok()),
        })
        .collect();
    let mut descriptions = Descriptions::new(world.catalog.temporaries().to_vec())?;
    for request in descriptions.requests(&world.context, &references)? {
        let answer = world.catalog.describe(&request);
        descriptions.add(request, answer);
    }
    let views = ViewBodies::new();
    let functions = every_function();
    let inputs = Inputs {
        relations: &descriptions,
        context: &world.context,
        views: &views,
        functions: &functions,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: Some(sql),
    };
    let bound = analyze(&statement, &inputs)?;
    validate(&bound).unwrap();
    Ok(bound)
}

fn refused(error: &Error, parameters: &str) -> String {
    let condition = format!("error:{}", error.condition().name());
    let differs = parameters
        .split(" ;; ")
        .filter(|pair| *pair != "-")
        .find_map(|pair| {
            let (name, value) = pair.split_once('=').unwrap();
            let found = error.parameter(name);
            (found != Some(value)).then(|| format!("{condition} {name} {found:?} where {value}"))
        });
    differs.unwrap_or(condition)
}

fn judged(world: &World, line: &str) -> Option<String> {
    let [
        cell,
        sql,
        _,
        names,
        types,
        nullable,
        wanted,
        group,
        parameters,
    ] = line.split('\t').collect::<Vec<_>>()[..]
    else {
        panic!("{line}");
    };
    let found = if group == "travel" {
        travelled(world, sql)
    } else {
        bind(world, sql, false, &every_function())
    };
    let got = match found {
        Ok(statement) => {
            let Statement::Query(query) = &statement else {
                panic!("{cell} is no query");
            };
            let width = query.input.shows().len();
            if width != statement.output().len() {
                format!("a plan that shows {width} columns")
            } else if shown(&statement) != [names, types, nullable] {
                format!("{:?}", shown(&statement))
            } else {
                "rows".to_string()
            }
        }
        Err(_) if wanted == "absent" => "absent".to_string(),
        Err(error) if is_not_yet(&error) => {
            format!("fall:{}", error.parameter("construct").unwrap_or_default())
        }
        Err(error) => refused(&error, parameters),
    };
    (got != wanted).then(|| format!("{cell}: wanted {wanted}, got {got}"))
}

fn reads(world: &World, sql: &str) -> Vec<Vec<String>> {
    let statement = outcome(world, sql).unwrap();
    let mut found: Vec<(Option<ColumnId>, Vec<String>)> = Vec::new();
    walk(&statement, &mut |node| {
        let scan = match node {
            Node::Scan(scan) | Node::Plan(Plan::Scan(scan)) => scan,
            Node::Plan(_) | Node::Expr(_) => return,
        };
        let key = scan.columns.first().map(|read| read.column.id);
        if found.iter().any(|(seen, _)| *seen == key) {
            return;
        }
        let labels = scan
            .columns
            .iter()
            .filter(|read| matches!(read.source, ScanSource::Metadata(_)))
            .map(|read| read.column.label.clone())
            .collect();
        found.push((key, labels));
    });
    found.into_iter().map(|(_, labels)| labels).collect()
}

fn labels(names: &[&[&str]]) -> Vec<Vec<String>> {
    names
        .iter()
        .map(|scan| scan.iter().map(|name| (*name).to_string()).collect())
        .collect()
}

#[test]
fn every_measured_metadata_cell_binds_or_falls_back_as_designed() {
    let world = measured();
    let cells = std::fs::read_to_string(fixture("mc.rows.tsv")).unwrap();
    let wrong: Vec<String> = cells
        .lines()
        .filter_map(|line| judged(&world, line))
        .collect();
    assert_eq!(cells.lines().count(), 109);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn offered(table: &str) -> Schema {
    let cat = || Field::new("cat", DataType::string(), true);
    match table {
        "t3" => metadata(true, vec![cat()]),
        "t4" | "tu3" => metadata(true, Vec::new()),
        "te" => metadata(
            false,
            vec![cat(), Field::new("id_bucket_2", DataType::Integer, true)],
        ),
        _ => metadata(false, Vec::new()),
    }
}

#[test]
fn every_bound_cell_reads_each_metadata_column_at_the_ordinal_its_name_holds() {
    let world = measured();
    let tables = ["t2", "t3", "t4", "tu", "tuf", "tu3", "te"];
    let cells = std::fs::read_to_string(fixture("mc.rows.tsv")).unwrap();
    let mut checked = 0;
    for line in cells.lines() {
        let fields: Vec<&str> = line.split('\t').collect();
        let (cell, sql, group) = (fields[0], fields[1], fields[7]);
        let found = if group == "travel" {
            travelled(&world, sql).ok()
        } else {
            bind(&world, sql, false, &every_function()).ok()
        };
        let Some(statement) = found else {
            continue;
        };
        let text = if sql.contains(" vr") { VR } else { sql }.to_lowercase();
        walk(&statement, &mut |node| {
            let scan = match node {
                Node::Scan(scan) | Node::Plan(Plan::Scan(scan)) => scan,
                Node::Plan(_) | Node::Expr(_) => return,
            };
            let table = scan
                .table
                .name
                .iter()
                .find(|part| tables.contains(&part.as_str()))
                .unwrap_or_else(|| panic!("{cell} reads {:?}", scan.table.name));
            let described = offered(table);
            assert_eq!(scan.table.metadata, described, "{cell}");
            for read in &scan.columns {
                let ScanSource::Metadata(ordinal) = read.source else {
                    continue;
                };
                let field = &described.fields()[usize::try_from(ordinal).unwrap()];
                assert_eq!(field.name(), read.column.label, "{cell}");
                assert!(text.contains(&field.name().to_lowercase()), "{cell}");
                assert_eq!(field.data_type(), &read.column.data_type, "{cell}");
                assert_eq!(field.nullable(), read.column.nullable, "{cell}");
                checked += 1;
            }
        });
    }
    assert!(checked >= 40, "{checked}");
}

#[test]
fn a_scan_reads_exactly_the_metadata_columns_its_query_references() {
    let world = measured();
    let both = ["_row_id", "_last_updated_sequence_number"];
    let cases: [(&str, &[&[&str]]); 6] = [
        (
            "SELECT id, _row_id, _last_updated_sequence_number FROM ice.ns.t3 WHERE v >= 20",
            &[&both],
        ),
        (
            "SELECT id FROM ice.ns.t3 WHERE _row_id >= 1 ORDER BY id",
            &[&["_row_id"]],
        ),
        (
            "SELECT id FROM ice.ns.t3 ORDER BY _row_id DESC",
            &[&["_row_id"]],
        ),
        ("SELECT * FROM ice.ns.t3 ORDER BY id", &[&[]]),
        (
            "SELECT id AS _row_id FROM ice.ns.t3 ORDER BY _row_id",
            &[&[]],
        ),
        ("SELECT *, _spec_id FROM ice.ns.t2", &[&["_spec_id"]]),
    ];
    for (sql, wanted) in cases {
        assert_eq!(reads(&world, sql), labels(wanted), "{sql}");
    }
}

#[test]
fn a_join_reads_a_metadata_column_only_on_the_side_that_offers_it() {
    let world = measured();
    let cases: [(&str, &[&[&str]]); 4] = [
        (
            "SELECT * FROM ice.ns.t3 a JOIN ice.ns.t3 b ON a.id = b.id WHERE a._row_id IS NOT NULL",
            &[&["_row_id"], &[]],
        ),
        (
            "SELECT _row_id FROM ice.ns.t3 a JOIN ice.ns.t2 b ON a.id = b.id",
            &[&["_row_id"], &[]],
        ),
        (
            "SELECT _row_id FROM ice.ns.t2 a JOIN ice.ns.t3 b ON a.id = b.id",
            &[&[], &["_row_id"]],
        ),
        (
            "SELECT a.id FROM ice.ns.t3 a JOIN ice.ns.t2 b ON a._pos = b._pos",
            &[&["_pos"], &["_pos"]],
        ),
    ];
    for (sql, wanted) in cases {
        assert_eq!(reads(&world, sql), labels(wanted), "{sql}");
    }
}

#[test]
fn an_outer_or_derived_reference_reads_the_scan_of_the_block_that_holds_the_table() {
    let world = measured();
    let cases: [(&str, &[&[&str]]); 3] = [
        (
            "SELECT id FROM ice.ns.t3 a WHERE EXISTS (SELECT 1 FROM ice.ns.t2 b WHERE b.id = a._row_id + 1)",
            &[&[], &["_row_id"]],
        ),
        (
            "SELECT _row_id FROM (SELECT id, _row_id FROM ice.ns.t3) s",
            &[&["_row_id"]],
        ),
        (
            "SELECT id FROM ice.ns.t3 WHERE _row_id IN (SELECT _row_id FROM ice.ns.t3 WHERE id = 1)",
            &[&["_row_id"], &["_row_id"]],
        ),
    ];
    for (sql, wanted) in cases {
        assert_eq!(reads(&world, sql), labels(wanted), "{sql}");
    }
}

#[test]
fn a_version_3_stand_in_reads_its_row_lineage_as_metadata_columns() {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    place(
        &mut catalog,
        "s",
        &sales(),
        Schema::new(iceberg_v3_metadata()),
        &[5],
    );
    let world = World {
        catalog,
        context: Context::spark(&["ice"]),
    };
    let found = outcome(&world, "SELECT id, _partition FROM ice.ns.s").err();
    assert_eq!(
        found.as_deref(),
        Some("fall:the metadata column _partition")
    );
    assert_eq!(
        reads(
            &world,
            "SELECT _row_id, _last_updated_sequence_number, _file FROM ice.ns.s"
        ),
        labels(&[&["_file", "_row_id", "_last_updated_sequence_number"]])
    );
}
