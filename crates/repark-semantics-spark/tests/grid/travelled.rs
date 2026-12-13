use std::collections::BTreeSet;

use repark_analyzer::{Inputs, ViewBodies, analyze, refers, travel_of};
use repark_conf::Settings;
use repark_connector_api::{
    Capabilities, Capability, Context, Descriptions, Reference, Relation, RelationLookup,
    RelationName, TableDescription, Version, ViewDescription, ViewKind,
};
use repark_error::{Condition, Error};
use repark_parser_spark::{ParseOptions, parse_statement};
use repark_plan_logical::{Plan, Selector, Statement, walk};
use repark_plan_spec::TimeTravel;
use repark_semantics_spark::{SPARK_RELATIONS, Spark};
use repark_testkit::catalog_lookup::{MemoryCatalog, Ref, Style, iceberg_metadata};
use repark_types::{DataType, Field, FieldId, Schema, ZoneName};

use crate::support::{every_function, fixture};

const REWRITE: &str = "REPARK_REWRITE_DIFFERENCES";
const HEADER: &str = "cell\tzone\tansi\tengine\tspark";
const CELLS: &str = "travelled.cells.tsv";
const EDGES: &str = "travelled.edges.tsv";
const MISSING: &str = "error|REPARK_TABLE_VERSION_NOT_FOUND|relationName=`ice`.`ns`.`t`;version=";

struct Cell {
    id: String,
    zone: String,
    ansi: String,
    sql: String,
    spark: String,
    micros: String,
}

struct Measured {
    history: Vec<(i64, i64)>,
    cells: Vec<Cell>,
}

fn measured() -> Measured {
    measured_in(CELLS)
}

fn measured_in(file: &str) -> Measured {
    let text = std::fs::read_to_string(fixture(file)).unwrap();
    let mut lines = text.lines();
    let head: Vec<i64> = lines
        .next()
        .unwrap()
        .split('\t')
        .skip(1)
        .map(|value| value.parse().unwrap())
        .collect();
    let history = head.chunks(2).map(|pair| (pair[0], pair[1])).collect();
    let cells = lines
        .map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            Cell {
                id: fields[0].to_string(),
                zone: fields[1].to_string(),
                ansi: fields[2].to_string(),
                sql: fields[3].to_string(),
                spark: fields[4].to_string(),
                micros: fields.get(5).unwrap_or(&"-").to_string(),
            }
        })
        .collect();
    Measured { history, cells }
}

fn field(id: i32, name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, true).with_id(FieldId::new(id))
}

fn schemas() -> [Schema; 3] {
    let id = || field(1, "id", DataType::Integer);
    let extra = || field(3, "extra", DataType::Integer);
    [
        Schema::new(vec![id(), field(2, "data", DataType::string())]),
        Schema::new(vec![id(), field(2, "data", DataType::string()), extra()]),
        Schema::new(vec![id(), field(2, "label", DataType::string()), extra()]),
    ]
}

fn world(history: &[(i64, i64)]) -> MemoryCatalog {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let [first, added, renamed] = schemas();
    let name = RelationName::named("ice", &["ns"], "t");
    let mut table = TableDescription::new(name.clone(), "uuid-ns-t", first.clone());
    table.metadata = Schema::new(iceberg_metadata());
    table.capabilities = Capabilities::new([
        Capability::Read,
        Capability::TimeTravel,
        Capability::Branches,
        Capability::Tags,
    ])
    .unwrap();
    table.version = Version::current(Some(history[0].0));
    catalog.table(table, history[0].1).unwrap();
    for ((snapshot, committed), schema) in history[1..].iter().zip([first, added, renamed]) {
        catalog
            .commit(&name, schema, *snapshot, *committed)
            .unwrap();
    }
    for (reference, at) in [
        (Ref::Tag("t2".to_string()), 1),
        (Ref::Branch("b3".to_string()), 2),
        (Ref::Branch("b1".to_string()), 0),
        (Ref::Tag("t1".to_string()), 0),
    ] {
        catalog.reference(&name, reference, history[at].0).unwrap();
    }
    if let Some((snapshot, committed)) = history.get(4) {
        catalog
            .reference(&name, Ref::Tag("4242".to_string()), history[2].0)
            .unwrap();
        catalog
            .reference(&name, Ref::Tag("+77".to_string()), history[0].0)
            .unwrap();
        catalog
            .reference(&name, Ref::Branch("5151".to_string()), history[1].0)
            .unwrap();
        catalog
            .commit_on_branch(&name, "ahead", *snapshot, *committed)
            .unwrap();
    }
    let plain = TableDescription::new(
        RelationName::named("spark_catalog", &["default"], "p"),
        "uuid-default-p",
        Schema::new(vec![field(1, "id", DataType::Integer)]),
    );
    catalog.table(plain, 0).unwrap();
    let one = || Schema::new(vec![Field::new("x", DataType::Integer, false)]);
    let view = |name: RelationName, kind: ViewKind| {
        ViewDescription::new(
            name,
            kind,
            "SELECT 1 AS x",
            ("spark_catalog", &["default"]),
            one(),
        )
    };
    let permanent = view(
        RelationName::named("spark_catalog", &["default"], "v"),
        ViewKind::Permanent,
    );
    catalog.view(permanent).unwrap();
    let temporary = view(RelationName::session(&[], "tv"), ViewKind::Temporary);
    catalog.temporary(Relation::View(temporary)).unwrap();
    catalog
}

fn bound(catalog: &MemoryCatalog, cell: &Cell) -> Result<Statement, Error> {
    let options = ParseOptions {
        session_zone: ZoneName::read(&cell.zone).unwrap(),
        ..ParseOptions::default()
    };
    let statement = parse_statement(&cell.sql, &options)?;
    let mut settings = Settings::new();
    settings
        .set("spark.sql.session.timeZone", &cell.zone)
        .unwrap();
    settings.set("spark.sql.ansi.enabled", &cell.ansi).unwrap();
    let settings = settings.snapshot();
    let context = Context::spark(&["ice"]);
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
    let mut descriptions = Descriptions::new(catalog.temporaries().to_vec())?;
    for request in descriptions.requests(&context, &references)? {
        let answer = catalog.describe(&request);
        descriptions.add(request, answer);
    }
    let views = ViewBodies::new();
    let functions = every_function();
    let inputs = Inputs {
        relations: &descriptions,
        context: &context,
        views: &views,
        functions: &functions,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: Some(&cell.sql),
    };
    analyze(&statement, &inputs)
}

fn selector(selector: &Selector) -> String {
    match selector {
        Selector::Current => "current".to_string(),
        Selector::Snapshot(_) => "snapshot".to_string(),
        Selector::Branch(name) => format!("branch {name}"),
        Selector::Tag(name) => format!("tag {name}"),
        Selector::Timestamp(micros) => format!("timestamp {micros}"),
        Selector::Version(text) => format!("version {text}"),
    }
}

fn engine(history: &[(i64, i64)], cell: &Cell) -> String {
    let catalog = world(history);
    let statement = match bound(&catalog, cell) {
        Ok(statement) => statement,
        Err(error) if error.condition() == Condition::ReparkNotSupportedYet => {
            return format!("notyet|{}", error.parameter("construct").unwrap_or("?"));
        }
        Err(error) => {
            let mut pairs: Vec<String> = error
                .parameters()
                .map(|(key, value)| format!("{key}={value}"))
                .collect();
            pairs.sort();
            return format!("error|{}|{}", error.condition().name(), pairs.join(";"));
        }
    };
    let mut scans: Vec<String> = Vec::new();
    walk(&statement, &mut |node| {
        if let repark_plan_logical::Node::Plan(Plan::Scan(scan)) = node {
            let at = history
                .iter()
                .position(|(snapshot, _)| Some(*snapshot) == scan.table.snapshot)
                .map_or_else(|| "none".to_string(), |at| format!("S{}", at + 1));
            scans.push(format!("{}@{at}", selector(&scan.table.selector)));
        }
    });
    scans.sort();
    let columns: Vec<String> = statement
        .output()
        .iter()
        .map(|shown| {
            let kind = shown.column.data_type.sql().to_lowercase();
            let strict = if shown.column.nullable {
                ""
            } else {
                " not null"
            };
            format!("{}:{kind}{strict}", shown.name)
        })
        .collect();
    format!("ok|{}|{}", scans.join("+"), columns.join(","))
}

fn answers(ids: &[&str]) -> Vec<(String, String, String)> {
    answers_in(CELLS, ids)
}

fn answers_in(file: &str, ids: &[&str]) -> Vec<(String, String, String)> {
    let measured = measured_in(file);
    measured
        .cells
        .iter()
        .filter(|cell| ids.contains(&cell.id.as_str()))
        .map(|cell| {
            let place = format!("{} {} {}", cell.id, cell.zone, cell.ansi);
            (place, engine(&measured.history, cell), cell.spark.clone())
        })
        .collect()
}

fn same_as_spark(ids: &[&str]) {
    same_as_spark_in(CELLS, ids);
}

fn same_as_spark_in(file: &str, ids: &[&str]) {
    let found = answers_in(file, ids);
    assert!(!found.is_empty());
    let off: Vec<String> = found
        .iter()
        .filter(|(_, engine, spark)| engine != spark)
        .map(|(place, engine, spark)| format!("{place}: engine {engine} spark {spark}"))
        .collect();
    assert!(off.is_empty(), "{off:#?}");
}

#[test]
fn a_version_binds_to_the_snapshot_spark_reads_with_its_schema() {
    same_as_spark(&[
        "V01", "V02", "V03", "V04", "V07", "V08", "V09", "V10", "V11", "V15", "V16", "V17", "V18",
        "S03",
    ]);
}

#[test]
fn a_timestamp_literal_binds_to_sparks_microseconds_in_the_session_zone() {
    let ids = [
        "T04", "T05", "T07", "T08", "T09", "T21", "T22", "T23", "T30", "T34",
    ];
    let found = answers(&ids);
    let off: Vec<String> = found
        .iter()
        .filter(|(place, engine, spark)| {
            let regional = place.contains("America/")
                && (engine.starts_with("notyet|")
                    || engine.contains("REPARK_DATETIME_INPUT_MISSING"));
            let missing = spark.starts_with("error|IllegalArgumentException|")
                && engine.starts_with("error|REPARK_TABLE_VERSION_NOT_FOUND|");
            engine != spark && !regional && !missing
        })
        .map(|(place, engine, spark)| format!("{place}: engine {engine} spark {spark}"))
        .collect();
    assert!(off.is_empty(), "{off:#?}");
    let bound = found
        .iter()
        .filter(|(_, engine, _)| engine.starts_with("ok|"))
        .count();
    assert!(bound >= 36, "{bound}");
}

#[test]
fn the_clause_reaches_each_side_of_a_join_a_cte_and_a_subquery() {
    same_as_spark(&["P01", "P02", "P03", "P04", "P05", "P06", "P07"]);
}

#[test]
fn a_refusal_spark_gives_is_given_with_its_condition_and_parameters() {
    same_as_spark(&[
        "T10", "T24", "R01", "R02", "R03", "R05", "R06", "R08", "R09", "R10", "T14",
    ]);
}

#[test]
fn a_form_not_built_falls_back_by_name() {
    let ids = [
        "T01", "T02", "T03", "T06", "T11", "T12", "T13", "T15", "T16", "T17", "T18", "T20", "T25",
        "T26", "T27", "T28", "T31", "T33", "R07", "M02",
    ];
    for (place, engine, _) in answers(&ids) {
        let regional =
            place.contains("America/") && engine.contains("REPARK_DATETIME_INPUT_MISSING");
        assert!(
            engine.starts_with("notyet|time travel to ") || regional,
            "{place}: {engine}"
        );
    }
}

#[test]
fn a_date_or_local_timestamp_past_the_microsecond_range_falls_back() {
    let measured = measured_in(EDGES);
    let edges: Vec<&Cell> = measured
        .cells
        .iter()
        .filter(|cell| cell.id.starts_with(['D', 'N']))
        .collect();
    assert_eq!(edges.len(), 84);
    let off: Vec<String> = edges
        .iter()
        .filter_map(|cell| {
            let expected = if cell.spark.starts_with("error|ArithmeticException|") {
                "notyet|time travel to a timestamp out of range".to_string()
            } else if cell.spark.starts_with("error|IllegalArgumentException|") {
                format!("{MISSING}{}", cell.micros)
            } else {
                cell.spark.clone()
            };
            let engine = engine(&measured.history, cell);
            (engine != expected).then(|| {
                format!(
                    "{} {} {}: engine {engine} expected {expected}",
                    cell.id, cell.zone, cell.ansi
                )
            })
        })
        .collect();
    assert!(off.is_empty(), "{off:#?}");
}

#[test]
fn an_all_digit_version_is_a_snapshot_id_even_where_a_tag_has_that_name() {
    let found = answers_in(EDGES, &["A07", "A08"]);
    assert_eq!(found.len(), 4);
    for (place, engine, spark) in found {
        assert_eq!(spark, "error|IllegalArgumentException|", "{place}");
        assert_eq!(engine, format!("{MISSING}4242"), "{place}");
    }
}

#[test]
fn a_timestamp_and_the_current_table_follow_the_main_history() {
    same_as_spark_in(EDGES, &["A01", "A02", "A03", "A04", "A05", "A06", "A09"]);
}

#[test]
fn an_all_digit_version_is_a_snapshot_id_even_where_a_branch_has_that_name() {
    same_as_spark_in(EDGES, &["A14"]);
    let found = answers_in(EDGES, &["A10", "A11"]);
    assert_eq!(found.len(), 4);
    for (place, engine, spark) in found {
        assert_eq!(spark, "error|IllegalArgumentException|", "{place}");
        assert_eq!(engine, format!("{MISSING}5151"), "{place}");
    }
}

#[test]
fn a_version_with_a_plus_sign_is_a_name_and_never_a_snapshot_id() {
    same_as_spark_in(EDGES, &["A13"]);
    let snapshot = measured_in(EDGES).history[1].0;
    let found = answers_in(EDGES, &["A12"]);
    assert_eq!(found.len(), 2);
    for (place, engine, spark) in found {
        assert_eq!(spark, "error|IllegalArgumentException|", "{place}");
        assert_eq!(engine, format!("{MISSING}+{snapshot}"), "{place}");
    }
}

#[test]
fn the_prepass_hands_the_clause_to_the_loader() {
    let statement = parse_statement(
        "SELECT * FROM ice.ns.t VERSION AS OF 7 a JOIN ice.ns.t TIMESTAMP AS OF 2 b ON true",
        &ParseOptions::default(),
    )
    .unwrap();
    let found: Vec<Option<TimeTravel>> = refers(&statement)
        .relations
        .into_iter()
        .map(|written| written.time_travel)
        .collect();
    assert_eq!(found.len(), 2);
    let settings = Settings::new().snapshot();
    let travels: Vec<_> = found
        .iter()
        .map(|clause| travel_of(clause.as_ref().unwrap(), &Spark, &settings).unwrap())
        .collect();
    assert_eq!(
        travels,
        [
            repark_connector_api::TimeTravel::Version("7".to_string()),
            repark_connector_api::TimeTravel::Timestamp(2_000_000),
        ]
    );
}

#[test]
fn the_cited_refusal_cells_are_measured() {
    let measured = measured();
    for cited in SPARK_RELATIONS.travel.cells {
        let id = cited.trim_start_matches("tt1.");
        assert!(
            measured
                .cells
                .iter()
                .any(|cell| cell.id == id && cell.spark.contains(SPARK_RELATIONS.travel.rule)),
            "{cited}"
        );
    }
}

#[test]
fn stored_difference_time_travel() {
    let measured = measured();
    let mut rows = BTreeSet::new();
    for cell in &measured.cells {
        let engine = engine(&measured.history, cell);
        if engine != cell.spark {
            rows.insert(format!(
                "{}\t{}\t{}\t{engine}\t{}",
                cell.id, cell.zone, cell.ansi, cell.spark
            ));
        }
    }
    let mut text = String::from(HEADER);
    text.push('\n');
    for row in &rows {
        text.push_str(row);
        text.push('\n');
    }
    let path = fixture("travelled.differences.tsv");
    if std::env::var(REWRITE).is_ok() {
        std::fs::write(&path, &text).unwrap();
    }
    let stored = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(stored, text);
}
