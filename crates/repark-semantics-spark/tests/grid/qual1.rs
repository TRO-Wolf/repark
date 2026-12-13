use std::collections::BTreeSet;

use repark_analyzer::{Inputs, Interpretation, LongQualifiers, analyze};
use repark_conf::Settings;
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::{CatalogRef, Plan, Statement, validate};
use repark_semantics_spark::{SPARK_NAMES, Spark};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata, iceberg_v3_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, Field, Schema};

use crate::support::{World, every_function, fixture, is_not_yet, loaded, parse};

const READS: [&str; 4] = ["branch_", "tag_", "snapshot_id_", "at_timestamp_"];

struct Cell {
    id: String,
    text: String,
    names: String,
    types: String,
    wanted: String,
    group: String,
    measured: String,
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("qual1.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, text, _, names, types, wanted, group, measured] =
                line.split('\t').collect::<Vec<_>>()[..]
            else {
                panic!("{line}");
            };
            Cell {
                id: id.to_string(),
                text: text.to_string(),
                names: names.to_string(),
                types: types.to_string(),
                wanted: wanted.to_string(),
                group: group.to_string(),
                measured: measured.to_string(),
            }
        })
        .collect()
}

fn split_top(text: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (at, ch) in text.char_indices() {
        match ch {
            '<' => depth += 1,
            '>' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                parts.push(&text[start..at]);
                start = at + 1;
            }
            _ => {}
        }
    }
    if start < text.len() {
        parts.push(&text[start..]);
    }
    parts
}

fn spark_type(text: &str) -> DataType {
    if let Some(inner) = text
        .strip_prefix("struct<")
        .and_then(|t| t.strip_suffix('>'))
    {
        let fields = split_top(inner)
            .into_iter()
            .map(|field| {
                let (name, inner) = field.split_once(':').unwrap();
                Field::new(name, spark_type(inner), true)
            })
            .collect();
        return DataType::Struct(fields);
    }
    if let Some(inner) = text
        .strip_prefix("array<")
        .and_then(|t| t.strip_suffix('>'))
    {
        return DataType::array(spark_type(inner), true);
    }
    if let Some(inner) = text.strip_prefix("map<").and_then(|t| t.strip_suffix('>')) {
        let [key, value] = split_top(inner)[..] else {
            panic!("{text}");
        };
        return DataType::map(spark_type(key), spark_type(value), true);
    }
    match text {
        "int" => DataType::Integer,
        "bigint" => DataType::Long,
        "double" => DataType::Double,
        "boolean" => DataType::Boolean,
        "binary" => DataType::Binary,
        "string" => DataType::string(),
        "timestamp" => DataType::Timestamp,
        other => panic!("{other}"),
    }
}

fn base() -> Vec<Field> {
    vec![
        Field::new("id", DataType::Integer, true),
        Field::new("category", DataType::string(), true),
        Field::new("amount", DataType::Double, true),
    ]
}

fn add(
    catalog: &mut MemoryCatalog,
    namespace: &[&str],
    name: &str,
    fields: Vec<Field>,
    hidden: Vec<Field>,
) {
    let mut described = TableDescription::new(
        RelationName::named("ice", namespace, name),
        &format!("uuid-{}-{name}", namespace.join("-")),
        Schema::new(fields),
    );
    described.metadata = Schema::new(hidden);
    catalog.table(described, 0).unwrap();
}

fn reads(all: &[Cell]) -> BTreeSet<(String, String)> {
    all.iter()
        .flat_map(|cell| cell.text.split([' ', ',', '(', ')']))
        .filter_map(|word| match word.split('.').collect::<Vec<_>>()[..] {
            ["ice", "ns", table, read] if READS.iter().any(|kind| read.starts_with(kind)) => {
                Some((table.to_string(), read.to_string()))
            }
            _ => None,
        })
        .collect()
}

fn world() -> World {
    let all = cells();
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog(
        "ice",
        Style::Iceberg,
        &[&["ns"], &["ns", "t"], &["ns", "t3"]],
    );
    add(&mut catalog, &["ns"], "t", base(), iceberg_metadata());
    add(&mut catalog, &["ns"], "t3", base(), iceberg_v3_metadata());
    let short = vec![
        Field::new("id", DataType::Integer, true),
        Field::new("snapshot_id", DataType::Long, true),
    ];
    add(&mut catalog, &["ns"], "u", short, iceberg_metadata());
    for (table, read) in reads(&all) {
        let hidden = if table == "t3" {
            iceberg_v3_metadata()
        } else {
            iceberg_metadata()
        };
        add(&mut catalog, &["ns", &table], &read, base(), hidden);
    }
    let mut tables: Vec<(String, String, Vec<Field>)> = Vec::new();
    for cell in all.iter().filter(|cell| cell.group.starts_with("schema.")) {
        let name = cell.text.rsplit(' ').next().unwrap();
        let ["ice", "ns", table, meta] = name.split('.').collect::<Vec<_>>()[..] else {
            panic!("{name}");
        };
        let fields = cell
            .names
            .split('|')
            .zip(cell.types.split('|'))
            .zip(flags(cell).chars())
            .map(|((name, data_type), flag)| Field::new(name, spark_type(data_type), flag == 'Y'))
            .collect();
        tables.push((table.to_string(), meta.to_string(), fields));
    }
    let spelled: BTreeSet<(String, String)> = all
        .iter()
        .flat_map(|cell| cell.text.split([' ', ',', '(', ')']))
        .filter_map(|word| match word.split('.').collect::<Vec<_>>()[..] {
            ["ice", "ns", table, meta] if meta != meta.to_ascii_lowercase() => {
                Some((table.to_string(), meta.to_string()))
            }
            _ => None,
        })
        .collect();
    for (table, meta, fields) in &tables {
        let hidden = if meta == "position_deletes" {
            Vec::new()
        } else {
            iceberg_metadata()
        };
        let names = spelled
            .iter()
            .filter(|(at, written)| at == table && written.eq_ignore_ascii_case(meta))
            .map(|(_, written)| written.as_str())
            .chain([meta.as_str()]);
        for name in names {
            add(
                &mut catalog,
                &["ns", table],
                name,
                fields.clone(),
                hidden.clone(),
            );
        }
    }
    World {
        catalog,
        context: Context::spark(&["ice"]),
    }
}

fn bind(
    world: &World,
    text: &str,
    ansi: bool,
    lookup: &MemoryFunctions,
) -> Result<Statement, Error> {
    let statement = parse(text)?;
    let context = world.context.clone().with_case_sensitive(false);
    let loaded = loaded(world, &context, &statement);
    let mut settings = Settings::new();
    settings
        .set(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .unwrap();
    let snapshot = settings.snapshot();
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &context,
        views: &loaded.views,
        functions: lookup,
        dialect: &Spark,
        settings: &snapshot,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze(&statement, &inputs)?;
    validate(&bound).unwrap();
    Ok(bound)
}

fn flags(cell: &Cell) -> &str {
    cell.measured
        .trim_start_matches("nullable=")
        .split(';')
        .next()
        .unwrap_or_default()
}

fn shown(statement: &Statement) -> String {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| column.column.data_type.simple_string())
        .collect();
    let flags: String = output
        .iter()
        .map(|column| if column.column.nullable { 'Y' } else { 'N' })
        .collect();
    format!("bound;{flags};{};{}", types.join("|"), names.join("|"))
}

fn json_pairs(body: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    let mut strings = Vec::new();
    let mut chars = body.chars();
    while let Some(ch) = chars.next() {
        if ch != '"' {
            continue;
        }
        let mut found = String::new();
        while let Some(inner) = chars.next() {
            match inner {
                '"' => break,
                '\\' => found.push(chars.next().unwrap_or('\\')),
                other => found.push(other),
            }
        }
        strings.push(found);
    }
    for pair in strings.chunks(2) {
        if let [key, value] = pair {
            pairs.push((key.clone(), value.clone()));
        }
    }
    pairs.sort();
    pairs
}

fn refused(condition: &str, pairs: &[(String, String)]) -> String {
    let values: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("error;{condition};{}", values.join(";"))
}

fn spark_outcome(cell: &Cell) -> String {
    if cell.measured.starts_with("nullable=") {
        return format!("bound;{};{};{}", flags(cell), cell.types, cell.names);
    }
    let head = cell.measured.split("; ansi off").next().unwrap_or_default();
    let (condition, body) = head.split_once(' ').unwrap_or((head, "{}"));
    refused(condition, &json_pairs(body))
}

fn wanted(cell: &Cell) -> String {
    match cell.wanted.as_str() {
        "spark" | "error" => spark_outcome(cell),
        other => other.to_string(),
    }
}

fn outcome(cell: &Cell, world: &World, ansi: bool, lookup: &MemoryFunctions) -> String {
    match bind(world, &cell.text, ansi, lookup) {
        Ok(statement) => shown(&statement),
        Err(error) if is_not_yet(&error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => {
            let mut found: Vec<(String, String)> = error
                .parameters()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            found.sort();
            refused(error.condition().name(), &found)
        }
    }
}

fn four_part(cell: &Cell) -> bool {
    cell.text
        .split([' ', ',', '(', ')'])
        .any(|word| word.split('.').count() == 4 && word.to_ascii_lowercase().starts_with("ice."))
}

fn sources(statement: &Statement) -> Vec<String> {
    let Statement::Query(query) = statement else {
        return Vec::new();
    };
    let mut scans = Vec::new();
    let mut plans: Vec<&Plan> = vec![&query.input];
    while let Some(plan) = plans.pop() {
        plans.extend(plan.inputs());
        if let Plan::Scan(scan) = plan {
            let mut name = match &scan.table.catalog {
                CatalogRef::Named(catalog) => vec![catalog.clone()],
                CatalogRef::Session => Vec::new(),
            };
            name.extend(scan.table.name.iter().cloned());
            for read in &scan.columns {
                scans.push((read.column.id, name.join(".").to_ascii_lowercase()));
            }
        }
    }
    let mut found: Vec<String> = query
        .columns
        .iter()
        .map(|column| {
            scans
                .iter()
                .find(|(id, _)| *id == column.id)
                .map(|(_, name)| name.clone())
                .unwrap_or_default()
        })
        .collect();
    found.sort();
    found.dedup();
    found
}

fn spark_sources(cell: &Cell) -> Option<Vec<String>> {
    let listed = cell.measured.split("; qualifier: ").nth(1)?;
    let found: Vec<String> = listed.split(',').map(str::to_ascii_lowercase).collect();
    found
        .iter()
        .all(|name| name.is_empty() || name.split('.').count() >= 3)
        .then_some(found)
}

#[test]
fn every_qual1_cell_matches_spark_in_both_ansi_modes() {
    let lookup = every_function();
    let world = world();
    let mut off = Vec::new();
    for cell in cells() {
        for ansi in [true, false] {
            let found = outcome(&cell, &world, ansi, &lookup);
            let want = wanted(&cell);
            if found != want {
                off.push(format!(
                    "{} ({}) ansi={ansi}: found [{found}] wanted [{want}]",
                    cell.id, cell.group
                ));
            }
        }
    }
    assert!(off.is_empty(), "{} off:\n{}", off.len(), off.join("\n"));
}

#[test]
fn a_four_part_scope_resolves_no_column_spark_refuses_and_refuses_none_spark_binds() {
    let lookup = every_function();
    let world = world();
    let mut wrong = Vec::new();
    for cell in cells().iter().filter(|cell| four_part(cell)) {
        let spark = spark_outcome(cell);
        let found = outcome(cell, &world, true, &lookup);
        let crossed = (found.starts_with("bound;") && !spark.starts_with("bound;"))
            || (found.starts_with("error;") && found != spark);
        if crossed {
            wrong.push(format!("{}: found [{found}] spark [{spark}]", cell.id));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn each_four_part_reference_binds_the_column_of_sparks_relation() {
    let lookup = every_function();
    let world = world();
    let mut wrong = Vec::new();
    let mut checked = 0;
    for cell in cells().iter().filter(|cell| cell.wanted == "spark") {
        let Some(spark) = spark_sources(cell) else {
            continue;
        };
        let Ok(statement) = bind(&world, &cell.text, true, &lookup) else {
            wrong.push(format!("{}: does not bind", cell.id));
            continue;
        };
        checked += 1;
        let found = sources(&statement);
        if found != spark {
            wrong.push(format!("{}: found {found:?} spark {spark:?}", cell.id));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(checked > 150, "{checked}");
}

#[test]
fn four_part_qualifiers_and_star_expansions_match_spark() {
    let lookup = every_function();
    let world = world();
    let mut wrong = Vec::new();
    let stars = cells()
        .into_iter()
        .filter(|cell| four_part(cell) && (cell.text.contains('*') || cell.text.contains(".nope")));
    let mut seen = 0;
    for cell in stars {
        seen += 1;
        let found = outcome(&cell, &world, true, &lookup);
        if found != wanted(&cell) {
            wrong.push(format!("{}: found [{found}]", cell.id));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(seen > 40, "{seen}");
}

#[test]
fn a_short_name_scope_keeps_its_lookup() {
    assert_eq!(
        SPARK_NAMES.long_qualifiers.rule,
        LongQualifiers::EveryLength { beyond: 3 }
    );
    assert_eq!(
        SPARK_NAMES.order.rule,
        [
            Interpretation::Qualified(3),
            Interpretation::Qualified(2),
            Interpretation::Qualified(1),
            Interpretation::Bare,
            Interpretation::HiddenQualified(3),
            Interpretation::HiddenQualified(2),
            Interpretation::HiddenQualified(1),
            Interpretation::HiddenBare,
        ]
    );
    let lookup = every_function();
    let world = world();
    let mut wrong = Vec::new();
    let mut seen = 0;
    for cell in cells().iter().filter(|cell| !four_part(cell)) {
        seen += 1;
        let found = outcome(cell, &world, true, &lookup);
        if found != wanted(cell) {
            wrong.push(format!("{}: found [{found}]", cell.id));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(seen > 15, "{seen}");
}

#[test]
fn every_long_qualifier_citation_is_a_qual1_cell_that_agrees() {
    let lookup = every_function();
    let world = world();
    let all = cells();
    for id in SPARK_NAMES.long_qualifiers.cells {
        let cell = all.iter().find(|cell| cell.id == *id).unwrap();
        assert!(matches!(cell.wanted.as_str(), "spark" | "error"), "{id}");
        assert_eq!(outcome(cell, &world, true, &lookup), wanted(cell), "{id}");
    }
}

#[test]
fn the_qual1_cells_are_distinct_and_sparks_answers_are_the_same_in_both_modes() {
    let all = cells();
    let ids: BTreeSet<&str> = all.iter().map(|cell| cell.id.as_str()).collect();
    let texts: BTreeSet<&str> = all.iter().map(|cell| cell.text.as_str()).collect();
    assert_eq!(ids.len(), all.len());
    assert_eq!(texts.len(), all.len());
    assert!(
        all.iter()
            .all(|cell| cell.measured.contains("; ansi off: same"))
    );
}
