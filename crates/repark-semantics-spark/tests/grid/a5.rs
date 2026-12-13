use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{
    Capabilities, Capability, Context, RelationName, RowIdentifier, RowMode, TableDescription,
};
use repark_error::Error;
use repark_plan_logical::{Statement, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, Field, Schema};

use crate::support::{World, every_function, fixture, is_not_yet, loaded, parse};

struct Cell {
    id: String,
    text: String,
    wanted: String,
    group: String,
    on: Measured,
    off: Measured,
}

#[derive(Clone)]
struct Measured {
    condition: String,
    parameters: Vec<(String, String)>,
}

fn measured(text: &str) -> Measured {
    let mut parts = text.split('|');
    let condition = parts.next().unwrap_or_default().to_string();
    let parameters = parts
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap();
            (key.to_string(), value.replace("\\n", "\n"))
        })
        .collect();
    Measured {
        condition,
        parameters,
    }
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("a5.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, text, _, _, _, wanted, group, both] = line.split('\t').collect::<Vec<_>>()[..]
            else {
                panic!("{line}");
            };
            let (on, off) = both.split_once("; ansi off: ").unwrap();
            let on = measured(on);
            let off = if off == "same" {
                on.clone()
            } else {
                measured(off)
            };
            Cell {
                id: id.to_string(),
                text: text.to_string(),
                wanted: wanted.to_string(),
                group: group.to_string(),
                on,
                off,
            }
        })
        .collect()
}

fn int(name: &str) -> Field {
    Field::new(name, DataType::Integer, true)
}

fn text(name: &str) -> Field {
    Field::new(name, DataType::string(), true)
}

fn tables() -> Vec<(&'static str, Vec<Field>)> {
    let pair = DataType::Struct(vec![int("x"), text("y")]);
    let inner = DataType::Struct(vec![int("g1"), int("g2")]);
    let nested = DataType::Struct(vec![
        int("f1"),
        text("f2"),
        Field::new("inner", inner, true),
    ]);
    let items = DataType::array(DataType::Struct(vec![int("f1")]), true);
    let wide = [
        "col1", "col2", "col3", "col10", "col_a", "colb", "abc", "abd", "xyz", "ab", "bca",
    ];
    let mut w: Vec<Field> = wide.iter().map(|name| int(name)).collect();
    w.extend([text("Name"), text("name_2")]);
    vec![
        (
            "p",
            vec![
                int("id"),
                int("a"),
                text("b"),
                Field::new("c", DataType::Double, true),
                Field::new("d", DataType::Date, true),
                Field::new("st", pair, true),
                Field::new("arr", DataType::array(DataType::Integer, true), true),
                Field::new(
                    "m",
                    DataType::map(DataType::string(), DataType::Integer, true),
                    true,
                ),
            ],
        ),
        ("q", vec![int("id"), int("a"), text("e"), int("amount")]),
        ("r", vec![int("k"), text("v")]),
        ("w", w),
        (
            "n",
            vec![
                int("id"),
                Field::new("s", nested, true),
                Field::new("arr", items, true),
            ],
        ),
    ]
}

fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let modes = [
        Capability::Read,
        Capability::Delete(RowMode::CopyOnWrite),
        Capability::Update(RowMode::CopyOnWrite),
        Capability::Merge(RowMode::CopyOnWrite),
    ];
    for (name, fields) in tables() {
        let mut table = TableDescription::new(
            RelationName::named("ice", &["ns"], name),
            &format!("uuid-{name}"),
            Schema::new(fields),
        );
        table.metadata = Schema::new(iceberg_metadata());
        table.row_id = Some(RowIdentifier {
            columns: vec![0, 1],
        });
        table.capabilities = Capabilities::new(modes).unwrap();
        catalog.table(table, 0).unwrap();
    }
    World {
        catalog,
        context: Context::spark(&["ice"]).using("ice", &["ns"]),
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
    settings.set("spark.sql.caseSensitive", "false").unwrap();
    let ansi = if ansi { "true" } else { "false" };
    settings.set("spark.sql.ansi.enabled", ansi).unwrap();
    let settings = settings.snapshot();
    let inputs = Inputs {
        relations: &loaded.descriptions,
        context: &context,
        views: &loaded.views,
        functions: lookup,
        dialect: &Spark,
        settings: &settings,
        variables: &[],
        text: Some(text),
    };
    let bound = analyze(&statement, &inputs)?;
    validate(&bound).unwrap();
    Ok(bound)
}

fn shown(condition: &str, parameters: &[(String, String)]) -> String {
    let pairs: Vec<String> = parameters
        .iter()
        .map(|(key, value)| format!(" | {key}={value}"))
        .collect();
    format!("error {condition}{}", pairs.concat())
}

fn outcome(result: &Result<Statement, Error>) -> String {
    match result {
        Ok(_) => "bound".to_string(),
        Err(error) if is_not_yet(error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => {
            let mut parameters: Vec<(String, String)> = error
                .parameters()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            parameters.sort();
            shown(error.condition().name(), &parameters)
        }
    }
}

fn spark(measured: &Measured) -> String {
    if measured.condition == "bound" {
        return "bound".to_string();
    }
    let mut parameters = measured.parameters.clone();
    parameters.sort();
    shown(&measured.condition, &parameters)
}

fn wanted(cell: &Cell, ansi: bool) -> String {
    let measured = if ansi { &cell.on } else { &cell.off };
    match cell.wanted.as_str() {
        "spark" => spark(measured),
        other => other.to_string(),
    }
}

fn judged() -> Vec<(Cell, bool, String)> {
    let lookup = every_function();
    let world = world();
    let mut out = Vec::new();
    for cell in cells() {
        for ansi in [true, false] {
            let found = outcome(&bind(&world, &cell.text, ansi, &lookup));
            eprintln!("a5\t{}\t{ansi}\t{found}", cell.id);
            out.push((cell_copy(&cell), ansi, found));
        }
    }
    out
}

fn cell_copy(cell: &Cell) -> Cell {
    Cell {
        id: cell.id.clone(),
        text: cell.text.clone(),
        wanted: cell.wanted.clone(),
        group: cell.group.clone(),
        on: cell.on.clone(),
        off: cell.off.clone(),
    }
}

fn wrong(keep: impl Fn(&Cell) -> bool, judge: impl Fn(&Cell, bool, &str) -> bool) -> Vec<String> {
    judged()
        .into_iter()
        .filter(|(cell, _, _)| keep(cell))
        .filter(|(cell, ansi, found)| !judge(cell, *ansi, found))
        .map(|(cell, ansi, found)| {
            format!(
                "{} (ansi {ansi}) {}: {found} where {}",
                cell.id,
                cell.text,
                wanted(&cell, ansi)
            )
        })
        .collect()
}

#[test]
fn every_a5_cell_gives_sparks_error_or_falls_back_by_name() {
    let all = cells();
    assert!(all.len() > 340, "{}", all.len());
    let wrong = wrong(|_| true, |cell, ansi, found| found == wanted(cell, ansi));
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn no_a5_cell_binds_where_spark_refuses() {
    let wrong = wrong(
        |_| true,
        |cell, ansi, found| {
            let measured = if ansi { &cell.on } else { &cell.off };
            found != "bound" || measured.condition == "bound"
        },
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn where_two_faults_meet_the_error_spark_reports_wins() {
    let wrong = wrong(
        |cell| cell.group != "sg" && cell.wanted == "spark",
        |cell, ansi, found| {
            let measured = if ansi { &cell.on } else { &cell.off };
            let object = measured
                .parameters
                .iter()
                .find(|(key, _)| key == "objectName")
                .map(|(_, value)| format!(" | objectName={value}"))
                .unwrap_or_default();
            found.starts_with(&format!("error {}", measured.condition)) && found.contains(&object)
        },
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn unresolved_column_proposals_follow_sparks_similarity_rule() {
    let wrong = wrong(
        |cell| cell.wanted == "spark",
        |cell, ansi, found| {
            let measured = if ansi { &cell.on } else { &cell.off };
            match measured
                .parameters
                .iter()
                .find(|(key, _)| key == "proposal")
            {
                Some((_, proposal)) => found.contains(&format!(" | proposal={proposal}")),
                None => !found.contains(" | proposal="),
            }
        },
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
