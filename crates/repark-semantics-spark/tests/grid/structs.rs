use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::Statement;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, DecimalType, Field, Schema};

use crate::support::{World, bind, every_function, fixture, is_not_yet};

struct Cell {
    id: String,
    text: String,
    names: String,
    types: String,
    wanted: String,
    measured: String,
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("str.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, text, _, names, types, wanted, _, measured] =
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
                measured: measured.to_string(),
            }
        })
        .collect()
}

fn column(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable)
}

fn ints() -> DataType {
    DataType::array(DataType::Integer, true)
}

fn tables() -> Vec<(&'static str, Vec<Field>)> {
    let decimal = DataType::Decimal(DecimalType::new(10, 2).unwrap());
    let record = DataType::Struct(vec![
        column("f", DataType::Integer, true),
        column("g", DataType::string(), true),
        column("h", ints(), true),
    ]);
    vec![
        (
            "t",
            vec![
                column("i", DataType::Integer, false),
                column("n", DataType::Integer, false),
                column("b", DataType::Long, true),
                column("s", DataType::string(), true),
                column("d", DataType::Double, true),
                column("dec", decimal, true),
                column("dt", DataType::Date, true),
                column("arr", ints(), true),
                column("sa", DataType::array(DataType::string(), true), false),
                column("st", record, true),
                column("mp", DataType::map(DataType::string(), ints(), true), true),
            ],
        ),
        (
            "u",
            vec![
                column("x", DataType::Integer, false),
                column("y", DataType::Integer, false),
            ],
        ),
    ]
}

fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    for (name, fields) in tables() {
        let mut described = TableDescription::new(
            RelationName::named("ice", &["ns"], name),
            &format!("uuid-{name}"),
            Schema::new(fields),
        );
        described.metadata = Schema::new(iceberg_metadata());
        catalog.table(described, 0).unwrap();
    }
    World {
        catalog,
        context: Context::spark(&["ice"]).using("ice", &["ns"]),
    }
}

fn null_mark(nullable: bool) -> &'static str {
    if nullable { "" } else { " NOT NULL" }
}

fn full(data_type: &DataType) -> String {
    match data_type {
        DataType::Struct(fields) => {
            let shown: Vec<String> = fields
                .iter()
                .map(|f| {
                    let inner = full(f.data_type());
                    format!("{}:{inner}{}", f.name(), null_mark(f.nullable()))
                })
                .collect();
            format!("struct<{}>", shown.join(","))
        }
        DataType::Array {
            element,
            contains_null,
        } => format!("array<{}{}>", full(element), null_mark(*contains_null)),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => format!(
            "map<{},{}{}>",
            full(key),
            full(value),
            null_mark(*value_contains_null)
        ),
        other => other.simple_string(),
    }
}

fn shown(statement: &Statement) -> String {
    let output = statement.output();
    let Some(last) = output.last() else {
        return "bound;no column".to_string();
    };
    let flag = if last.column.nullable { 'Y' } else { 'N' };
    format!("bound;{flag};{};{}", full(last.column.data_type), last.name)
}

fn quoted(body: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut current: Option<String> = None;
    let mut escaped = false;
    for character in body.chars() {
        if let Some(text) = current.as_mut() {
            if escaped {
                text.push(character);
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                found.push(text.clone());
                current = None;
            } else {
                text.push(character);
            }
        } else if character == '"' {
            current = Some(String::new());
        }
    }
    found
}

fn spark_error(cell: &Cell) -> (String, Vec<(String, String)>) {
    let head = cell.measured.split("; ansi off").next().unwrap_or_default();
    let (condition, body) = head.split_once(' ').unwrap_or((head, ""));
    let pairs = quoted(body)
        .chunks(2)
        .filter_map(|pair| match pair {
            [key, value] => Some((key.clone(), value.clone())),
            _ => None,
        })
        .collect();
    (condition.to_string(), pairs)
}

fn refused(condition: &str, pairs: &[(String, String)]) -> String {
    let values: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("error;{condition};{}", values.join(";"))
}

fn wanted(cell: &Cell) -> String {
    match cell.wanted.as_str() {
        "spark" => {
            let flag = cell.measured.split("nullable=").nth(1).unwrap_or_default();
            let flag = flag.split(';').next().unwrap_or_default();
            format!("bound;{flag};{};{}", cell.types, cell.names)
        }
        "error" => {
            let (condition, pairs) = spark_error(cell);
            refused(&condition, &pairs)
        }
        other => other.to_string(),
    }
}

fn mine(cell: &Cell, error: &Error) -> String {
    let (_, pairs) = spark_error(cell);
    let found: Vec<(String, String)> = pairs
        .iter()
        .map(|(key, _)| (key.clone(), error.parameter(key).unwrap_or("?").to_string()))
        .collect();
    refused(error.condition().name(), &found)
}

fn outcome(cell: &Cell, world: &World, lookup: &MemoryFunctions) -> String {
    match bind(world, &cell.text, false, lookup) {
        Ok(statement) => shown(&statement),
        Err(error) if is_not_yet(&error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => mine(cell, &error),
    }
}

fn judged() -> Vec<(Cell, String)> {
    let lookup = every_function();
    let world = world();
    cells()
        .into_iter()
        .map(|cell| {
            let found = outcome(&cell, &world, &lookup);
            eprintln!("{}\t{found}", cell.id);
            (cell, found)
        })
        .collect()
}

fn checked(ids: &[&str]) {
    let all = judged();
    let mut seen = 0;
    for id in ids {
        let Some((cell, found)) = all.iter().find(|(cell, _)| cell.id == *id) else {
            panic!("no cell {id}");
        };
        assert_eq!(*found, wanted(cell), "{} {}", cell.id, cell.text);
        seen += 1;
    }
    assert_eq!(seen, ids.len());
}

#[test]
fn every_str1_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged();
    assert_eq!(all.len(), 100);
    let wrong: Vec<String> = all
        .iter()
        .filter(|(cell, found)| *found != wanted(cell))
        .map(|(cell, found)| format!("{} {}: {found} where {}", cell.id, cell.text, wanted(cell)))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_struct_field_takes_the_alias_the_column_as_written_the_field_or_the_key() {
    checked(&[
        "st.N004", "st.N020", "st.N011", "st.N028", "st.N005", "st.N049",
    ]);
}

#[test]
fn a_struct_keeps_each_arguments_nullability_and_is_never_null() {
    checked(&["st.N001", "st.N009", "st.N019", "st.N010"]);
}

#[test]
fn the_row_constructor_prints_as_named_struct_and_struct_as_struct() {
    checked(&[
        "st.N024", "st.N051", "st.N052", "st.N053", "st.N070", "st.N066",
    ]);
}

#[test]
fn arrays_zip_binds_over_unnamed_arguments_and_falls_back_over_named_ones() {
    checked(&[
        "st.N076", "st.N079", "st.N094", "st.N073", "st.N083", "st.N084",
    ]);
}

#[test]
fn arrays_zip_refuses_an_argument_that_is_not_an_array() {
    checked(&["st.N082"]);
}

#[test]
fn a_star_argument_of_struct_falls_back_by_its_own_name() {
    checked(&["st.N012", "st.N013", "st.N014"]);
}

#[test]
fn a_row_in_subquery_unpacks_and_refuses_a_length_mismatch() {
    checked(&["st.N058", "st.N059", "st.N060"]);
}
