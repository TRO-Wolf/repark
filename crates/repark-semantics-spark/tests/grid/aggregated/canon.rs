use std::panic::{AssertUnwindSafe, catch_unwind};

use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::Statement;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_types::{DataType, DecimalType, Field, Schema};

use crate::aggregated::sets::rows::{Table, Value, rows_in};
use crate::support::{World, bind, every_function, field, fixture, is_not_yet};

const BOUND: [&str; 12] = [
    "cn.N177", "cn.N178", "cn.N179", "cn.N180", "cn.N181", "cn.N182", "cn.N185", "cn.N186",
    "cn.N187", "cn.N188", "cn.N189", "cn.N190",
];

const NAMED: [&str; 8] = [
    "cn.N084", "cn.N088", "cn.N091", "cn.N129", "cn.N225", "cn.N227", "cn.N229", "cn.N231",
];

type Row = (i64, Option<i64>, Option<i64>, Option<&'static str>);

fn ints(names: &[&str]) -> Vec<Field> {
    names
        .iter()
        .map(|name| field(name, DataType::Integer))
        .collect()
}

fn table(catalog: &mut MemoryCatalog, name: &str, fields: Vec<Field>) {
    let mut described = TableDescription::new(
        RelationName::named("ice", &["ns"], name),
        &format!("uuid-{name}"),
        Schema::new(fields),
    );
    described.metadata = Schema::new(iceberg_metadata());
    catalog.table(described, 0).unwrap();
}

fn tables() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    table(
        &mut catalog,
        "t",
        vec![
            field("id", DataType::Integer),
            field("k", DataType::Integer),
            field("v", DataType::Long),
            field("s", DataType::string()),
            field("d", DataType::Decimal(DecimalType::new(10, 2).unwrap())),
            field("f", DataType::Double),
            field("a", DataType::array(DataType::Integer, true)),
        ],
    );
    table(
        &mut catalog,
        "w",
        vec![
            field("i", DataType::Integer),
            field("j", DataType::Integer),
            field("dt", DataType::Date),
            field("ts", DataType::Timestamp),
        ],
    );
    for name in ["v1", "v2"] {
        table(&mut catalog, name, ints(&["col1", "col2"]));
    }
    table(&mut catalog, "testData", ints(&["a", "b"]));
    table(&mut catalog, "data", ints(&["a", "b"]));
    table(&mut catalog, "gstest1", ints(&["a", "b", "v"]));
    table(&mut catalog, "grouping", ints(&["a", "b", "c", "d"]));
    World {
        catalog,
        context: Context::spark(&["ice"]).using("ice", &["ns"]),
    }
}

const UNEVALUATED: [&str; 3] = ["cn.N047", "cn.N062", "cn.N168"];

const T: [Row; 8] = [
    (1, Some(1), Some(10), Some("a")),
    (2, Some(1), Some(20), Some("B")),
    (3, Some(2), Some(30), Some("b")),
    (4, Some(2), None, Some("A")),
    (5, None, Some(50), None),
    (6, Some(3), Some(60), Some("c")),
    (7, Some(3), Some(70), Some("C")),
    (8, None, None, Some("a")),
];

fn t_rows() -> Table {
    let int = |value: Option<i64>| value.map_or(Value::Null, Value::Int);
    let text =
        |value: Option<&str>| value.map_or(Value::Null, |text| Value::Text(text.to_string()));
    Table {
        names: vec!["id", "k", "v", "s"],
        rows: T
            .iter()
            .map(|(id, k, v, s)| vec![Value::Int(*id), int(*k), int(*v), text(*s)])
            .collect(),
        strict: true,
    }
}

fn shown(statement: &Statement) -> [String; 3] {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| column.column.data_type.simple_string())
        .collect();
    let nulls: Vec<String> = output
        .iter()
        .map(|column| column.column.nullable.to_string())
        .collect();
    [names.join("|"), types.join("|"), nulls.join("|")]
}

fn spark_rows(spark: &str, sorted: bool) -> String {
    let inner = spark.trim_start_matches('[').trim_end_matches(']');
    if inner.is_empty() {
        return "[]".to_string();
    }
    let mut rows: Vec<String> = inner
        .trim_start_matches('(')
        .trim_end_matches(')')
        .split("), (")
        .map(|row| format!("({})", row.trim_end_matches(',')))
        .collect();
    if !sorted {
        rows.sort();
    }
    format!("[{}]", rows.join(", "))
}

fn refused(error: &Error) -> String {
    let parameters: Vec<String> = error
        .parameters()
        .map(|(name, value)| {
            let value = value.replace('\\', "\\\\").replace('"', "\\\"");
            format!("\"{name}\": \"{value}\"")
        })
        .collect();
    format!("{} {{{}}}", error.condition().name(), parameters.join(", "))
}

fn judged() -> (Vec<String>, [usize; 5]) {
    let lookup = every_function();
    let world = tables();
    let table = t_rows();
    let cells = std::fs::read_to_string(fixture("canon.rows.tsv")).unwrap();
    let mut wrong = Vec::new();
    let mut counts = [0; 5];
    for line in cells.lines() {
        let [cell, text, spark, names, types, wanted, group, measured] =
            line.split('\t').collect::<Vec<_>>()[..]
        else {
            panic!("{line}");
        };
        let text = text.replace("\\n", "\n");
        let sorted = text.contains("ORDER BY");
        let flagged = NAMED.contains(&cell);
        let mine = match bind(&world, &text, false, &lookup) {
            Ok(statement) => {
                let [shown_names, shown_types, nulls] = shown(&statement);
                let held = if flagged {
                    format!("names {shown_names}")
                } else {
                    "rows".to_string()
                };
                let kept = if flagged {
                    shown_names != names && measured == format!("nullable {nulls}")
                } else {
                    shown_names == names
                };
                if !kept || shown_types != types {
                    format!("names {shown_names} types {shown_types} nullable {nulls}")
                } else if group.starts_with("probe.") && !UNEVALUATED.contains(&cell) {
                    catch_unwind(AssertUnwindSafe(|| rows_in(&statement, sorted, &table)))
                        .map_or_else(
                            |_| held.clone(),
                            |rows| {
                                counts[4] += 1;
                                if rows == spark_rows(spark, sorted) {
                                    held.clone()
                                } else {
                                    format!("rows {rows}")
                                }
                            },
                        )
                } else {
                    held
                }
            }
            Err(error) if is_not_yet(&error) => match error.parameter("construct") {
                Some(construct) if !construct.is_empty() => construct.to_string(),
                _ => format!("not yet: {error}"),
            },
            Err(error) if refused(&error) == measured => "spark".to_string(),
            Err(error) => format!("ERROR {}", refused(&error)),
        };
        eprintln!("{cell}\t{mine}");
        counts[match wanted {
            "rows" => 0,
            "spark" => 1,
            _ if wanted.starts_with("names ") => 3,
            _ => 2,
        }] += 1;
        if mine != wanted {
            wrong.push(format!("{cell} {text}: {mine} where {wanted}"));
        }
    }
    (wrong, counts)
}

#[test]
fn every_canonical_form_cell_gives_sparks_names_types_rows_and_parameters_or_falls_back_by_name() {
    assert_eq!(judged(), (Vec::new(), [151, 13, 105, 8, 88]));
}

fn outcomes() -> Vec<(String, String, String)> {
    let lookup = every_function();
    let world = tables();
    let cells = std::fs::read_to_string(fixture("canon.rows.tsv")).unwrap();
    cells
        .lines()
        .map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            let text = fields[1].replace("\\n", "\n");
            let mine = match bind(&world, &text, false, &lookup) {
                Ok(_) => "binds".to_string(),
                Err(error) if is_not_yet(&error) => {
                    format!("fall:{}", error.parameter("construct").unwrap_or_default())
                }
                Err(error) => format!("ERROR {}", error.condition().name()),
            };
            (fields[0].to_string(), fields[2].to_string(), mine)
        })
        .collect()
}

#[test]
fn no_canonical_form_cell_binds_where_spark_refuses_or_gives_a_condition_where_spark_answers() {
    let all = outcomes();
    for (cell, spark, mine) in &all {
        eprintln!("{cell}\t{mine}\t{spark}");
    }
    let wrong: Vec<String> = all
        .iter()
        .filter(|(_, spark, mine)| {
            let refused = spark.starts_with("ERROR");
            (refused && mine == "binds") || (!refused && mine.starts_with("ERROR"))
        })
        .map(|(cell, spark, mine)| format!("{cell}: {mine} where Spark {spark}"))
        .collect();
    assert_eq!(all.len(), 277);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn the_twelve_corpus_statements_spark_answers_by_operand_order_bind() {
    let all = outcomes();
    let unbound: Vec<&(String, String, String)> = all
        .iter()
        .filter(|(cell, _, mine)| BOUND.contains(&cell.as_str()) && mine != "binds")
        .collect();
    assert!(unbound.is_empty(), "{unbound:#?}");
}

fn numbered(cell: &str, first: u32, last: u32) -> bool {
    cell.strip_prefix("cn.N")
        .and_then(|number| number.parse::<u32>().ok())
        .is_some_and(|number| (first..=last).contains(&number))
}

#[test]
fn no_datetime_or_interval_chain_reordered_against_its_key_binds() {
    let all = outcomes();
    let bound: Vec<&(String, String, String)> = all
        .iter()
        .filter(|(cell, _, mine)| numbered(cell, 232, 259) && !mine.starts_with("fall:"))
        .collect();
    assert_eq!(
        all.iter()
            .filter(|(cell, ..)| numbered(cell, 232, 259))
            .count(),
        28
    );
    assert!(bound.is_empty(), "{bound:#?}");
}

#[test]
fn numeric_operands_of_mixed_types_still_bind_in_either_order() {
    let all = outcomes();
    let unbound: Vec<&(String, String, String)> = all
        .iter()
        .filter(|(cell, _, mine)| numbered(cell, 260, 269) && mine != "binds")
        .collect();
    assert!(unbound.is_empty(), "{unbound:#?}");
}

#[test]
fn the_eight_statements_whose_having_reads_no_key_bind() {
    let all = outcomes();
    let unbound: Vec<&(String, String, String)> = all
        .iter()
        .filter(|(cell, _, mine)| numbered(cell, 270, 277) && mine != "binds")
        .collect();
    assert!(unbound.is_empty(), "{unbound:#?}");
}
