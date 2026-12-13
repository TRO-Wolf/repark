use std::collections::BTreeSet;

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::{Statement, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, Field, Schema};

use crate::support::{World, every_function, fixture, is_not_yet, loaded, parse};

#[derive(Clone)]
enum SparkOutcome {
    Bound {
        nullable: String,
        types: String,
        names: String,
    },
    Error {
        condition: String,
        parameters: Vec<(String, String)>,
    },
}

#[derive(Clone)]
struct Cell {
    id: String,
    text: String,
    wanted_on: String,
    wanted_off: String,
    group: String,
    spark_on: SparkOutcome,
    spark_off: SparkOutcome,
}

fn unescape_json_string(chars: &mut std::str::Chars<'_>) -> String {
    let mut out = String::new();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => break,
            '\\' => match chars.next() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some('r') => out.push('\r'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => break,
            },
            other => out.push(other),
        }
    }
    out
}

fn parse_json_map(body: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    let mut chars = body.trim().chars();
    if chars.next() != Some('{') {
        return pairs;
    }
    loop {
        let mut key_start = false;
        for ch in chars.by_ref() {
            match ch {
                '"' => {
                    key_start = true;
                    break;
                }
                '}' => return pairs,
                _ => {}
            }
        }
        if !key_start {
            break;
        }
        let key = unescape_json_string(&mut chars);
        let mut val_start = false;
        for ch in chars.by_ref() {
            if ch == '"' {
                val_start = true;
                break;
            }
        }
        if !val_start {
            break;
        }
        let value = unescape_json_string(&mut chars);
        pairs.push((key, value));
    }
    pairs.sort();
    pairs
}

fn parse_spark_outcome(text: &str, types: &str, names: &str) -> SparkOutcome {
    if let Some(nullable) = text.strip_prefix("nullable=") {
        return SparkOutcome::Bound {
            nullable: nullable.to_string(),
            types: types.to_string(),
            names: names.to_string(),
        };
    }
    if let Some(rest) = text.strip_prefix("bound;") {
        let parts: Vec<&str> = rest.splitn(3, ';').collect();
        if let [nullable, bound_types, bound_names] = parts[..] {
            return SparkOutcome::Bound {
                nullable: nullable.to_string(),
                types: bound_types.to_string(),
                names: bound_names.to_string(),
            };
        }
    }
    let (condition, body) = text.split_once(' ').unwrap_or((text, "{}"));
    SparkOutcome::Error {
        condition: condition.to_string(),
        parameters: parse_json_map(body),
    }
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("ic1.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, sql, _, names, types, wanted, group, measured] =
                line.split('\t').collect::<Vec<_>>()[..]
            else {
                panic!("{line}");
            };
            let (on_part, off_part) = measured
                .split_once("; ansi off: ")
                .unwrap_or((measured, "same"));
            let spark_on = parse_spark_outcome(on_part, types, names);
            let spark_off = if off_part == "same" {
                spark_on.clone()
            } else {
                parse_spark_outcome(off_part, types, names)
            };
            let (wanted_on, wanted_off) = wanted
                .split_once("; ansi off: ")
                .unwrap_or((wanted, wanted));
            Cell {
                id: id.to_string(),
                text: sql.replace("\\n", "\n"),
                wanted_on: wanted_on.to_string(),
                wanted_off: wanted_off.to_string(),
                group: group.to_string(),
                spark_on,
                spark_off,
            }
        })
        .collect()
}

fn col(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, true)
}

fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let pair = DataType::Struct(vec![
        col("x", DataType::Integer),
        col("y", DataType::string()),
    ]);
    let fields = vec![
        col("id", DataType::Integer),
        col("a", DataType::Integer),
        col("b", DataType::string()),
        col("c", DataType::Double),
        col("d", DataType::Date),
        col("st", pair),
        col("arr", DataType::array(DataType::Integer, true)),
        col(
            "m",
            DataType::map(DataType::string(), DataType::Integer, true),
        ),
    ];
    let mut described = TableDescription::new(
        RelationName::named("ice", &["ns"], "p"),
        "uuid-p",
        Schema::new(fields),
    );
    described.metadata = Schema::new(iceberg_metadata());
    catalog.table(described, 0).unwrap();
    World {
        catalog,
        context: Context::spark(&["ice"]).using("ice", &["ns"]),
    }
}

fn bind_ansi(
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
    settings
        .set(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .unwrap();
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

fn flag(nullable: bool) -> char {
    if nullable { 'Y' } else { 'N' }
}

fn format_bound(nullable: &str, types: &str, names: &str) -> String {
    format!("bound;{nullable};{types};{names}")
}

fn format_error(condition: &str, parameters: &[(String, String)]) -> String {
    let pairs: Vec<String> = parameters.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("error;{condition};{}", pairs.join(";"))
}

fn format_spark(outcome: &SparkOutcome) -> String {
    match outcome {
        SparkOutcome::Bound {
            nullable,
            types,
            names,
        } => format_bound(nullable, types, names),
        SparkOutcome::Error {
            condition,
            parameters,
        } => format_error(condition, parameters),
    }
}

fn shown_statement(statement: &Statement) -> String {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| column.column.data_type.simple_string())
        .collect();
    let flags: String = output.iter().map(|c| flag(c.column.nullable)).collect();
    format_bound(&flags, &types.join("|"), &names.join("|"))
}

fn actual_outcome(result: &Result<Statement, Error>) -> String {
    match result {
        Ok(statement) => shown_statement(statement),
        Err(error) if is_not_yet(error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => {
            let mut pairs: Vec<(String, String)> = error
                .parameters()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            pairs.sort();
            format_error(error.condition().name(), &pairs)
        }
    }
}

fn expected_outcome(cell: &Cell, ansi: bool) -> String {
    let spec = if ansi {
        cell.wanted_on.as_str()
    } else {
        cell.wanted_off.as_str()
    };
    let spark = if ansi {
        &cell.spark_on
    } else {
        &cell.spark_off
    };
    match spec {
        "spark" | "error" => format_spark(spark),
        other => other.to_string(),
    }
}

fn judged() -> Vec<(Cell, bool, String)> {
    let lookup = every_function();
    let world = world();
    let mut results = Vec::new();
    for cell in cells() {
        for ansi in [true, false] {
            let found = actual_outcome(&bind_ansi(&world, &cell.text, ansi, &lookup));
            eprintln!("ic1\t{}\t{ansi}\t{found}", cell.id);
            results.push((cell.clone(), ansi, found));
        }
    }
    results
}

fn wrong(all: &[(Cell, bool, String)], keep: impl Fn(&Cell, bool) -> bool) -> (usize, Vec<String>) {
    let chosen: Vec<&(Cell, bool, String)> = all
        .iter()
        .filter(|(cell, ansi, _)| keep(cell, *ansi))
        .collect();
    let mismatched = chosen
        .iter()
        .filter(|(cell, ansi, found)| *found != expected_outcome(cell, *ansi))
        .map(|(cell, ansi, found)| {
            format!(
                "{} (ansi {ansi}) {}: {found} where {}",
                cell.id,
                cell.text,
                expected_outcome(cell, *ansi)
            )
        })
        .collect();
    (chosen.len(), mismatched)
}

#[test]
fn every_ic1_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged();
    let (count, mismatched) = wrong(&all, |_, _| true);
    assert!(
        mismatched.is_empty(),
        "{} wrong:\n{}",
        mismatched.len(),
        mismatched.join("\n")
    );
    assert_eq!(count, 452);
}

#[test]
fn no_ic1_cell_binds_where_spark_refuses_at_analysis() {
    let all = judged();
    let mut illegally_bound = Vec::new();
    let mut checked = 0usize;
    for (cell, ansi, found) in &all {
        let spark = if *ansi {
            &cell.spark_on
        } else {
            &cell.spark_off
        };
        if matches!(spark, SparkOutcome::Error { .. }) {
            checked += 1;
            if found.starts_with("bound;") {
                illegally_bound.push(format!(
                    "{} (ansi {ansi}) {}: bound as {found} where Spark refused {}",
                    cell.id,
                    cell.text,
                    format_spark(spark)
                ));
            }
        }
    }
    assert!(
        checked >= 90,
        "expected at least 90 Spark refusals, saw {checked}"
    );
    assert!(
        illegally_bound.is_empty(),
        "bound where Spark refuses at analysis:\n{}",
        illegally_bound.join("\n")
    );
}

#[test]
fn a_constructor_with_a_varying_argument_never_binds() {
    let all = judged();
    let ids: BTreeSet<&str> = [
        "ic1.N101", "ic1.N102", "ic1.N103", "ic1.N104", "ic1.N105", "ic1.N106", "ic1.N107",
        "ic1.N108", "ic1.N109", "ic1.N110", "ic1.N111", "ic1.N112", "ic1.N113", "ic1.N114",
        "ic1.N115", "ic1.N116", "ic1.N117", "ic1.N121", "ic1.N133",
    ]
    .into_iter()
    .collect();
    let (count, mismatched) = wrong(&all, |cell, _| ids.contains(cell.id.as_str()));
    assert_eq!(count, ids.len() * 2);
    assert!(mismatched.is_empty(), "{}", mismatched.join("\n"));
    let bound_any: Vec<&str> = all
        .iter()
        .filter(|(cell, _, found)| ids.contains(cell.id.as_str()) && found.starts_with("bound;"))
        .map(|(cell, _, _)| cell.id.as_str())
        .collect();
    assert!(
        bound_any.is_empty(),
        "varying constructor bound: {bound_any:?}"
    );
}

#[test]
fn every_safe_folding_constructor_binds_without_falling_back() {
    let all = judged();
    let mut checked = 0usize;
    let mut failed = Vec::new();
    for (cell, ansi, found) in &all {
        let spec = if *ansi {
            cell.wanted_on.as_str()
        } else {
            cell.wanted_off.as_str()
        };
        let spark = if *ansi {
            &cell.spark_on
        } else {
            &cell.spark_off
        };
        if spec == "spark" && matches!(spark, SparkOutcome::Bound { .. }) {
            checked += 1;
            let expected = format_spark(spark);
            if *found != expected {
                failed.push(format!(
                    "{} (ansi {ansi}) {}: {found} where {expected}",
                    cell.id, cell.text
                ));
            }
        }
    }
    assert!(
        checked >= 190,
        "expected at least 190 safe folding checks, saw {checked}"
    );
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

#[test]
fn unsafe_casts_and_duplicate_or_null_map_keys_fall_back_by_name() {
    let all = judged();
    let keep = |cell: &Cell, ansi: bool| {
        expected_outcome(cell, ansi).contains("whose evaluation Spark may refuse")
    };
    let (count, mismatched) = wrong(&all, keep);
    assert_eq!(count, 125);
    assert!(mismatched.is_empty(), "{}", mismatched.join("\n"));
}

#[test]
fn non_constructor_calls_keep_prior_inline_behaviour() {
    let lookup = every_function();
    let world = world();
    let foldable: Vec<String> = repark_fn_nested::declarations()
        .unwrap()
        .into_iter()
        .filter(|decl| decl.properties().foldable)
        .map(|decl| decl.id().name().to_string())
        .collect();
    assert_eq!(foldable, vec!["array", "map", "named_struct"]);
    for ansi in [true, false] {
        let div_zero = actual_outcome(&bind_ansi(&world, "VALUES (1 / 0)", ansi, &lookup));
        assert_eq!(div_zero, "bound;Y;double;col1");
    }
    let all = judged();
    let keep_ids: BTreeSet<&str> = [
        "ic1.N139", "ic1.N140", "ic1.N141", "ic1.N142", "ic1.N143", "ic1.N144", "ic1.N145",
        "ic1.N146", "ic1.N173", "ic1.N174",
    ]
    .into_iter()
    .collect();
    let (count, mismatched) = wrong(&all, |cell, _| keep_ids.contains(cell.id.as_str()));
    assert_eq!(count, keep_ids.len() * 2);
    assert!(mismatched.is_empty(), "{}", mismatched.join("\n"));
}

#[test]
fn the_ic1_cells_name_each_group_once() {
    let all = cells();
    let ids: BTreeSet<&str> = all.iter().map(|cell| cell.id.as_str()).collect();
    let groups: BTreeSet<&str> = all.iter().map(|cell| cell.group.as_str()).collect();
    assert_eq!(ids.len(), all.len());
    assert_eq!(groups.len(), all.len());
}
