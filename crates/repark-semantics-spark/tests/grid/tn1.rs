use std::collections::{BTreeMap, BTreeSet};

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::{Statement, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{Collation, DataType, DecimalType, Field, Schema};

use crate::support::{World, every_function, fixture, is_not_yet, loaded, parse};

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
    let text = std::fs::read_to_string(fixture("tn1.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, text, _, names, types, wanted, group, measured] =
                line.split('\t').collect::<Vec<_>>()[..]
            else {
                panic!("{line}");
            };
            Cell {
                id: id.to_string(),
                text: text.replace("\\n", "\n"),
                names: names.to_string(),
                types: types.to_string(),
                wanted: wanted.to_string(),
                group: group.to_string(),
                measured: measured.to_string(),
            }
        })
        .collect()
}

fn column(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable)
}

fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let decimal = DataType::Decimal(DecimalType::new(10, 2).unwrap());
    let lcase = DataType::String(Collation::from_name("UTF8_LCASE").unwrap());
    let rtrim = DataType::String(Collation::from_name("UTF8_BINARY_RTRIM").unwrap());
    let fields = vec![
        column("id", DataType::Integer, false),
        column("i", DataType::Integer, true),
        column("l", DataType::Long, true),
        column("fl", DataType::Float, true),
        column("db", DataType::Double, true),
        column("d10", decimal, true),
        column("bo", DataType::Boolean, true),
        column("dt", DataType::Date, true),
        column("ts", DataType::Timestamp, true),
        column("s", DataType::string(), true),
        column("sc", lcase.clone(), true),
        column("sr", rtrim, true),
        column("ar", DataType::array(DataType::Integer, false), true),
        column(
            "mp",
            DataType::map(DataType::string(), DataType::Integer, false),
            true,
        ),
        column(
            "st",
            DataType::Struct(vec![
                column("a", DataType::Integer, true),
                column("b", DataType::string(), true),
            ]),
            true,
        ),
        column("s_nn", DataType::string(), false),
        column("sc_nn", lcase, false),
        column("i_nn", DataType::Integer, false),
        column("fl_nn", DataType::Float, false),
    ];
    let mut described = TableDescription::new(
        RelationName::named("ice", &["ns"], "t"),
        "uuid-t",
        Schema::new(fields),
    );
    described.metadata = Schema::new(iceberg_metadata());
    catalog.table(described, 0).unwrap();
    World {
        catalog,
        context: Context::spark(&["ice"]).using("ice", &["ns"]),
    }
}

fn bind_mode(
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

fn shown(statement: &Statement) -> String {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| column.column.data_type.simple_string())
        .collect();
    let flags: String = output.iter().map(|c| flag(c.column.nullable)).collect();
    format!("bound;{flags};{};{}", types.join("|"), names.join("|"))
}

fn spark_error(cell: &Cell) -> (String, BTreeMap<String, String>) {
    let head = cell.measured.split("; ansi off").next().unwrap_or_default();
    let (condition, body) = head.split_once(' ').unwrap_or((head, ""));
    let body = body.trim_start_matches("{\"").trim_end_matches("\"}");
    let pairs = body
        .split("\", \"")
        .filter_map(|pair| pair.split_once("\": \""))
        .map(|(key, value)| (key.to_string(), value.replace("\\\"", "\"")))
        .collect();
    (condition.to_string(), pairs)
}

fn refused(condition: &str, pairs: &BTreeMap<String, String>) -> String {
    let values: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("error;{condition};{}", values.join(";"))
}

fn wanted(cell: &Cell) -> String {
    match cell.wanted.as_str() {
        "spark" => {
            let flags = cell.measured.trim_start_matches("nullable=");
            let flags = flags.split(';').next().unwrap_or_default();
            format!("bound;{flags};{};{}", cell.types, cell.names)
        }
        "error" => {
            let (condition, pairs) = spark_error(cell);
            refused(&condition, &pairs)
        }
        other => other.to_string(),
    }
}

fn mine(error: &Error) -> String {
    let pairs: BTreeMap<String, String> = error
        .parameters()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    refused(error.condition().name(), &pairs)
}

fn outcome(cell: &Cell, world: &World, lookup: &MemoryFunctions, ansi: bool) -> String {
    match bind_mode(world, &cell.text, ansi, lookup) {
        Ok(statement) => shown(&statement),
        Err(error) if is_not_yet(&error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => mine(&error),
    }
}

fn judged(ansi: bool) -> Vec<(Cell, String)> {
    let lookup = every_function();
    let world = world();
    cells()
        .into_iter()
        .map(|cell| {
            let found = outcome(&cell, &world, &lookup, ansi);
            (cell, found)
        })
        .collect()
}

fn wrong(all: &[(Cell, String)], keep: impl Fn(&Cell) -> bool) -> (usize, Vec<String>) {
    let chosen: Vec<&(Cell, String)> = all.iter().filter(|(cell, _)| keep(cell)).collect();
    let wrong = chosen
        .iter()
        .filter(|(cell, found)| *found != wanted(cell))
        .map(|(cell, found)| format!("{} {}: {found} where {}", cell.id, cell.text, wanted(cell)))
        .collect();
    (chosen.len(), wrong)
}

fn checked(all: &[(Cell, String)], keep: impl Fn(&Cell) -> bool, expected_count: usize) {
    let (count, wrong) = wrong(all, keep);
    assert_eq!(count, expected_count);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn every_tn1_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged(true);
    let (count, wrong) = wrong(&all, |_| true);
    assert!(wrong.is_empty(), "{wrong:#?}");
    let bound = all.iter().filter(|(_, f)| f.starts_with("bound;")).count();
    let refused = all.iter().filter(|(_, f)| f.starts_with("error;")).count();
    let fallen = all
        .iter()
        .filter(|(_, f)| f.starts_with("not yet:"))
        .count();
    assert_eq!((count, bound, refused, fallen), (223, 62, 12, 149));
}

#[test]
fn both_ansi_modes_agree_on_every_tn1_cell() {
    let ansi_on = judged(true);
    let ansi_off = judged(false);
    let diffs: Vec<String> = ansi_on
        .iter()
        .zip(&ansi_off)
        .filter(|((_, on), (_, off))| on != off)
        .map(|((cell, on), (_, off))| format!("{}: on={on} off={off}", cell.id))
        .collect();
    assert!(diffs.is_empty(), "{diffs:#?}");
}

#[test]
fn spark_accepted_number_formats_bind_with_exact_decimal_type_and_nullability() {
    let all = judged(true);
    checked(&all, |cell| cell.wanted == "spark", 62);
}

#[test]
fn spark_refused_currency_and_sign_formats_never_bind() {
    let all = judged(true);
    let keep = |cell: &Cell| {
        cell.group.starts_with("bad.cur.")
            || cell.group.starts_with("bad.try.cur.")
            || cell.group.starts_with("bad.order.")
            || matches!(
                cell.group.as_str(),
                "bad.s_dot_dollar_pr"
                    | "bad.9_dot_9_dollar_9"
                    | "bad.9_s_dot_9"
                    | "bad.9_pr_dot_9"
                    | "bad.pr_dollar_9"
                    | "bad.s_mi_dot_9"
                    | "bad.dollar_9_s_mi"
            )
    };
    checked(&all, keep, 40);
    assert!(
        all.iter()
            .filter(|(c, _)| keep(c))
            .all(|(_, f)| !f.starts_with("bound;"))
    );
}

#[test]
fn spark_refused_separator_duplicate_empty_and_bad_char_formats_never_bind() {
    let all = judged(true);
    let keep = |cell: &Cell| {
        cell.group.starts_with("bad.empty")
            || cell.group.starts_with("bad.try.empty")
            || cell.group.starts_with("bad.nodigit.")
            || cell.group.starts_with("bad.sep.")
            || cell.group.starts_with("bad.dup.")
            || cell.group.starts_with("bad.char.")
            || matches!(
                cell.group.as_str(),
                "uni.dotted_I"
                    | "uni.lig_fi"
                    | "bad.dollar_comma_9"
                    | "bad.dot_9_dot"
                    | "bad.s_9_s_9"
                    | "bad.9_comma_s_9"
                    | "bad.9_s_comma_9"
            )
    };
    checked(&all, keep, 67);
    assert!(
        all.iter()
            .filter(|(c, _)| keep(c))
            .all(|(_, f)| !f.starts_with("bound;"))
    );
}

#[test]
fn precision_over_38_refuses_with_sparks_condition_and_parameters_after_format_check() {
    let all = judged(true);
    checked(
        &all,
        |cell| cell.group.starts_with("bad.prec.") || cell.group.starts_with("bad.try.prec."),
        7,
    );
    let cur = all
        .iter()
        .find(|(c, _)| c.group == "bad.prec.39_invalid_cur")
        .unwrap();
    assert!(cur.1.starts_with("not yet: a number format Spark refuses"));
}

#[test]
fn non_foldable_plain_formats_refuse_with_sparks_parameters_and_collated_ones_fall_back() {
    let all = judged(true);
    checked(
        &all,
        |cell| {
            cell.group.starts_with("bad.nonfold.")
                || cell.group.starts_with("bad.try.nonfold.")
                || cell.group.starts_with("coll.tbl.")
        },
        17,
    );
}

#[test]
fn wrong_input_types_refuse_with_sparks_condition_and_every_parameter() {
    let all = judged(true);
    checked(&all, |cell| cell.group.starts_with("bad.type."), 3);
}

#[test]
fn non_literal_formats_arity_and_named_arguments_fall_back_by_name() {
    let all = judged(true);
    checked(
        &all,
        |cell| {
            cell.group.starts_with("ok.fmt.")
                || cell.group.starts_with("ok.try.fmt.")
                || cell.group.starts_with("ok.collated.")
                || cell.group.starts_with("bad.arity.")
                || cell.group.starts_with("bad.try.arity.")
                || cell.group == "bad.named"
        },
        15,
    );
}

#[test]
fn collated_first_argument_falls_back_while_uncollated_binds_as_spark() {
    let all = judged(true);
    let collated = |cell: &Cell| cell.group.starts_with("coll.arg0.");
    checked(&all, collated, 12);
    assert!(
        all.iter()
            .filter(|(c, _)| collated(c))
            .all(|(_, f)| f == "not yet: a number format over a collated string")
    );
    let uncollated = |cell: &Cell| {
        matches!(
            cell.group.as_str(),
            "ok.digits.999_col"
                | "ok.digits.000_nn"
                | "ok.try.000_nn"
                | "ok.dec.dot_mid"
                | "ok.cur.lead"
                | "ok.comb.s_99_mi"
                | "ok.comb.try_s_99_mi"
                | "ok.comb.s_dollar_pr"
                | "ok.comb.mi_99_pr"
                | "ok.comb.try_mi_99_pr"
        )
    };
    checked(&all, uncollated, 10);
    assert!(
        all.iter()
            .filter(|(c, _)| uncollated(c))
            .all(|(_, f)| f.starts_with("bound;"))
    );
}

#[test]
fn the_tn1_cells_name_each_group_once() {
    let all = cells();
    let groups: BTreeSet<&str> = all.iter().map(|cell| cell.group.as_str()).collect();
    assert_eq!(groups.len(), all.len());
}
