use std::collections::{BTreeMap, BTreeSet};

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::{Expr, Plan, Statement, WindowFunction, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{Collation, DataType, DecimalType, Field, Scalar, Schema};

use crate::support::{World, every_function, fixture, is_not_yet, loaded, parse};

const FAMILY: [&str; 11] = [
    "theta_sketch_agg",
    "theta_union_agg",
    "theta_intersection_agg",
    "hll_sketch_agg",
    "hll_union_agg",
    "theta_sketch_estimate",
    "theta_union",
    "theta_intersection",
    "theta_difference",
    "hll_sketch_estimate",
    "hll_union",
];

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
    let text = std::fs::read_to_string(fixture("sk1.rows.tsv")).unwrap();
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
        column("g", DataType::Integer, false),
        column("ty", DataType::Byte, true),
        column("sh", DataType::Short, true),
        column("i", DataType::Integer, true),
        column("l", DataType::Long, true),
        column("fl", DataType::Float, true),
        column("db", DataType::Double, true),
        column("dc", decimal, true),
        column("s", DataType::string(), true),
        column("sc", lcase, true),
        column("sr", rtrim, true),
        column("bn", DataType::Binary, true),
        column("bn2", DataType::Binary, true),
        column("hbn", DataType::Binary, true),
        column("hbn2", DataType::Binary, true),
        column("dt", DataType::Date, true),
        column("ts", DataType::Timestamp, true),
        column("bo", DataType::Boolean, true),
        column("ai", DataType::array(DataType::Integer, false), true),
        column("al", DataType::array(DataType::Long, false), true),
        column("as_", DataType::array(DataType::Short, false), true),
        column("ad", DataType::array(DataType::Double, false), true),
        column("astr", DataType::array(DataType::string(), false), true),
        column(
            "mp",
            DataType::map(DataType::Integer, DataType::Integer, false),
            true,
        ),
        column(
            "st",
            DataType::Struct(vec![column("a", DataType::Integer, true)]),
            true,
        ),
        column("i_nn", DataType::Integer, false),
        column("bn_nn", DataType::Binary, false),
        column("bn2_nn", DataType::Binary, false),
        column("hbn_nn", DataType::Binary, false),
        column("hbn2_nn", DataType::Binary, false),
        column("bo_nn", DataType::Boolean, false),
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

fn of(ids: &[&str]) -> impl Fn(&Cell) -> bool {
    let ids: Vec<String> = ids.iter().map(|id| format!("sk1.N{id}")).collect();
    move |cell| ids.contains(&cell.id)
}

fn checked(all: &[(Cell, String)], ids: &[&str]) {
    let (count, wrong) = wrong(all, of(ids));
    assert_eq!(count, ids.len());
    assert!(wrong.is_empty(), "{wrong:#?}");
}

fn call_arguments(statement: &Statement, name: &str) -> Vec<Expr> {
    let Statement::Query(query) = statement else {
        panic!("not a query");
    };
    let mut plans: Vec<&Plan> = vec![&query.input];
    while let Some(plan) = plans.pop() {
        plans.extend(plan.inputs());
        if let Plan::Aggregate(node) = plan {
            for aggregate in &node.aggregates {
                let id = aggregate.call.signature.id().to_string();
                if id.trim_start_matches("builtin.") == name {
                    return aggregate.call.arguments.clone();
                }
            }
        }
        if let Plan::Window(node) = plan {
            for def in &node.functions {
                if let WindowFunction::Aggregate(aggregate) = &def.call.function {
                    let id = aggregate.signature.id().to_string();
                    if id.trim_start_matches("builtin.") == name {
                        return aggregate.arguments.clone();
                    }
                }
            }
        }
        let mut pending = plan.expressions();
        while let Some(expr) = pending.pop() {
            pending.extend(expr.children());
            if let Expr::Call(call) = expr {
                let id = call.signature.id().to_string();
                if id.trim_start_matches("builtin.") == name {
                    return call.arguments.clone();
                }
            }
        }
    }
    panic!("no call of {name}");
}

#[test]
fn every_sk1_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged(true);
    let (count, wrong) = wrong(&all, |_| true);
    assert!(wrong.is_empty(), "{wrong:#?}");
    let bound = all.iter().filter(|(_, f)| f.starts_with("bound;")).count();
    let refused = all.iter().filter(|(_, f)| f.starts_with("error;")).count();
    let fallen = all
        .iter()
        .filter(|(_, f)| f.starts_with("not yet:"))
        .count();
    assert_eq!((count, bound, refused, fallen), (150, 89, 49, 12));
}

#[test]
fn both_ansi_modes_agree_on_every_sk1_cell() {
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
fn theta_and_hll_aggregates_return_non_nullable_binary() {
    let all = judged(true);
    checked(
        &all,
        &[
            "001", "002", "003", "004", "005", "006", "007", "008", "009", "010", "025", "026",
            "038", "039", "048", "049", "053", "054", "055", "056", "057", "058", "059", "069",
            "070", "079", "080", "081",
        ],
    );
}

#[test]
fn theta_and_hll_scalars_return_expected_type_and_propagate_nullability() {
    let all = judged(true);
    checked(
        &all,
        &[
            "089", "090", "094", "095", "096", "100", "101", "102", "103", "105", "106", "112",
            "113", "117", "118", "121", "122", "123", "124", "125",
        ],
    );
}

#[test]
fn no_implicit_cast_is_let_through_for_any_sketch_function() {
    let all = judged(true);
    checked(
        &all,
        &[
            "011", "012", "013", "014", "015", "016", "017", "018", "019", "020", "021", "024",
            "033", "034", "035", "036", "037", "044", "045", "046", "050", "051", "060", "061",
            "062", "063", "064", "065", "066", "067", "077", "078", "084", "085", "086", "087",
            "091", "092", "097", "098", "107", "109", "110", "114", "115", "119", "126", "128",
            "129",
        ],
    );
    let world = world();
    let lookup = every_function();
    for name in FAMILY {
        for cell in cells() {
            if !cell.text.contains(&format!("{name}(")) || cell.text.contains("CAST(") {
                continue;
            }
            let Ok(statement) = bind_mode(&world, &cell.text, true, &lookup) else {
                continue;
            };
            let args = call_arguments(&statement, name);
            for arg in &args {
                assert!(
                    !matches!(arg, Expr::Cast(_)),
                    "{} ({name}) inserted an implicit cast: {arg:?}",
                    cell.id
                );
            }
        }
    }
}

#[test]
fn untyped_null_is_retyped_and_printed_as_null() {
    let all = judged(true);
    checked(
        &all,
        &[
            "022", "023", "029", "030", "043", "047", "052", "068", "073", "074", "082", "088",
            "093", "099", "108", "111", "116", "120", "127", "130",
        ],
    );
    let world = world();
    let lookup = every_function();
    let checks: &[(&str, &str, usize, DataType)] = &[
        (
            "SELECT theta_sketch_agg(NULL) FROM t",
            "theta_sketch_agg",
            0,
            DataType::array(DataType::Integer, true),
        ),
        (
            "SELECT hll_sketch_agg(NULL) FROM t",
            "hll_sketch_agg",
            0,
            DataType::Integer,
        ),
        (
            "SELECT theta_sketch_agg(i, NULL) FROM t",
            "theta_sketch_agg",
            1,
            DataType::Integer,
        ),
        (
            "SELECT theta_union_agg(NULL) FROM t",
            "theta_union_agg",
            0,
            DataType::Binary,
        ),
        (
            "SELECT hll_union_agg(hbn, NULL) FROM t",
            "hll_union_agg",
            1,
            DataType::Boolean,
        ),
        (
            "SELECT theta_sketch_estimate(NULL) FROM t",
            "theta_sketch_estimate",
            0,
            DataType::Binary,
        ),
        (
            "SELECT hll_sketch_estimate(NULL) FROM t",
            "hll_sketch_estimate",
            0,
            DataType::Binary,
        ),
        (
            "SELECT theta_union(NULL, bn2) FROM t",
            "theta_union",
            0,
            DataType::Binary,
        ),
        (
            "SELECT theta_union(bn_nn, bn2_nn, NULL) FROM t",
            "theta_union",
            2,
            DataType::Integer,
        ),
        (
            "SELECT hll_union(hbn_nn, hbn2_nn, NULL) FROM t",
            "hll_union",
            2,
            DataType::Boolean,
        ),
    ];
    for (sql, name, index, expected_type) in checks {
        let statement = bind_mode(&world, sql, true, &lookup).unwrap();
        let args = call_arguments(&statement, name);
        assert_eq!(
            args[*index],
            Expr::Literal(Scalar::Null(expected_type.clone())),
            "{sql}"
        );
    }
}

#[test]
fn default_optional_arguments_fill_spark_values_in_plan_names_and_errors() {
    let world = world();
    let lookup = every_function();
    let defaults: &[(&str, &str, usize, Scalar)] = &[
        (
            "SELECT theta_sketch_agg(i) FROM t",
            "theta_sketch_agg",
            1,
            Scalar::Integer(12),
        ),
        (
            "SELECT theta_union_agg(bn) FROM t",
            "theta_union_agg",
            1,
            Scalar::Integer(12),
        ),
        (
            "SELECT hll_sketch_agg(i) FROM t",
            "hll_sketch_agg",
            1,
            Scalar::Integer(12),
        ),
        (
            "SELECT hll_union_agg(hbn) FROM t",
            "hll_union_agg",
            1,
            Scalar::Boolean(false),
        ),
        (
            "SELECT theta_union(bn, bn2) FROM t",
            "theta_union",
            2,
            Scalar::Integer(12),
        ),
        (
            "SELECT hll_union(hbn, hbn2) FROM t",
            "hll_union",
            2,
            Scalar::Boolean(false),
        ),
    ];
    for (sql, name, index, expected_default) in defaults {
        let statement = bind_mode(&world, sql, true, &lookup).unwrap();
        let args = call_arguments(&statement, name);
        assert_eq!(
            args[*index],
            Expr::Literal(expected_default.clone()),
            "{sql}"
        );
    }
    let all = judged(true);
    checked(
        &all,
        &[
            "001", "011", "038", "045", "054", "060", "079", "086", "100", "109", "121", "128",
        ],
    );
}

#[test]
fn runtime_range_and_non_constant_sketch_parameters_bind_at_analysis() {
    let all = judged(true);
    checked(
        &all,
        &[
            "027", "028", "031", "032", "040", "041", "042", "071", "072", "075", "076", "083",
            "104", "105", "106", "124", "125",
        ],
    );
}

#[test]
fn wrong_input_types_refuse_with_sparks_condition_and_every_parameter() {
    let all = judged(true);
    checked(
        &all,
        &[
            "011", "017", "020", "024", "033", "034", "044", "046", "050", "060", "063", "067",
            "077", "084", "085", "091", "092", "097", "107", "109", "114", "119", "126", "128",
        ],
    );
}

#[test]
fn aggregate_clauses_bind_and_filter_falls_back_by_name() {
    let all = judged(true);
    checked(
        &all,
        &["143", "144", "145", "146", "147", "148", "149", "150"],
    );
    let filter = all.iter().find(|(c, _)| c.id == "sk1.N144").unwrap();
    assert_eq!(
        filter.1,
        "bound;N;binary;theta_sketch_agg(i, 12) FILTER (WHERE (g = 1))"
    );
}

#[test]
fn wrong_argument_counts_fall_back_by_name() {
    let all = judged(true);
    let ids = [
        "131", "132", "133", "134", "135", "136", "137", "138", "139", "140", "141", "142",
    ];
    checked(&all, &ids);
    let keep = of(&ids);
    let fallen = all
        .iter()
        .filter(|(cell, found)| keep(cell) && found.starts_with("not yet: the function "))
        .count();
    assert_eq!(fallen, ids.len());
}

#[test]
fn the_sk1_cells_name_each_group_once() {
    let all = cells();
    let groups: BTreeSet<&str> = all.iter().map(|cell| cell.group.as_str()).collect();
    assert_eq!(groups.len(), all.len());
}
