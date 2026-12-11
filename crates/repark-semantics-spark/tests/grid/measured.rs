use std::collections::{BTreeMap, BTreeSet};

use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::{Expr, Plan, Statement};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_types::{DataType, DecimalType, Field, Scalar, Schema};

use crate::support::{World, bind, every_function, fixture, is_not_yet};

const FAMILY: [(&str, usize); 17] = [
    ("regr_count", 2),
    ("regr_avgx", 2),
    ("regr_avgy", 2),
    ("regr_sxx", 2),
    ("regr_syy", 2),
    ("regr_sxy", 2),
    ("regr_slope", 2),
    ("regr_intercept", 2),
    ("regr_r2", 2),
    ("bitmap_bucket_number", 1),
    ("bitmap_bit_position", 1),
    ("bitmap_count", 1),
    ("bitmap_construct_agg", 1),
    ("bitmap_or_agg", 1),
    ("bitmap_and_agg", 1),
    ("equal_null", 2),
    ("nanvl", 2),
];

const REPLACED: [&str; 1] = ["equal_null"];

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
    let text = std::fs::read_to_string(fixture("fl.rows.tsv")).unwrap();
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

fn pair(first: &str, second: &str) -> DataType {
    DataType::Struct(vec![
        column(first, DataType::Integer, false),
        column(second, DataType::Integer, false),
    ])
}

fn tables() -> Vec<(&'static str, Vec<Field>)> {
    let decimal = DataType::Decimal(DecimalType::new(10, 2).unwrap());
    let narrow = DataType::Decimal(DecimalType::new(5, 0).unwrap());
    let wide = DataType::Decimal(DecimalType::new(38, 18).unwrap());
    vec![
        (
            "t",
            vec![
                column("id", DataType::Integer, false),
                column("g", DataType::Integer, false),
                column("i", DataType::Integer, true),
                column("l", DataType::Long, true),
                column("dc", decimal, true),
                column("db", DataType::Double, true),
                column("fl", DataType::Float, true),
                column("s", DataType::string(), true),
                column("dt", DataType::Date, true),
                column("bn", DataType::Binary, true),
                column("bo", DataType::Boolean, true),
            ],
        ),
        (
            "testRegression",
            vec![
                column("k", DataType::Integer, false),
                column("y", DataType::Integer, true),
                column("x", DataType::Integer, true),
            ],
        ),
        (
            "regr_test",
            vec![
                column("x", DataType::Integer, false),
                column("y", DataType::Integer, false),
            ],
        ),
        ("t1", vec![column("col1", DataType::string(), true)]),
        (
            "nm",
            vec![
                column("s", pair("a", "b"), false),
                column("t", pair("b", "a"), false),
            ],
        ),
        (
            "w",
            vec![
                column("d50", narrow, true),
                column("d3818", wide, true),
                column(
                    "st",
                    DataType::Struct(vec![
                        column("a", DataType::Integer, true),
                        column("b", DataType::string(), true),
                    ]),
                    true,
                ),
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

fn spark_error(cell: &Cell) -> (String, Vec<(String, String)>) {
    let head = cell.measured.split("; ansi off").next().unwrap_or_default();
    let (condition, body) = head.split_once(' ').unwrap_or((head, ""));
    let body = body.trim_start_matches("{\"").trim_end_matches("\"}");
    let pairs = body
        .split("\", \"")
        .filter_map(|pair| pair.split_once("\": \""))
        .map(|(key, value)| (key.to_string(), value.replace("\\\\\"", "\"")))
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

fn mine(cell: &Cell, error: &Error) -> String {
    let (_, pairs) = spark_error(cell);
    let found: Vec<(String, String)> = pairs
        .iter()
        .map(|(key, _)| {
            let value = error.parameter(key).unwrap_or("?").to_string();
            (key.clone(), value)
        })
        .collect();
    refused(error.condition().name(), &found)
}

fn outcome(
    cell: &Cell,
    world: &World,
    lookup: &repark_testkit::function_lookup::MemoryFunctions,
) -> String {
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

fn wrong(all: &[(Cell, String)], keep: impl Fn(&Cell) -> bool) -> (usize, Vec<String>) {
    let chosen: Vec<&(Cell, String)> = all.iter().filter(|(cell, _)| keep(cell)).collect();
    let wrong = chosen
        .iter()
        .filter(|(cell, found)| *found != wanted(cell))
        .map(|(cell, found)| format!("{} {}: {found} where {}", cell.id, cell.text, wanted(cell)))
        .collect();
    (chosen.len(), wrong)
}

fn arity(name: &str) -> Option<usize> {
    FAMILY.iter().find(|(n, _)| *n == name).map(|(_, a)| *a)
}

fn cast_of(expr: &Expr) -> String {
    match expr {
        Expr::Cast(cast) => cast.data_type.simple_string(),
        Expr::Literal(Scalar::Null(data_type)) if *data_type != DataType::Null => {
            data_type.simple_string()
        }
        _ => "-".to_string(),
    }
}

fn called(name: &str, arguments: &[Expr], into: &mut BTreeSet<String>) {
    let name = name.trim_start_matches("builtin.").trim_matches('`');
    if arity(name).is_some() {
        let casts: Vec<String> = arguments.iter().map(cast_of).collect();
        into.insert(format!("{name}({})", casts.join(", ")));
    }
}

fn plan_calls(statement: &Statement) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let Statement::Query(query) = statement else {
        return found;
    };
    let mut plans: Vec<&Plan> = vec![&query.input];
    while let Some(plan) = plans.pop() {
        plans.extend(plan.inputs());
        if let Plan::Aggregate(node) = plan {
            for aggregate in &node.aggregates {
                let id = aggregate.call.signature.id().to_string();
                called(&id, &aggregate.call.arguments, &mut found);
            }
        }
        let mut pending = plan.expressions();
        while let Some(expr) = pending.pop() {
            pending.extend(expr.children());
            if let Expr::Call(call) = expr {
                called(
                    &call.signature.id().to_string(),
                    &call.arguments,
                    &mut found,
                );
            }
        }
    }
    found
}

fn split_top(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut current = String::new();
    for ch in text.chars() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                parts.push(current.trim().to_string());
                current.clear();
                continue;
            }
            _ => {}
        }
        current.push(ch);
    }
    if !current.trim().is_empty() {
        parts.push(current.trim().to_string());
    }
    parts
}

fn inner(text: &str) -> &str {
    let mut depth = 0usize;
    for (at, ch) in text.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' if depth == 1 => return &text[1..at],
            ')' => depth -= 1,
            _ => {}
        }
    }
    ""
}

fn spark_cast(argument: &str) -> String {
    let argument = argument.trim_start_matches("distinct ");
    if !argument.starts_with("cast(") {
        return "-".to_string();
    }
    let body = inner(&argument[4..]);
    body.rsplit(" as ").next().unwrap_or("-").to_string()
}

fn text_calls(item: &str, into: &mut BTreeSet<String>) {
    for (at, _) in item.char_indices() {
        let before = item[..at].chars().last();
        if before.is_some_and(|c| c.is_alphanumeric() || c == '_') {
            continue;
        }
        let rest = &item[at..];
        let Some(open) = rest.find('(') else { continue };
        let name = &rest[..open];
        let Some(count) = arity(name) else { continue };
        let arguments = split_top(inner(&rest[open..]));
        let casts: Vec<String> = arguments
            .iter()
            .take(count)
            .map(|a| spark_cast(a))
            .collect();
        into.insert(format!("{name}({})", casts.join(", ")));
    }
}

fn spark_calls(cell: &Cell) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let Some((_, analyzed)) = cell.measured.split_once("analyzed: ") else {
        return found;
    };
    let Some(open) = analyzed.find("List(") else {
        return found;
    };
    for item in split_top(inner(&analyzed[open + 4..])) {
        let mut depth = 0usize;
        let mut cut = None;
        for (at, ch) in item.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => depth = depth.saturating_sub(1),
                _ if depth == 0 && item[at..].starts_with(" AS ") => {
                    cut = Some(at);
                    break;
                }
                _ => {}
            }
        }
        if let Some(cut) = cut {
            text_calls(&item[..cut], &mut found);
        }
    }
    found
}

fn by_name(calls: &BTreeSet<String>) -> BTreeMap<String, BTreeSet<String>> {
    let mut named: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for call in calls {
        let name = call.split('(').next().unwrap_or_default().to_string();
        named.entry(name).or_default().insert(call.clone());
    }
    named
}

fn of(ids: &[&str]) -> impl Fn(&Cell) -> bool {
    let ids: Vec<String> = ids.iter().map(|id| format!("fl.N{id}")).collect();
    move |cell| ids.contains(&cell.id)
}

fn checked(all: &[(Cell, String)], ids: &[&str]) {
    let (count, wrong) = wrong(all, of(ids));
    assert_eq!(count, ids.len());
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn every_fl1_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged();
    let (count, wrong) = wrong(&all, |_| true);
    assert!(wrong.is_empty(), "{wrong:#?}");
    let bound = all.iter().filter(|(_, f)| f.starts_with("bound;")).count();
    let refused = all.iter().filter(|(_, f)| f.starts_with("error;")).count();
    assert_eq!((count, bound, refused), (142, 82, 28));
}

#[test]
fn every_bound_family_call_carries_sparks_argument_casts() {
    let lookup = every_function();
    let world = world();
    let mut compared = 0;
    let mut off = Vec::new();
    for cell in cells() {
        let Ok(statement) = bind(&world, &cell.text, false, &lookup) else {
            continue;
        };
        let spark = by_name(&spark_calls(&cell));
        let found = by_name(&plan_calls(&statement));
        for (name, calls) in &spark {
            if REPLACED.contains(&name.as_str()) {
                continue;
            }
            compared += 1;
            if found.get(name) != Some(calls) {
                off.push(format!(
                    "{}: spark {calls:?} mine {:?}",
                    cell.id,
                    found.get(name)
                ));
            }
        }
    }
    assert!(off.is_empty(), "{off:#?}");
    assert_eq!(compared, 92);
}

#[test]
fn regr_avgx_and_regr_avgy_take_avgs_result_over_x_and_over_y() {
    let all = judged();
    checked(
        &all,
        &[
            "002", "003", "017", "018", "019", "020", "021", "022", "024", "040",
        ],
    );
}

#[test]
fn nanvl_is_float_only_over_two_floats_or_a_float_and_null() {
    let all = judged();
    checked(
        &all,
        &["094", "095", "096", "097", "098", "123", "135", "137"],
    );
}

#[test]
fn bitmap_count_or_and_take_binary_exactly_and_refuse_null() {
    let all = judged();
    checked(
        &all,
        &[
            "043", "053", "054", "055", "060", "061", "062", "105", "107", "108", "110", "112",
            "113", "114", "115", "116", "118", "121",
        ],
    );
}

#[test]
fn a_wrong_argument_type_names_sparks_required_type() {
    let all = judged();
    checked(
        &all,
        &[
            "016", "023", "026", "028", "029", "052", "106", "109", "111", "117",
        ],
    );
}

#[test]
fn equal_null_refuses_with_sparks_sql_expr() {
    let all = judged();
    checked(&all, &["093"]);
}

#[test]
fn equal_null_is_never_null() {
    let all = judged();
    checked(&all, &["090", "091", "092", "122"]);
}

#[test]
fn nullif_and_nullifzero_fall_back_as_the_lookup_does_not_hold_them() {
    let all = judged();
    let ids = [
        "078", "079", "080", "081", "082", "083", "084", "085", "086", "087", "088", "089", "124",
        "125", "136",
    ];
    checked(&all, &ids);
    let keep = of(&ids);
    let fallen = all
        .iter()
        .filter(|(cell, found)| keep(cell) && found.starts_with("not yet: the function nullif"))
        .count();
    assert_eq!(fallen, ids.len());
}

#[test]
fn equal_null_over_two_unequal_array_or_struct_types_falls_back() {
    let all = judged();
    checked(&all, &["138", "139", "140", "141", "142"]);
}

#[test]
fn a_bitmap_position_out_of_range_is_a_run_time_error_and_binds() {
    let all = judged();
    checked(&all, &["063", "064", "065", "075"]);
}

#[test]
fn the_cells_name_each_group_once() {
    let all = cells();
    let groups: BTreeSet<&str> = all.iter().map(|cell| cell.group.as_str()).collect();
    assert_eq!(groups.len(), all.len());
}

fn chain(expr: &Expr) -> String {
    let mut steps = Vec::new();
    let mut current = expr;
    while let Expr::Cast(cast) = current {
        steps.push(cast.data_type.simple_string());
        current = &cast.input;
    }
    if let Expr::Literal(Scalar::Null(data_type)) = current
        && *data_type != DataType::Null
    {
        steps.push(format!("null {}", data_type.simple_string()));
    }
    steps.join(" <- ")
}

fn chains(text: &str, name: &str) -> Vec<String> {
    let statement = bind(&world(), text, false, &every_function()).unwrap();
    let Statement::Query(query) = &statement else {
        panic!("{text}: not a query");
    };
    let mut plans: Vec<&Plan> = vec![&query.input];
    while let Some(plan) = plans.pop() {
        plans.extend(plan.inputs());
        let mut pending = plan.expressions();
        while let Some(expr) = pending.pop() {
            pending.extend(expr.children());
            let Expr::Call(call) = expr else {
                continue;
            };
            let id = call.signature.id().to_string();
            if id.trim_start_matches("builtin.") == name {
                return call.arguments.iter().map(chain).collect();
            }
        }
    }
    panic!("{text}: no call of {name}");
}

#[test]
fn equal_null_casts_a_null_to_the_other_interval() {
    let found = chains("SELECT equal_null(NULL, INTERVAL '1' YEAR)", "equal_null");
    assert_eq!(found, ["interval year", ""]);
}

#[test]
fn equal_null_casts_a_null_to_the_other_atomic_type() {
    let found = chains("SELECT equal_null(bo, NULL) FROM t", "equal_null");
    assert_eq!(found, ["", "boolean"]);
}

#[test]
fn equal_null_casts_a_column_to_the_other_or_a_wider_type() {
    let found = chains("SELECT equal_null(i, l) FROM t", "equal_null");
    assert_eq!(found, ["bigint", ""]);
}

#[test]
fn equal_null_casts_a_null_to_the_other_decimal() {
    let found = chains("SELECT equal_null(NULL, dc) FROM t", "equal_null");
    assert_eq!(found, ["decimal(10,2)", ""]);
}

#[test]
fn equal_null_casts_a_null_to_the_other_struct_or_array() {
    let found = chains("SELECT equal_null(NULL, array(1))", "equal_null");
    assert_eq!(found, ["array<int>", ""]);
}

#[test]
fn equal_null_binds_two_equal_array_or_struct_types_without_a_cast() {
    for text in [
        "SELECT equal_null(array(st), array(st)) FROM w",
        "SELECT equal_null(named_struct('a', 1, 'b', 'x'), named_struct('c', 1, 'd', 'y'))",
        "SELECT equal_null(s, t) FROM nm",
    ] {
        assert_eq!(chains(text, "equal_null"), ["", ""], "{text}");
    }
}

#[test]
fn equal_null_types_a_null_as_the_other_string() {
    let found = chains("SELECT equal_null(NULL, s) FROM t", "equal_null");
    assert_eq!(found, ["null string", ""]);
}

#[test]
fn equal_null_casts_a_column_to_a_wider_decimal() {
    let found = chains("SELECT equal_null(dc, i) FROM t", "equal_null");
    assert_eq!(found[0], "decimal(12,2)");
}

#[test]
fn equal_null_casts_an_integral_to_a_decimal_and_then_to_the_wider_one() {
    let found = chains("SELECT equal_null(dc, i) FROM t", "equal_null");
    assert_eq!(found[1], "decimal(12,2) <- decimal(10,0)");
}

#[test]
fn nanvl_casts_a_null_second_argument_to_the_first_type_and_then_to_double() {
    let found = chains("SELECT nanvl(i, NULL) FROM t", "nanvl");
    assert_eq!(found, ["double", "double <- int"]);
}
