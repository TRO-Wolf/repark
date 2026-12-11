use std::collections::{BTreeMap, BTreeSet};

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::{Expr, Plan, Statement, WindowFunction, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{Collation, DataType, DayTimeField, DayTimeRange, DecimalType, Field, Schema};

use crate::support::{World, every_function, fixture, is_not_yet, loaded, parse};

const FAMILY: [(&str, usize); 25] = [
    ("kll_sketch_agg_bigint", 2),
    ("kll_sketch_agg_float", 2),
    ("kll_sketch_agg_double", 2),
    ("kll_merge_agg_bigint", 2),
    ("kll_merge_agg_float", 2),
    ("kll_merge_agg_double", 2),
    ("kll_sketch_get_n_bigint", 1),
    ("kll_sketch_get_n_float", 1),
    ("kll_sketch_get_n_double", 1),
    ("kll_sketch_to_string_bigint", 1),
    ("kll_sketch_to_string_float", 1),
    ("kll_sketch_to_string_double", 1),
    ("kll_sketch_merge_bigint", 2),
    ("kll_sketch_merge_float", 2),
    ("kll_sketch_merge_double", 2),
    ("kll_sketch_get_quantile_bigint", 2),
    ("kll_sketch_get_quantile_float", 2),
    ("kll_sketch_get_quantile_double", 2),
    ("kll_sketch_get_rank_bigint", 2),
    ("kll_sketch_get_rank_float", 2),
    ("kll_sketch_get_rank_double", 2),
    ("approx_top_k", 3),
    ("approx_top_k_accumulate", 2),
    ("approx_top_k_combine", 2),
    ("approx_top_k_estimate", 2),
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
    let text = std::fs::read_to_string(fixture("sk2.rows.tsv")).unwrap();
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

fn state_struct(f0: DataType, f1: DataType, f2: DataType, f3: DataType) -> DataType {
    DataType::Struct(vec![
        column("sketch", f0, false),
        column("maxItemsTracked", f1, false),
        column("itemDataType", f2, true),
        column("itemDataTypeDDL", f3, false),
    ])
}

fn scalar_fields(lcase: &DataType) -> Vec<Field> {
    let decimal = DataType::Decimal(DecimalType::new(10, 2).unwrap());
    let rtrim = DataType::String(Collation::from_name("UTF8_BINARY_RTRIM").unwrap());
    let day =
        DataType::DayTimeInterval(DayTimeRange::new(DayTimeField::Day, DayTimeField::Day).unwrap());
    vec![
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
        column("sc", lcase.clone(), true),
        column("sr", rtrim, true),
        column("bn", DataType::Binary, true),
        column("bn2", DataType::Binary, true),
        column("dt", DataType::Date, true),
        column("ts", DataType::Timestamp, true),
        column("tsn", DataType::TimestampNtz, true),
        column("bo", DataType::Boolean, true),
        column("iv", day, true),
        column("ai", DataType::array(DataType::Integer, false), true),
        column("al", DataType::array(DataType::Long, false), true),
        column("af", DataType::array(DataType::Float, false), true),
        column("ad", DataType::array(DataType::Double, false), true),
        column("astr", DataType::array(DataType::string(), false), true),
        column(
            "mp",
            DataType::map(DataType::Integer, DataType::Integer, false),
            true,
        ),
        column(
            "st",
            DataType::Struct(vec![column("a", DataType::Integer, false)]),
            true,
        ),
        column("bn_nn", DataType::Binary, false),
        column("bn2_nn", DataType::Binary, false),
        column("i_nn", DataType::Integer, false),
        column("l_nn", DataType::Long, false),
        column("fl_nn", DataType::Float, false),
        column("db_nn", DataType::Double, false),
    ]
}

fn state_fields(lcase: DataType) -> Vec<Field> {
    let ok_state = state_struct(
        DataType::Binary,
        DataType::Integer,
        DataType::Integer,
        DataType::string(),
    );
    vec![
        column("st_ok", ok_state.clone(), true),
        column(
            "st_str",
            state_struct(
                DataType::Binary,
                DataType::Integer,
                lcase.clone(),
                DataType::string(),
            ),
            true,
        ),
        column(
            "st_other",
            DataType::Struct(vec![
                column("a", DataType::Binary, false),
                column("b", DataType::Integer, false),
                column("c", DataType::Long, true),
                column("d", DataType::string(), false),
            ]),
            true,
        ),
        column(
            "st_3",
            DataType::Struct(vec![
                column("sketch", DataType::Binary, false),
                column("maxItemsTracked", DataType::Integer, false),
                column("itemDataType", DataType::Integer, true),
            ]),
            true,
        ),
        column(
            "st_5",
            DataType::Struct(vec![
                column("sketch", DataType::Binary, false),
                column("maxItemsTracked", DataType::Integer, false),
                column("itemDataType", DataType::Integer, true),
                column("itemDataTypeDDL", DataType::string(), false),
                column("extra", DataType::Integer, false),
            ]),
            true,
        ),
        column(
            "st_f0",
            state_struct(
                DataType::string(),
                DataType::Integer,
                DataType::Integer,
                DataType::string(),
            ),
            true,
        ),
        column(
            "st_f1",
            state_struct(
                DataType::Binary,
                DataType::Long,
                DataType::Integer,
                DataType::string(),
            ),
            true,
        ),
        column(
            "st_f2",
            state_struct(
                DataType::Binary,
                DataType::Integer,
                DataType::Binary,
                DataType::string(),
            ),
            true,
        ),
        column(
            "st_f3",
            state_struct(
                DataType::Binary,
                DataType::Integer,
                DataType::Integer,
                DataType::Integer,
            ),
            true,
        ),
        column(
            "st_f3_coll",
            state_struct(
                DataType::Binary,
                DataType::Integer,
                DataType::Integer,
                lcase,
            ),
            true,
        ),
        column("st_ok_nn", ok_state, false),
    ]
}

fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let lcase = DataType::String(Collation::from_name("UTF8_LCASE").unwrap());
    let mut fields = scalar_fields(&lcase);
    fields.extend(state_fields(lcase));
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

fn spark_error(cell: &Cell) -> (String, Vec<(String, String)>) {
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
    let mut keys: BTreeSet<String> = pairs.iter().map(|(k, _)| k.clone()).collect();
    keys.extend(error.parameters().map(|(k, _)| k.to_string()));
    let found: Vec<(String, String)> = keys
        .into_iter()
        .map(|key| {
            let value = error.parameter(&key).unwrap_or("?").to_string();
            (key, value)
        })
        .collect();
    refused(error.condition().name(), &found)
}

fn outcome(cell: &Cell, world: &World, ansi: bool, lookup: &MemoryFunctions) -> String {
    match bind_mode(world, &cell.text, ansi, lookup) {
        Ok(statement) => shown(&statement),
        Err(error) if is_not_yet(&error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => mine(cell, &error),
    }
}

fn judged(ansi: bool) -> Vec<(Cell, String)> {
    let lookup = every_function();
    let world = world();
    cells()
        .into_iter()
        .map(|cell| {
            let found = outcome(&cell, &world, ansi, &lookup);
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

fn family_arity(name: &str) -> Option<usize> {
    FAMILY.iter().find(|(n, _)| *n == name).map(|(_, a)| *a)
}

fn cast_of(expr: &Expr) -> String {
    match expr {
        Expr::Cast(cast) => cast.data_type.simple_string(),
        _ => "-".to_string(),
    }
}

fn called(name: &str, arguments: &[Expr], into: &mut BTreeSet<String>) {
    let name = name.trim_start_matches("builtin.").trim_matches('`');
    if family_arity(name).is_some() {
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
        if let Plan::Window(node) = plan {
            for def in &node.functions {
                if let WindowFunction::Aggregate(aggregate) = &def.call.function {
                    let id = aggregate.signature.id().to_string();
                    called(&id, &aggregate.arguments, &mut found);
                }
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
            '(' | '[' => depth += 1,
            ')' | ']' => depth = depth.saturating_sub(1),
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

fn inner_parens(text: &str) -> &str {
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

fn inner_brackets(text: &str) -> &str {
    let mut depth = 0usize;
    for (at, ch) in text.char_indices() {
        match ch {
            '[' => depth += 1,
            ']' if depth == 1 => return &text[1..at],
            ']' => depth -= 1,
            _ => {}
        }
    }
    ""
}

fn spark_cast(argument: &str) -> String {
    let argument = argument.trim_start_matches("distinct ");
    let argument = argument
        .strip_prefix("Some(")
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or(argument);
    if !argument.starts_with("cast(") {
        return "-".to_string();
    }
    let body = inner_parens(&argument[4..]);
    body.rsplit(" as ").next().unwrap_or("-").to_string()
}

fn is_agg(name: &str) -> bool {
    matches!(
        name,
        "kll_sketch_agg_bigint"
            | "kll_sketch_agg_float"
            | "kll_sketch_agg_double"
            | "kll_merge_agg_bigint"
            | "kll_merge_agg_float"
            | "kll_merge_agg_double"
            | "approx_top_k"
            | "approx_top_k_accumulate"
            | "approx_top_k_combine"
    )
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
        let Some(max_args) = family_arity(name) else {
            continue;
        };
        let mut arguments = split_top(inner_parens(&rest[open..]));
        if is_agg(name) && arguments.len() >= 2 {
            let tail = &arguments[arguments.len() - 2..];
            if tail[0] == "0" && tail[1] == "0" {
                arguments.truncate(arguments.len() - 2);
            }
        }
        if (name.starts_with("kll_sketch_agg_") || name.starts_with("kll_merge_agg_"))
            && arguments.last().is_some_and(|arg| arg == "None")
        {
            arguments.pop();
        }
        if name == "approx_top_k_combine" && arguments.len() == 2 && arguments[1] == "-1" {
            arguments.pop();
        }
        let casts: Vec<String> = arguments
            .iter()
            .take(max_args)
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
    let analyzed = analyzed.split("; ansi off:").next().unwrap_or(analyzed);
    let Some(open) = analyzed.find('[') else {
        return found;
    };
    for item in split_top(inner_brackets(&analyzed[open..])) {
        if item.contains(" OVER (") {
            continue;
        }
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
        let expr = cut.map_or(item.as_str(), |pos| &item[..pos]);
        text_calls(expr, &mut found);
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

fn checked(all: &[(Cell, String)], keep: impl Fn(&Cell) -> bool, expected: usize) {
    let (count, wrong) = wrong(all, keep);
    assert_eq!(count, expected);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn every_sk2_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged(true);
    let (count, wrong) = wrong(&all, |_| true);
    assert!(wrong.is_empty(), "{wrong:#?}");
    let bound = all.iter().filter(|(_, f)| f.starts_with("bound;")).count();
    let refused = all.iter().filter(|(_, f)| f.starts_with("error;")).count();
    let fallen = all
        .iter()
        .filter(|(_, f)| f.starts_with("not yet:"))
        .count();
    assert_eq!((count, bound, refused, fallen), (264, 128, 54, 82));
}

#[test]
fn both_ansi_modes_agree_on_every_sk2_cell() {
    let on = judged(true);
    let off = judged(false);
    let diff: Vec<String> = on
        .iter()
        .zip(&off)
        .filter(|((_, a), (_, b))| a != b)
        .map(|((cell, a), (_, b))| format!("{}: ansi={a} legacy={b}", cell.id))
        .collect();
    assert!(diff.is_empty(), "{diff:#?}");
}

#[test]
fn every_bound_sk2_call_carries_sparks_argument_casts() {
    let lookup = every_function();
    let world = world();
    let mut compared = 0;
    let mut off = Vec::new();
    for cell in cells() {
        let Ok(statement) = bind_mode(&world, &cell.text, true, &lookup) else {
            continue;
        };
        let spark = by_name(&spark_calls(&cell));
        let found = by_name(&plan_calls(&statement));
        for (name, calls) in &spark {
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
    assert!(compared >= 120, "compared {compared}");
}

#[test]
fn kll_aggregates_return_non_nullable_binary_without_implicit_casts() {
    let all = judged(true);
    checked(
        &all,
        |c| c.group.starts_with("kll.agg_") || c.group.starts_with("kll.magg_"),
        69,
    );
}

#[test]
fn kll_aggregates_refuse_null_k_and_reject_out_of_range_or_non_constant_k() {
    let all = judged(true);
    checked(
        &all,
        |c| {
            matches!(
                c.group.as_str(),
                "kll.agg_bi.k8"
                    | "kll.agg_bi.k65535"
                    | "kll.agg_bi.k7"
                    | "kll.agg_bi.k65536"
                    | "kll.agg_bi.k0"
                    | "kll.agg_bi.k_neg"
                    | "kll.agg_bi.k_null"
                    | "kll.agg_bi.k_cast_null"
                    | "kll.agg_bi.k_fold"
                    | "kll.agg_bi.k_col"
                    | "kll.agg_fl.k7"
                    | "kll.agg_fl.k_col"
                    | "kll.agg_fl.k_null"
                    | "kll.agg_db.k65536"
                    | "kll.magg_bi.k7"
                    | "kll.magg_bi.k_col"
                    | "kll.magg_bi.k_null"
            )
        },
        17,
    );
}

#[test]
fn kll_scalars_propagate_nullability_and_apply_implicit_casts() {
    let all = judged(true);
    checked(
        &all,
        |c| {
            c.group.starts_with("kll.getn_")
                || c.group.starts_with("kll.tostr_")
                || c.group.starts_with("kll.merge_")
        },
        30,
    );
}

#[test]
fn kll_quantile_and_rank_refuse_non_foldable_inputs_with_sparks_parameters() {
    let all = judged(true);
    checked(
        &all,
        |c| c.group.starts_with("kll.q_") || c.group.starts_with("kll.r_"),
        49,
    );
}

#[test]
fn approx_top_k_family_returns_exact_struct_and_array_schemas_with_defaults() {
    let all = judged(true);
    checked(
        &all,
        |c| {
            c.group.starts_with("topk.")
                || c.group.starts_with("topka.")
                || c.group.starts_with("topkc.")
                || c.group.starts_with("topke.")
        },
        95,
    );
}

#[test]
fn aggregate_clauses_bind_and_filter_and_wrong_arity_fall_back_by_name() {
    let all = judged(true);
    checked(
        &all,
        |c| {
            c.group.starts_with("arity.")
                || c.group.starts_with("clause.")
                || c.group.starts_with("nested.")
        },
        21,
    );
}

#[test]
fn approx_top_k_output_inner_nullabilities_match_spark() {
    let lookup = every_function();
    let world = world();
    let expected_array = DataType::array(
        DataType::Struct(vec![
            column("item", DataType::Integer, true),
            column("count", DataType::Long, false),
        ]),
        false,
    );
    let expected_state = state_struct(
        DataType::Binary,
        DataType::Integer,
        DataType::Integer,
        DataType::string(),
    );
    for (sql, expected) in [
        ("SELECT approx_top_k(i) FROM t", &expected_array),
        (
            "SELECT approx_top_k_estimate(st_ok) FROM t",
            &expected_array,
        ),
        ("SELECT approx_top_k_accumulate(i) FROM t", &expected_state),
        ("SELECT approx_top_k_combine(st_ok) FROM t", &expected_state),
    ] {
        let stmt = bind_mode(&world, sql, true, &lookup).unwrap();
        let out = &stmt.output()[0].column;
        assert_eq!(out.data_type, expected, "{sql}");
        assert!(!out.nullable, "{sql}");
    }
}

#[test]
fn sk2_cells_name_each_group_once() {
    let all = cells();
    let groups: BTreeSet<&str> = all.iter().map(|cell| cell.group.as_str()).collect();
    assert_eq!(groups.len(), all.len());
}
