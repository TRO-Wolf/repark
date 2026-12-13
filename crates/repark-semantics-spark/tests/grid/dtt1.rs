use std::collections::{BTreeMap, BTreeSet};

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_function_api::{
    Argument, FunctionLookup, Mode, Output, Setting, TimestampKind, Written,
};
use repark_plan_logical::{Expr, Plan, Statement, validate};
use repark_semantics_spark::{Spark, SparkCoercion};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{Collation, DataType, DayTimeField, Field, Scalar, Schema};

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
    time_enabled: bool,
    ts_ntz: bool,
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
    let text = std::fs::read_to_string(fixture("dtt1.rows.tsv")).unwrap();
    text.lines()
        .map(|line| {
            let [id, sql, _, names, types, wanted, group, measured] =
                line.split('\t').collect::<Vec<_>>()[..]
            else {
                panic!("{line}");
            };
            let (time_enabled, measured) = if let Some(rest) = measured.strip_prefix("time=true; ")
            {
                (true, rest)
            } else if let Some(rest) = measured.strip_prefix("time=false; ") {
                (false, rest)
            } else {
                panic!("missing time setting in {line}");
            };
            let (ts_ntz, rest) = match measured.strip_prefix("tsType=TIMESTAMP_NTZ; ") {
                Some(stripped) => (true, stripped),
                None => (false, measured),
            };
            let head = rest.split("; analyzed: ").next().unwrap_or(rest);
            let (on_part, off_part) = head.split_once("; ansi off: ").unwrap_or((head, "same"));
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
                time_enabled,
                ts_ntz,
                spark_on,
                spark_off,
            }
        })
        .collect()
}

fn col(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable)
}

fn src_fields() -> Vec<Field> {
    let lcase = DataType::String(Collation::from_name("UTF8_LCASE").unwrap());
    let iv_ds = DataType::day_time(DayTimeField::Day, DayTimeField::Second).unwrap();
    vec![
        col("dt_nn", DataType::Date, false),
        col("dt", DataType::Date, true),
        col("ts_nn", DataType::Timestamp, false),
        col("ts", DataType::Timestamp, true),
        col("ntz_nn", DataType::TimestampNtz, false),
        col("ntz", DataType::TimestampNtz, true),
        col("tm0_nn", DataType::time(0).unwrap(), false),
        col("tm1_nn", DataType::time(1).unwrap(), false),
        col("tm2_nn", DataType::time(2).unwrap(), false),
        col("tm3_nn", DataType::time(3).unwrap(), false),
        col("tm4_nn", DataType::time(4).unwrap(), false),
        col("tm5_nn", DataType::time(5).unwrap(), false),
        col("tm6_nn", DataType::time(6).unwrap(), false),
        col("tm6", DataType::time(6).unwrap(), true),
        col("s_nn", DataType::string(), false),
        col("s", DataType::string(), true),
        col("tz_nn", DataType::string(), false),
        col("tz", DataType::string(), true),
        col("s_lc_nn", lcase.clone(), false),
        col("s_lc", lcase, true),
        col("i_nn", DataType::Integer, false),
        col("l_nn", DataType::Long, false),
        col("db_nn", DataType::Double, false),
        col("bo_nn", DataType::Boolean, false),
        col("bn_nn", DataType::Binary, false),
        col("iv_ds", iv_ds, false),
    ]
}

fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let mut described = TableDescription::new(
        RelationName::named("ice", &["ns"], "src"),
        "uuid-src",
        Schema::new(src_fields()),
    );
    described.metadata = Schema::new(iceberg_metadata());
    catalog.table(described, 0).unwrap();
    crate::dtx1::add_time_relations(&mut catalog);
    World {
        catalog,
        context: Context::spark(&["ice"]).using("ice", &["ns"]),
    }
}

fn bind_with(
    world: &World,
    text: &str,
    ansi: bool,
    time_enabled: bool,
    ts_ntz: bool,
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
    settings
        .set(
            "spark.sql.timeType.enabled",
            if time_enabled { "true" } else { "false" },
        )
        .unwrap();
    if ts_ntz {
        settings
            .set("spark.sql.timestampType", "TIMESTAMP_NTZ")
            .unwrap();
    }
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

fn flag(nullable: bool) -> char {
    if nullable { 'Y' } else { 'N' }
}

fn shown(statement: &Statement) -> String {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|c| c.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|c| c.column.data_type.simple_string())
        .collect();
    let flags: String = output.iter().map(|c| flag(c.column.nullable)).collect();
    format!("bound;{flags};{};{}", types.join("|"), names.join("|"))
}

fn refused(condition: &str, pairs: &[(String, String)]) -> String {
    let values: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("error;{condition};{}", values.join(";"))
}

fn format_error(error: &Error) -> String {
    let sorted: BTreeMap<String, String> = error
        .parameters()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let pairs: Vec<(String, String)> = sorted.into_iter().collect();
    refused(error.condition().name(), &pairs)
}

fn expected_for(wanted: &str, spark: &SparkOutcome) -> String {
    match wanted {
        "spark" => match spark {
            SparkOutcome::Bound {
                nullable,
                types,
                names,
            } => format!("bound;{nullable};{types};{names}"),
            SparkOutcome::Error {
                condition,
                parameters,
            } => refused(condition, parameters),
        },
        "error" => match spark {
            SparkOutcome::Error {
                condition,
                parameters,
            } => refused(condition, parameters),
            SparkOutcome::Bound {
                nullable,
                types,
                names,
            } => format!("bound;{nullable};{types};{names}"),
        },
        other => other.to_string(),
    }
}

fn outcome(cell: &Cell, ansi: bool, world: &World, lookup: &MemoryFunctions) -> String {
    match bind_with(
        world,
        &cell.text,
        ansi,
        cell.time_enabled,
        cell.ts_ntz,
        lookup,
    ) {
        Ok(statement) => shown(&statement),
        Err(error) if is_not_yet(&error) => format!(
            "not yet: {}",
            error.parameter("construct").unwrap_or_default()
        ),
        Err(error) => format_error(&error),
    }
}

fn judged() -> Vec<(Cell, bool, String)> {
    let lookup = every_function();
    let world = world();
    let mut results = Vec::new();
    for cell in cells() {
        for ansi in [true, false] {
            let found = outcome(&cell, ansi, &world, &lookup);
            results.push((cell.clone(), ansi, found));
        }
    }
    results
}

fn bind_decl(
    lookup: &MemoryFunctions,
    name: &str,
    arguments: &[Argument],
    ansi: bool,
    ts_kind: TimestampKind,
) -> (DataType, bool) {
    let written = vec![Written::Positional; arguments.len()];
    let resolved = lookup.resolve(name, &written).unwrap();
    let mode = Mode::new(vec![Setting::Ansi(ansi), Setting::TimestampType(ts_kind)]).unwrap();
    let bound = resolved
        .declaration
        .bind(arguments, &mode, &SparkCoercion::default())
        .unwrap_or_else(|r| panic!("{name}({arguments:?}) ansi={ansi} ts={ts_kind:?}: {r:?}"));
    match bound.output() {
        Output::Value {
            data_type,
            nullable,
        } => (data_type.clone(), *nullable),
        Output::Columns(_) => panic!("{name}: unexpected columns output"),
    }
}

fn first_call(statement: &Statement) -> &repark_plan_logical::Call {
    let Statement::Query(query) = statement else {
        panic!("not a query");
    };
    let mut plans: Vec<&Plan> = vec![&query.input];
    while let Some(plan) = plans.pop() {
        plans.extend(plan.inputs());
        let mut exprs = plan.expressions();
        while let Some(expr) = exprs.pop() {
            if let Expr::Call(call) = expr {
                return call;
            }
            exprs.extend(expr.children());
        }
    }
    panic!("no call in statement");
}

#[test]
fn every_dtt1_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged();
    let mut off = Vec::new();
    for (cell, ansi, found) in &all {
        let want = if *ansi {
            expected_for(&cell.wanted_on, &cell.spark_on)
        } else {
            expected_for(&cell.wanted_off, &cell.spark_off)
        };
        if found != &want {
            off.push(format!(
                "{} ansi={ansi} {}: got [{found}] want [{want}]",
                cell.id, cell.text
            ));
        }
    }
    assert!(off.is_empty(), "{} off:\n{}", off.len(), off.join("\n"));
    let bound = all
        .iter()
        .filter(|(_, _, f)| f.starts_with("bound;"))
        .count();
    let refused = all
        .iter()
        .filter(|(_, _, f)| f.starts_with("error;"))
        .count();
    let not_yet = all
        .iter()
        .filter(|(_, _, f)| f.starts_with("not yet:"))
        .count();
    assert_eq!((all.len(), bound, refused, not_yet), (1762, 446, 814, 502));
}

#[test]
fn no_dtt1_cell_binds_where_spark_refuses() {
    let all = judged();
    let mut bad = Vec::new();
    for (cell, ansi, found) in &all {
        let spark = if *ansi {
            &cell.spark_on
        } else {
            &cell.spark_off
        };
        if matches!(spark, SparkOutcome::Error { .. }) && found.starts_with("bound;") {
            bad.push(format!(
                "{} ansi={ansi} {}: bound [{found}]",
                cell.id, cell.text
            ));
        }
    }
    assert!(
        bad.is_empty(),
        "bound where Spark refuses:\n{}",
        bad.join("\n")
    );
}

#[test]
fn no_accepted_two_or_three_argument_call_falls_back() {
    let all = judged();
    let mut fallen = Vec::new();
    for (cell, ansi, found) in &all {
        let wanted = if *ansi {
            &cell.wanted_on
        } else {
            &cell.wanted_off
        };
        if wanted == "spark" && !found.starts_with("bound;") {
            fallen.push(format!(
                "{} ansi={ansi} {}: got [{found}]",
                cell.id, cell.text
            ));
        }
    }
    assert!(
        fallen.is_empty(),
        "accepted call did not bind:\n{}",
        fallen.join("\n")
    );
}

#[test]
fn date_and_time_forms_return_sparks_type_under_both_timestamp_type_settings() {
    let lookup = every_function();
    let date_col = Argument::column(DataType::Date, false);
    let time_col = Argument::column(DataType::time(6).unwrap(), false);
    let zone_col = Argument::column(DataType::string(), false);
    let int_col = Argument::column(DataType::Integer, false);

    for ts_kind in [TimestampKind::Ltz, TimestampKind::Ntz] {
        for ansi in [true, false] {
            for name in [
                "make_timestamp",
                "try_make_timestamp",
                "make_timestamp_ltz",
                "try_make_timestamp_ltz",
            ] {
                assert_eq!(
                    bind_decl(
                        &lookup,
                        name,
                        &[date_col.clone(), time_col.clone()],
                        ansi,
                        ts_kind
                    ),
                    (DataType::Timestamp, false),
                    "{name}(date, time) ansi={ansi} ts={ts_kind:?}"
                );
                assert_eq!(
                    bind_decl(
                        &lookup,
                        name,
                        &[date_col.clone(), time_col.clone(), zone_col.clone()],
                        ansi,
                        ts_kind
                    ),
                    (DataType::Timestamp, false),
                    "{name}(date, time, tz) ansi={ansi} ts={ts_kind:?}"
                );
            }
            for name in ["make_timestamp_ntz", "try_make_timestamp_ntz"] {
                assert_eq!(
                    bind_decl(
                        &lookup,
                        name,
                        &[date_col.clone(), time_col.clone()],
                        ansi,
                        ts_kind
                    ),
                    (DataType::TimestampNtz, true),
                    "{name}(date, time) ansi={ansi} ts={ts_kind:?}"
                );
            }
            let expected_six = match ts_kind {
                TimestampKind::Ltz => DataType::Timestamp,
                TimestampKind::Ntz => DataType::TimestampNtz,
            };
            let six = vec![int_col.clone(); 6];
            assert_eq!(
                bind_decl(&lookup, "make_timestamp", &six, ansi, ts_kind),
                (expected_six.clone(), !ansi),
                "make_timestamp(6 ints) ansi={ansi} ts={ts_kind:?}"
            );
            assert_eq!(
                bind_decl(&lookup, "try_make_timestamp", &six, ansi, ts_kind),
                (expected_six, true),
                "try_make_timestamp(6 ints) ansi={ansi} ts={ts_kind:?}"
            );
        }
    }
}

#[test]
fn nullability_matches_spark_for_all_six_functions_in_both_ansi_modes() {
    let lookup = every_function();
    let world = world();
    let cases = [
        ("SELECT make_timestamp(dt_nn, tm6_nn) FROM src", false),
        ("SELECT make_timestamp(dt, tm6_nn) FROM src", true),
        ("SELECT make_timestamp(dt_nn, tm6) FROM src", true),
        (
            "SELECT make_timestamp(dt_nn, tm6_nn, 'UTC') FROM src",
            false,
        ),
        (
            "SELECT make_timestamp(dt_nn, tm6_nn, tz_nn) FROM src",
            false,
        ),
        ("SELECT make_timestamp(dt_nn, tm6_nn, tz) FROM src", true),
        ("SELECT make_timestamp(dt_nn, tm6_nn, NULL) FROM src", true),
        ("SELECT try_make_timestamp(dt_nn, tm6_nn) FROM src", false),
        (
            "SELECT try_make_timestamp(dt_nn, tm6_nn, 'UTC') FROM src",
            false,
        ),
        ("SELECT try_make_timestamp(dt, tm6_nn) FROM src", true),
        ("SELECT make_timestamp_ltz(dt_nn, tm6_nn) FROM src", false),
        (
            "SELECT make_timestamp_ltz(dt_nn, tm6_nn, tz_nn) FROM src",
            false,
        ),
        (
            "SELECT try_make_timestamp_ltz(dt_nn, tm6_nn) FROM src",
            false,
        ),
        (
            "SELECT try_make_timestamp_ltz(dt_nn, tm6_nn, 'UTC') FROM src",
            false,
        ),
        ("SELECT make_timestamp_ntz(dt_nn, tm6_nn) FROM src", true),
        (
            "SELECT try_make_timestamp_ntz(dt_nn, tm6_nn) FROM src",
            true,
        ),
    ];
    for (sql, want_nullable) in cases {
        for ansi in [true, false] {
            let bound = bind_with(&world, sql, ansi, true, false, &lookup).unwrap();
            assert_eq!(
                bound.output()[0].column.nullable,
                want_nullable,
                "{sql} ansi={ansi}"
            );
        }
    }
}

#[test]
fn output_names_match_spark_on_two_three_and_six_seven_arguments() {
    let lookup = every_function();
    let world = world();
    let cases = [
        (
            "SELECT make_timestamp(dt_nn, tm6_nn) FROM src",
            "make_timestamp(dt_nn, tm6_nn)",
        ),
        (
            "SELECT try_make_timestamp(dt_nn, tm6_nn) FROM src",
            "try_make_timestamp(dt_nn, tm6_nn)",
        ),
        (
            "SELECT make_timestamp_ltz(dt_nn, tm6_nn) FROM src",
            "make_timestamp(dt_nn, tm6_nn)",
        ),
        (
            "SELECT make_timestamp_ltz(dt_nn, tm6_nn, 'UTC') FROM src",
            "make_timestamp(dt_nn, tm6_nn, UTC)",
        ),
        (
            "SELECT try_make_timestamp_ltz(dt_nn, tm6_nn) FROM src",
            "make_timestamp(dt_nn, tm6_nn)",
        ),
        (
            "SELECT try_make_timestamp_ltz(dt_nn, tm6_nn, 'UTC') FROM src",
            "make_timestamp(dt_nn, tm6_nn, UTC)",
        ),
        (
            "SELECT make_timestamp_ntz(dt_nn, tm6_nn) FROM src",
            "make_timestamp_ntz(dt_nn, tm6_nn)",
        ),
        (
            "SELECT try_make_timestamp_ntz(dt_nn, tm6_nn) FROM src",
            "try_make_timestamp_ntz(make_timestamp_ntz(dt_nn, tm6_nn))",
        ),
        (
            "SELECT make_timestamp_ltz(2024, 1, 15, 10, 20, 30)",
            "make_timestamp_ltz(2024, 1, 15, 10, 20, 30)",
        ),
        (
            "SELECT try_make_timestamp_ltz(2024, 1, 15, 10, 20, 30)",
            "try_make_timestamp_ltz(2024, 1, 15, 10, 20, 30)",
        ),
        (
            "SELECT try_make_timestamp_ntz(2024, 1, 15, 10, 20, 30)",
            "try_make_timestamp_ntz(2024, 1, 15, 10, 20, 30)",
        ),
    ];
    for (sql, expected) in cases {
        for ansi in [true, false] {
            let bound = bind_with(&world, sql, ansi, true, false, &lookup).unwrap();
            assert_eq!(bound.output()[0].name, expected, "{sql} ansi={ansi}");
        }
    }
}

#[test]
fn invalid_argument_types_refuse_with_sparks_sql_expr_and_parameters() {
    let lookup = every_function();
    let world = world();
    let cases = [
        (
            "SELECT make_timestamp(ts_nn, tm6_nn) FROM src",
            "first",
            "\"DATE\"",
            "\"TIMESTAMP\"",
            "\"make_timestamp(ts_nn, tm6_nn)\"",
        ),
        (
            "SELECT try_make_timestamp(ntz_nn, tm6_nn, 'UTC') FROM src",
            "first",
            "\"DATE\"",
            "\"TIMESTAMP_NTZ\"",
            "\"make_timestamp(ntz_nn, tm6_nn, UTC)\"",
        ),
        (
            "SELECT make_timestamp_ltz(s_nn, tm6_nn) FROM src",
            "first",
            "\"DATE\"",
            "\"STRING\"",
            "\"make_timestamp(s_nn, tm6_nn)\"",
        ),
        (
            "SELECT try_make_timestamp_ltz(dt_nn, s_nn) FROM src",
            "second",
            "\"TIME\"",
            "\"STRING\"",
            "\"make_timestamp(dt_nn, s_nn)\"",
        ),
        (
            "SELECT make_timestamp(dt_nn, tm6_nn, i_nn) FROM src",
            "third",
            "\"STRING\"",
            "\"INT\"",
            "\"make_timestamp(dt_nn, tm6_nn, i_nn)\"",
        ),
        (
            "SELECT make_timestamp_ntz(dt_nn, ntz_nn) FROM src",
            "second",
            "\"TIME\"",
            "\"TIMESTAMP_NTZ\"",
            "\"make_timestamp_ntz(dt_nn, ntz_nn)\"",
        ),
        (
            "SELECT try_make_timestamp_ntz(s_nn, tm6_nn) FROM src",
            "first",
            "\"DATE\"",
            "\"STRING\"",
            "\"make_timestamp_ntz(s_nn, tm6_nn)\"",
        ),
        (
            "SELECT make_timestamp_ltz(dt_nn, 1, 1, 1, 1, 1) FROM src",
            "first",
            "\"INT\"",
            "\"DATE\"",
            "\"make_timestamp_ltz(dt_nn, 1, 1, 1, 1, 1)\"",
        ),
        (
            "SELECT try_make_timestamp_ntz(dt_nn, 1, 1, 1, 1, 1) FROM src",
            "first",
            "\"INT\"",
            "\"DATE\"",
            "\"try_make_timestamp_ntz(dt_nn, 1, 1, 1, 1, 1)\"",
        ),
    ];
    for (sql, param_index, required, input_type, sql_expr) in cases {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, true, false, &lookup).unwrap_err();
            assert_eq!(
                err.condition().name(),
                "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
                "{sql} ansi={ansi}"
            );
            assert_eq!(err.parameter("paramIndex"), Some(param_index), "{sql}");
            assert_eq!(err.parameter("requiredType"), Some(required), "{sql}");
            assert_eq!(err.parameter("inputType"), Some(input_type), "{sql}");
            assert_eq!(err.parameter("sqlExpr"), Some(sql_expr), "{sql}");
        }
    }
}

#[test]
fn time_of_every_precision_and_untyped_nulls_convert_as_spark_does() {
    let lookup = every_function();
    let world = world();
    for p in 0..=6 {
        let sql = format!("SELECT make_timestamp(dt_nn, tm{p}_nn) FROM src");
        let bound = bind_with(&world, &sql, true, true, false, &lookup).unwrap();
        let call = first_call(&bound);
        assert!(
            call.arguments.iter().all(|a| !matches!(a, Expr::Cast(_))),
            "{sql}: unexpected cast in {:?}",
            call.arguments
        );
    }
    let nulls = bind_with(
        &world,
        "SELECT make_timestamp(NULL, NULL, NULL) FROM src",
        true,
        true,
        false,
        &lookup,
    )
    .unwrap();
    let call = first_call(&nulls);
    assert_eq!(
        call.arguments,
        vec![
            Expr::Literal(Scalar::Null(DataType::Date)),
            Expr::Literal(Scalar::Null(DataType::time(6).unwrap())),
            Expr::Literal(Scalar::Null(DataType::string())),
        ]
    );
}

#[test]
fn wrong_argument_counts_and_ntz_with_timezone_fall_back_by_argument_count() {
    let lookup = every_function();
    let world = world();
    let cases = [
        (
            "SELECT make_timestamp_ntz(dt_nn, tm6_nn, 'UTC') FROM src",
            "make_timestamp_ntz",
            3,
        ),
        (
            "SELECT try_make_timestamp_ntz(dt_nn, tm6_nn, 'UTC') FROM src",
            "try_make_timestamp_ntz",
            3,
        ),
        ("SELECT make_timestamp(dt_nn) FROM src", "make_timestamp", 1),
        (
            "SELECT try_make_timestamp(dt_nn) FROM src",
            "try_make_timestamp",
            1,
        ),
        ("SELECT make_timestamp() FROM src", "make_timestamp", 0),
        (
            "SELECT make_timestamp(dt_nn, tm6_nn, 'UTC', 1) FROM src",
            "make_timestamp",
            4,
        ),
    ];
    for (sql, fn_name, count) in cases {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, true, false, &lookup).unwrap_err();
            assert!(is_not_yet(&err), "{sql} ansi={ansi}: {}", err.message());
            assert_eq!(
                err.parameter("construct"),
                Some(
                    format!(
                        "the function {fn_name} with an argument count of {count}, which it does not take"
                    )
                    .as_str()
                ),
                "{sql}"
            );
        }
    }
}

#[test]
fn a_time_cast_or_call_over_a_column_yields_to_an_unresolved_clause_column() {
    let lookup = every_function();
    let world = world();
    let yields = [
        "SELECT hour(CAST(s AS TIME)) FROM t2 WHERE nope = 1",
        "SELECT concat(CASE WHEN i = 1 THEN CAST('13:45:30' AS TIME) END, 'x') FROM t2 WHERE nope = 1",
        "SELECT CAST(s AS TIME) + INTERVAL '1' HOUR FROM t2 WHERE nope = 1",
        "SELECT CAST(s AS TIME) = CAST('13:45:30' AS TIME) FROM t2 WHERE nope = 1",
        "SELECT concat(s, CAST('13:45:30' AS TIME)) FROM t2 WHERE nope = 1",
        "SELECT make_time(i, 0, 0) FROM t2 WHERE nope = 1",
        "SELECT CAST('13:45:30' AS TIME) IS NULL FROM t2 WHERE nope = 1",
        "SELECT hour(CAST(a.s AS TIME)) FROM t2 a JOIN t2 b ON a.nope = b.i",
        "SELECT i FROM t2 WHERE nope = 1 ORDER BY i, CAST('13:45:30' AS TIME)",
    ];
    let wins = [
        "SELECT hour(CAST('13:45:30' AS TIME)) FROM t2 WHERE nope = 1",
        "SELECT CAST('13:45:30' AS TIME) + INTERVAL '1' HOUR FROM t2 WHERE nope = 1",
        "SELECT CAST('13:45:30' AS TIME) = CAST(s AS TIME) FROM t2 WHERE nope = 1",
        "SELECT CAST('13:45:30' AS TIME), hour(CAST('13:45:30' AS TIME)) FROM t2 WHERE nope = 1",
        "SELECT i FROM t2 WHERE nope = 1 ORDER BY CAST('13:45:30' AS TIME)",
    ];
    let groups = [
        (&yields[..], "UNRESOLVED_COLUMN.WITH_SUGGESTION"),
        (&wins[..], "UNSUPPORTED_TIME_TYPE"),
    ];
    for (texts, want) in groups {
        for text in texts {
            for ansi in [true, false] {
                let error = bind_with(&world, text, ansi, false, false, &lookup).unwrap_err();
                assert_eq!(error.condition().name(), want, "{text} ansi={ansi}");
            }
        }
    }
}

#[test]
fn the_cells_name_each_group_once_and_cover_twenty_corpus_statements() {
    let all = cells();
    let groups: BTreeSet<&str> = all.iter().map(|cell| cell.group.as_str()).collect();
    assert_eq!(groups.len(), all.len());
    let corpus = all
        .iter()
        .filter(|cell| cell.group.starts_with("corpus."))
        .count();
    assert_eq!(corpus, 20);
}
