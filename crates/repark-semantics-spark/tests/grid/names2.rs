use std::collections::BTreeSet;

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{
    Capabilities, Capability, Context, Relation, RelationName, RowIdentifier, RowMode,
    TableDescription, ViewDescription, ViewKind,
};
use repark_error::Error;
use repark_plan_logical::{Statement, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, DayTimeField, DecimalType, Field, Schema};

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
    let text = std::fs::read_to_string(fixture("names2.rows.tsv")).unwrap();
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
                text: sql.replace("\\n", "\n").replace("\\t", "\t"),
                wanted_on: wanted_on.to_string(),
                wanted_off: wanted_off.to_string(),
                group: group.to_string(),
                time_enabled,
                spark_on,
                spark_off,
            }
        })
        .collect()
}

fn col(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable)
}

fn tables() -> Vec<(&'static str, Vec<Field>)> {
    let decimal = DataType::Decimal(DecimalType::new(10, 2).unwrap());
    let time6 = DataType::time(6).unwrap();
    let hour = DataType::day_time(DayTimeField::Hour, DayTimeField::Hour).unwrap();
    vec![
        (
            "t",
            vec![
                col("i", DataType::Integer, false),
                col("db", DataType::Double, false),
                col("fl", DataType::Float, false),
                col("dc", decimal, false),
                col("u", DataType::string(), false),
                col("s", DataType::string(), false),
                col("dt", DataType::Date, false),
                col("ts", DataType::Timestamp, false),
                col("ntz", DataType::TimestampNtz, false),
                col("tm", time6.clone(), false),
                col("tm6", time6.clone(), false),
                col("iv", hour, false),
                col("bo", DataType::Boolean, false),
                col("ni", DataType::Integer, true),
            ],
        ),
        (
            "timediff_view",
            vec![
                col("unit", DataType::string(), false),
                col("time_start", time6.clone(), false),
                col("time_end", time6.clone(), false),
            ],
        ),
        (
            "trunc_time_view",
            vec![
                col("unit", DataType::string(), false),
                col("time_val", time6.clone(), false),
            ],
        ),
        (
            "test_agg",
            vec![
                col("k", DataType::Integer, false),
                col("v", DataType::Boolean, false),
            ],
        ),
        (
            "data",
            vec![
                col("a", DataType::Integer, false),
                col("b", DataType::Integer, false),
            ],
        ),
        (
            "v1",
            vec![
                col("col1", DataType::Integer, false),
                col("col2", DataType::Integer, false),
            ],
        ),
        (
            "v2",
            vec![
                col("col1", DataType::Integer, false),
                col("col2", DataType::Integer, false),
            ],
        ),
    ]
}

fn time_tables() -> Vec<(&'static str, Vec<Field>)> {
    let time6 = DataType::time(6).unwrap();
    vec![
        (
            "pt_time",
            vec![
                col("id", DataType::Integer, true),
                col("tm", time6.clone(), true),
                col("tm3", DataType::time(3).unwrap(), true),
                col("s", DataType::string(), true),
            ],
        ),
        (
            "pt_arr_time",
            vec![
                col("id", DataType::Integer, true),
                col("ta", DataType::array(time6.clone(), true), true),
            ],
        ),
        (
            "pt_map_time",
            vec![
                col("id", DataType::Integer, true),
                col(
                    "mp",
                    DataType::map(DataType::Integer, time6.clone(), true),
                    true,
                ),
            ],
        ),
        (
            "pt_struct_time",
            vec![
                col("id", DataType::Integer, true),
                col("st", DataType::Struct(vec![col("t", time6, true)]), true),
            ],
        ),
        (
            "pt_plain",
            vec![
                col("id", DataType::Integer, true),
                col("s", DataType::string(), true),
            ],
        ),
    ]
}

fn time_call_views() -> Vec<(&'static str, &'static str, Vec<Field>)> {
    let time6 = DataType::time(6).unwrap();
    vec![
        (
            "v_ct",
            "SELECT current_time(), try_to_time(s), try_to_time(s, 'HH:mm:ss'), to_time(s), to_time(s, 'HH:mm:ss') FROM (SELECT '01:02:03' AS s)",
            vec![
                col("current_time(6)", time6.clone(), false),
                col("try_to_time(to_time(s))", time6.clone(), true),
                col("try_to_time(to_time(s, HH:mm:ss))", time6.clone(), true),
                col("to_time(s)", time6.clone(), true),
                col("to_time(s, HH:mm:ss)", time6.clone(), true),
            ],
        ),
        (
            "v_ct0",
            "SELECT current_time() FROM (SELECT '01:02:03' AS s)",
            vec![col("current_time(6)", time6, false)],
        ),
    ]
}

pub(super) fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    for (name, fields) in tables().into_iter().chain(time_tables()) {
        let mut described = TableDescription::new(
            RelationName::named("ice", &["ns"], name),
            &format!("uuid-{name}"),
            Schema::new(fields),
        );
        described.metadata = Schema::new(iceberg_metadata());
        if name.starts_with("pt_") {
            described.row_id = Some(RowIdentifier {
                columns: vec![0, 1],
            });
            described.capabilities = Capabilities::new([
                Capability::Read,
                Capability::Delete(RowMode::CopyOnWrite),
                Capability::Update(RowMode::CopyOnWrite),
                Capability::Merge(RowMode::CopyOnWrite),
            ])
            .unwrap();
        }
        catalog.table(described, 0).unwrap();
    }
    let time_view = ViewDescription::new(
        RelationName::session(&[], "v_time_call"),
        ViewKind::Temporary,
        "SELECT make_time(1, 2, 3) AS t1",
        ("ice", &["ns"]),
        Schema::new(vec![col("t1", DataType::time(6).unwrap(), true)]),
    );
    catalog.temporary(Relation::View(time_view)).unwrap();
    let tv = ViewDescription::new(
        RelationName::session(&[], "tv"),
        ViewKind::Temporary,
        "SELECT TIME'01:02:03' AS x, 1 AS i",
        ("ice", &["ns"]),
        Schema::new(vec![
            col("x", DataType::time(6).unwrap(), false),
            col("i", DataType::Integer, false),
        ]),
    );
    catalog.temporary(Relation::View(tv)).unwrap();
    let n_view = ViewDescription::new(
        RelationName::session(&[], "n"),
        ViewKind::Temporary,
        "SELECT 1 AS i, 1.5D AS d, '01:02:03' AS s, DATE'2020-01-01' AS dt, TIMESTAMP'2020-01-01 00:00:00' AS ts, true AS bo",
        ("ice", &["ns"]),
        Schema::new(vec![
            col("i", DataType::Integer, false),
            col("d", DataType::Double, false),
            col("s", DataType::string(), false),
            col("dt", DataType::Date, false),
            col("ts", DataType::Timestamp, false),
            col("bo", DataType::Boolean, false),
        ]),
    );
    catalog.temporary(Relation::View(n_view)).unwrap();
    for (name, text, columns) in time_call_views() {
        let view = ViewDescription::new(
            RelationName::session(&[], name),
            ViewKind::Temporary,
            text,
            ("ice", &["ns"]),
            Schema::new(columns),
        );
        catalog.temporary(Relation::View(view)).unwrap();
    }
    World {
        catalog,
        context: Context::spark(&["ice"]).using("ice", &["ns"]),
    }
}

pub(super) fn bind_with(
    world: &World,
    text: &str,
    ansi: bool,
    time_enabled: bool,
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
            let found = actual_outcome(&bind_with(
                &world,
                &cell.text,
                ansi,
                cell.time_enabled,
                &lookup,
            ));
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
                "{} [{}] (ansi {ansi}) {}: {found} where {}",
                cell.id,
                cell.group,
                cell.text,
                expected_outcome(cell, *ansi)
            )
        })
        .collect();
    (chosen.len(), mismatched)
}

fn assert_names(world: &World, lookup: &MemoryFunctions, cases: &[(&str, &[&str])]) {
    for (sql, expected) in cases {
        for ansi in [true, false] {
            let bound = bind_with(world, sql, ansi, true, lookup)
                .unwrap_or_else(|error| panic!("{sql} (ansi {ansi}): {}", error.message()));
            let names: Vec<&str> = bound.output().iter().map(|c| c.name).collect();
            assert_eq!(names, *expected, "{sql} (ansi {ansi})");
        }
    }
}

#[test]
fn every_names2_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged();
    let (count, mismatched) = wrong(&all, |_, _| true);
    assert!(
        mismatched.is_empty(),
        "{} wrong out of {count}:\n{}",
        mismatched.len(),
        mismatched.join("\n")
    );
    assert_eq!(count, 1912);
}

#[test]
fn names2_covers_at_least_thirty_verbatim_corpus_statements() {
    let corpus: BTreeSet<String> = cells()
        .into_iter()
        .filter(|cell| cell.group.contains(".corpus.") || cell.group.starts_with("agg."))
        .map(|cell| cell.group)
        .collect();
    assert!(corpus.len() >= 30, "only {} corpus cells", corpus.len());
}

#[test]
fn time_literals_name_as_spark_names_them() {
    let lookup = every_function();
    let world = world();
    assert_names(
        &world,
        &lookup,
        &[
            ("SELECT TIME'0:0:0'", &["TIME '00:00:00'"]),
            ("SELECT TIME'01:02:03 am'", &["TIME '01:02:03'"]),
            ("SELECT TIME'01:02:03 PM'", &["TIME '13:02:03'"]),
            ("SELECT TIME'12:00:00 AM'", &["TIME '00:00:00'"]),
            ("SELECT TIME'12:00:00 PM'", &["TIME '12:00:00'"]),
            ("SELECT TIME'23:59:59.99999'", &["TIME '23:59:59.99999'"]),
            ("SELECT TIME'12:34:56.100000'", &["TIME '12:34:56.1'"]),
            ("SELECT TIME'12:34:56.000000'", &["TIME '12:34:56'"]),
            (
                "SELECT TIME'12:34:56.123456789'",
                &["TIME '12:34:56.123456'"],
            ),
            ("SELECT TIME'00:00:00.000000001'", &["TIME '00:00:00'"]),
            ("SELECT TIME'12:30'", &["TIME '12:30:00'"]),
            ("SELECT TiMe '08:09:10'", &["TIME '08:09:10'"]),
        ],
    );
}

#[test]
fn small_decimal_literals_use_spark_scientific_text_past_exponent_minus_six() {
    let lookup = every_function();
    let world = world();
    assert_names(
        &world,
        &lookup,
        &[
            ("SELECT 0.000001", &["0.000001"]),
            ("SELECT -0.000001", &["-0.000001"]),
            ("SELECT 0.000000", &["0.000000"]),
            ("SELECT 0.0000001", &["1E-7"]),
            ("SELECT -0.0000001", &["-1E-7"]),
            ("SELECT 0.0000000", &["0E-7"]),
            ("SELECT -0.0000000", &["0E-7"]),
            ("SELECT 0.00000010", &["1.0E-7"]),
            ("SELECT 0.000000123", &["1.23E-7"]),
            ("SELECT -0.000000123", &["-1.23E-7"]),
            ("SELECT 1E-6BD", &["0.000001"]),
            ("SELECT 1E-7BD", &["1E-7"]),
            ("SELECT 0.00E-10BD", &["0E-12"]),
            (
                "select 90912830918230182310293801923652346786BD, 123.0E-28BD, 123.08BD",
                &[
                    "90912830918230182310293801923652346786",
                    "1.230E-26",
                    "123.08",
                ],
            ),
            (
                "select 12345678912345.123456789123 / 0.000000012345678",
                &["(12345678912345.123456789123 / 1.2345678E-8)"],
            ),
            ("SELECT i + 0.0000001 FROM t", &["(i + 1E-7)"]),
            ("SELECT abs(-0.000000123)", &["abs(-1.23E-7)"]),
            (
                "SELECT CAST(0.0000001 AS DOUBLE)",
                &["CAST(1E-7 AS DOUBLE)"],
            ),
            (
                "SELECT TRY_CAST(0.0000001 AS DECIMAL(10, 7))",
                &["TRY_CAST(1E-7 AS DECIMAL(10,7))"],
            ),
        ],
    );
}

#[test]
fn time_casts_and_calls_name_as_spark_names_them() {
    let lookup = every_function();
    let world = world();
    assert_names(
        &world,
        &lookup,
        &[
            (
                "SELECT CAST(TIME '00:01:52' AS smallint)",
                &["CAST(TIME '00:01:52' AS SMALLINT)"],
            ),
            (
                "SELECT TIME '23:59:59' :: int",
                &["CAST(TIME '23:59:59' AS INT)"],
            ),
            (
                "SELECT TRY_CAST(TIME '00:01:52' AS INT)",
                &["TRY_CAST(TIME '00:01:52' AS INT)"],
            ),
            (
                "SELECT CAST(time '23:59:59.999999' AS decimal(11, 6))",
                &["CAST(TIME '23:59:59.999999' AS DECIMAL(11,6))"],
            ),
            (
                "SELECT CAST(TIME '00:01:52' AS STRING)",
                &["CAST(TIME '00:01:52' AS STRING)"],
            ),
            (
                "SELECT time_diff('SECOND', time'00:00:00', time'12:34:56.123456')",
                &["time_diff(SECOND, TIME '00:00:00', TIME '12:34:56.123456')"],
            ),
            (
                "SELECT TIME_TRUNC('HOUR', TIME'12:34:56')",
                &["time_trunc(HOUR, TIME '12:34:56')"],
            ),
            (
                "SELECT TIME'12:30' - INTERVAL '12:29:59.000001' HOUR TO SECOND",
                &["TIME '12:30:00' - INTERVAL '12:29:59.000001' HOUR TO SECOND"],
            ),
            (
                "SELECT TIME'12:30:41' - TIME'10:00'",
                &["TIME '12:30:41' - TIME '10:00:00'"],
            ),
            ("SELECT TIME'08:30' + NULL", &["TIME '08:30:00' + NULL"]),
            ("SELECT NULL - TIME'10:32'", &["NULL - TIME '10:32:00'"]),
        ],
    );
}

#[test]
fn extract_prints_from_while_date_part_keeps_comma_and_datepart_keeps_from() {
    let lookup = every_function();
    let world = world();
    assert_names(
        &world,
        &lookup,
        &[
            (
                "SELECT extract(HOUR FROM TIME'00:59:00.987654')",
                &["extract(HOUR FROM TIME '00:59:00.987654')"],
            ),
            (
                "SELECT EXTRACT(minute FROM time'00:59:00.987654')",
                &["extract(minute FROM TIME '00:59:00.987654')"],
            ),
            (
                "SELECT Extract(Second From Time'00:59:00.987654')",
                &["extract(Second FROM TIME '00:59:00.987654')"],
            ),
            (
                "SELECT extract('HOUR', TIME'12:34:56')",
                &["extract(HOUR FROM TIME '12:34:56')"],
            ),
            (
                "SELECT EXTRACT('dow', dt) FROM t",
                &["extract(dow FROM dt)"],
            ),
            (
                "SELECT extract(YEAR FROM DATE'2020-01-01')",
                &["extract(YEAR FROM DATE '2020-01-01')"],
            ),
            (
                "SELECT date_part('HOUR', time'00:59:00.987654')",
                &["date_part(HOUR, TIME '00:59:00.987654')"],
            ),
            (
                "SELECT DATE_PART('year', DATE'2020-01-01')",
                &["date_part(year, DATE '2020-01-01')"],
            ),
            (
                "SELECT datepart('HOUR', time'00:59:00.987654')",
                &["datepart(HOUR FROM TIME '00:59:00.987654')"],
            ),
            (
                "SELECT datepart('year', DATE'2020-01-01')",
                &["datepart(year FROM DATE '2020-01-01')"],
            ),
        ],
    );
}

#[test]
fn error_parameters_print_time_and_small_decimal_expressions_as_spark_does() {
    let lookup = every_function();
    let world = world();
    let check = |sql: &str, ansi: bool, cond: &str, sql_expr: &str, input_sql: Option<&str>| {
        let err = bind_with(&world, sql, ansi, true, &lookup).unwrap_err();
        assert_eq!(err.condition().name(), cond, "{sql} (ansi {ansi})");
        assert_eq!(
            err.parameter("sqlExpr"),
            Some(sql_expr),
            "{sql} (ansi {ansi})"
        );
        if let Some(expected) = input_sql {
            assert_eq!(
                err.parameter("inputSql"),
                Some(expected),
                "{sql} (ansi {ansi})"
            );
        }
    };
    for ansi in [true, false] {
        check(
            "SELECT timestamp_millis(CAST(-0.0000005 AS DECIMAL(10, 7))) AS v",
            ansi,
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "\"timestamp_millis(CAST(-5E-7 AS DECIMAL(10,7)))\"",
            Some("\"CAST(-5E-7 AS DECIMAL(10,7))\""),
        );
        check(
            "SELECT timestamp_micros(CAST(0.0000001 AS DOUBLE)) AS v",
            ansi,
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "\"timestamp_micros(CAST(1E-7 AS DOUBLE))\"",
            Some("\"CAST(1E-7 AS DOUBLE)\""),
        );
        check(
            "SELECT timestamp_millis(TIME'12:34:56')",
            ansi,
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "\"timestamp_millis(TIME '12:34:56')\"",
            Some("\"TIME '12:34:56'\""),
        );
        check(
            "SELECT TIME'00:00:00.0101' + 1",
            ansi,
            "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
            "\"(TIME '00:00:00.0101' + 1)\"",
            None,
        );
        check(
            "SELECT TIME'12:30:41.123' - TIMESTAMP'2025-07-11 10:00:01'",
            ansi,
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "\"(TIME '12:30:41.123' - TIMESTAMP '2025-07-11 10:00:01')\"",
            Some("\"TIME '12:30:41.123'\""),
        );
        check(
            "SELECT CAST(TIME '00:01:52' AS DATE)",
            ansi,
            "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
            "\"CAST(TIME '00:01:52' AS DATE)\"",
            None,
        );
    }
    check(
        "SELECT CAST(0.0000001 AS DATE)",
        true,
        "DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION",
        "\"CAST(1E-7 AS DATE)\"",
        None,
    );
    check(
        "SELECT CAST(0.0000001 AS DATE)",
        false,
        "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
        "\"CAST(1E-7 AS DATE)\"",
        None,
    );
}

#[test]
fn implicit_time_casts_refuse_unsupported_time_type_when_time_disabled() {
    let lookup = every_function();
    let world = world();
    let refused = [
        "SELECT NULL = TIME'01:02:03'",
        "SELECT '01:02:03' = TIME'01:02:03'",
        "SELECT NULL <=> TIME'01:02:03'",
        "SELECT '01:02:03' < TIME'01:02:03'",
        "SELECT TIME'01:02:03' BETWEEN '01:00:00' AND '02:00:00'",
        "SELECT ARRAY(NULL) = ARRAY(TIME'01:02:03')",
        "SELECT CASE WHEN true THEN NULL ELSE TIME'01:02:03' END",
        "SELECT NULL UNION ALL SELECT TIME'01:02:03'",
    ];
    for sql in refused {
        for ansi in [true, false] {
            let err = bind_with(&world, sql, ansi, false, &lookup).unwrap_err();
            assert_eq!(
                err.condition().name(),
                "UNSUPPORTED_TIME_TYPE",
                "{sql} (ansi {ansi})"
            );
        }
    }
    for sql in [
        "SELECT CASE WHEN true THEN '01:02:03' ELSE TIME'01:02:03' END",
        "SELECT '01:02:03' UNION ALL SELECT TIME'01:02:03'",
    ] {
        let on = bind_with(&world, sql, true, false, &lookup).unwrap_err();
        assert_eq!(on.condition().name(), "UNSUPPORTED_TIME_TYPE", "{sql}");
        let off = bind_with(&world, sql, false, false, &lookup).unwrap();
        assert_eq!(off.output()[0].column.data_type.simple_string(), "string");
    }
    for ansi in [true, false] {
        let map_err = bind_with(
            &world,
            "SELECT map(TIME'01:02:03', 1)[NULL]",
            ansi,
            false,
            &lookup,
        )
        .unwrap_err();
        assert_eq!(map_err.condition().name(), "UNSUPPORTED_TIME_TYPE");
        let eq_err =
            bind_with(&world, "SELECT 1 = TIME'01:02:03'", ansi, false, &lookup).unwrap_err();
        assert_eq!(
            eq_err.condition().name(),
            "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES"
        );
        assert_eq!(
            eq_err.parameter("sqlExpr"),
            Some("\"(1 = TIME '01:02:03')\"")
        );
        let lit = bind_with(&world, "SELECT TIME'01:02:03'", ansi, false, &lookup).unwrap();
        assert_eq!(lit.output()[0].name, "TIME '01:02:03'");
        let same = bind_with(
            &world,
            "SELECT TIME'01:02:03' = TIME'01:02:03'",
            ansi,
            false,
            &lookup,
        )
        .unwrap();
        assert_eq!(same.output()[0].name, "(TIME '01:02:03' = TIME '01:02:03')");
    }
}

#[test]
fn unmodelled_shapes_still_fall_back_by_name() {
    use repark_analyzer::{OutputNames, Shape};
    use repark_semantics_spark::SparkOutputNames;
    use repark_types::{CalendarIntervalValue, Scalar};

    let output = SparkOutputNames;
    let shape = Shape::Literal(Scalar::CalendarInterval(CalendarIntervalValue {
        months: 1,
        days: 2,
        micros: 0,
    }));
    assert_eq!(output.name(&shape), None);
    assert_eq!(output.sql(&shape), None);
    let lookup = every_function();
    let world = world();
    let cases = [
        (
            "SELECT int(TIME '00:01:52')",
            "a cast by type name from a type without cells",
        ),
        (
            "SELECT TIMESTAMPADD(HOUR, 1, TIME'10:00:00')",
            "a TIME argument of TIMESTAMPADD or TIMESTAMPDIFF",
        ),
        (
            "SELECT count(*) FROM test_agg WHERE count(*) > 1L",
            "the output name of an expression in an error",
        ),
        (
            "SELECT make_timestamp(DATE'1970-01-01', TIME'00:00:00', 'UTC')",
            "a timestamp made from a DATE and a TIME, whose TIME arguments have no cells yet",
        ),
        (
            "select extract(H from time'23:59:00.987654')",
            "an extract field without cells",
        ),
    ];
    for (sql, construct) in cases {
        let err = bind_with(&world, sql, true, true, &lookup).unwrap_err();
        assert!(is_not_yet(&err), "{sql}: {}", err.message());
        assert_eq!(err.parameter("construct"), Some(construct), "{sql}");
    }
}

#[test]
fn time_calls_without_their_spelling_have_no_name() {
    use repark_analyzer::{OutputNames, Shape};
    use repark_function_api::FunctionId;
    use repark_semantics_spark::SparkOutputNames;

    let call = |name: &str, arguments: Vec<Shape>| Shape::Call {
        function: FunctionId::builtin(name).unwrap(),
        arguments,
        spelled: None,
    };
    let column = || Shape::Column("s".to_string());
    let unspelled = [
        call("current_time", Vec::new()),
        call("try_to_time", vec![column()]),
        call("try_to_time", vec![column(), column()]),
        Shape::Filtered {
            aggregate: Box::new(call("max", vec![call("current_time", Vec::new())])),
            condition: Box::new(column()),
        },
        call("hour", vec![call("try_to_time", vec![column()])]),
    ];
    for shape in &unspelled {
        assert_eq!(SparkOutputNames.name(shape), None);
        assert_eq!(SparkOutputNames.sql(shape), None);
    }
    assert_eq!(
        SparkOutputNames.name(&call("to_time", vec![column()])),
        Some("to_time(s)".to_string())
    );
    assert_eq!(
        SparkOutputNames.name(&call(
            "current_time",
            vec![Shape::Literal(repark_types::Scalar::Integer(3))]
        )),
        Some("current_time(3)".to_string())
    );
}
