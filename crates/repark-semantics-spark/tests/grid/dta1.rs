use std::collections::BTreeSet;

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{Context, RelationName, TableDescription};
use repark_error::Error;
use repark_plan_logical::{Statement, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{Collation, DataType, DayTimeField, DecimalType, Field, Schema, YearMonthField};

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
    let text = std::fs::read_to_string(fixture("dta1.rows.tsv")).unwrap();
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
            let head = measured.split("; analyzed: ").next().unwrap_or(measured);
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
                spark_on,
                spark_off,
            }
        })
        .collect()
}

fn col(name: &str, data_type: DataType, nullable: bool) -> Field {
    Field::new(name, data_type, nullable)
}

fn ym(start: YearMonthField, end: YearMonthField) -> DataType {
    DataType::year_month(start, end).unwrap()
}

fn dt(start: DayTimeField, end: DayTimeField) -> DataType {
    DataType::day_time(start, end).unwrap()
}

fn src_fields() -> Vec<Field> {
    let time0 = DataType::time(0).unwrap();
    let time3 = DataType::time(3).unwrap();
    let time6 = DataType::time(6).unwrap();
    let ym_all = ym(YearMonthField::Year, YearMonthField::Month);
    let ds_all = dt(DayTimeField::Day, DayTimeField::Second);
    let lcase = DataType::String(Collation::from_name("UTF8_LCASE").unwrap());
    let dec = DataType::Decimal(DecimalType::new(3, 2).unwrap());
    vec![
        col("dt_nn", DataType::Date, false),
        col("dt", DataType::Date, true),
        col("ts_nn", DataType::Timestamp, false),
        col("ts", DataType::Timestamp, true),
        col("ntz_nn", DataType::TimestampNtz, false),
        col("ntz", DataType::TimestampNtz, true),
        col("tm0_nn", time0, false),
        col("tm3_nn", time3, false),
        col("tm6_nn", time6.clone(), false),
        col("tm6", time6, true),
        col("ym_nn", ym_all.clone(), false),
        col("ym", ym_all, true),
        col(
            "iv_yr",
            ym(YearMonthField::Year, YearMonthField::Year),
            false,
        ),
        col(
            "iv_mo",
            ym(YearMonthField::Month, YearMonthField::Month),
            false,
        ),
        col("ds_nn", ds_all.clone(), false),
        col("ds", ds_all, true),
        col("iv_day", dt(DayTimeField::Day, DayTimeField::Day), false),
        col("iv_dh", dt(DayTimeField::Day, DayTimeField::Hour), false),
        col("iv_hr", dt(DayTimeField::Hour, DayTimeField::Hour), false),
        col(
            "iv_min",
            dt(DayTimeField::Minute, DayTimeField::Minute),
            false,
        ),
        col(
            "iv_sec",
            dt(DayTimeField::Second, DayTimeField::Second),
            false,
        ),
        col("cal_nn", DataType::CalendarInterval, false),
        col("by_nn", DataType::Byte, false),
        col("sh_nn", DataType::Short, false),
        col("i_nn", DataType::Integer, false),
        col("i", DataType::Integer, true),
        col("l_nn", DataType::Long, false),
        col("fl_nn", DataType::Float, false),
        col("db_nn", DataType::Double, false),
        col("dc_nn", dec, false),
        col("s_nn", DataType::string(), false),
        col("s_lc", lcase, false),
        col("bo_nn", DataType::Boolean, false),
        col("bn_nn", DataType::Binary, false),
        col("arr_nn", DataType::array(DataType::Integer, false), false),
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

fn actual_outcome(result: &Result<Statement, Error>) -> String {
    match result {
        Ok(statement) => {
            let output = statement.output();
            let names: Vec<&str> = output.iter().map(|c| c.name).collect();
            let types: Vec<String> = output
                .iter()
                .map(|c| c.column.data_type.simple_string())
                .collect();
            let flags: String = output.iter().map(|c| flag(c.column.nullable)).collect();
            format_bound(&flags, &types.join("|"), &names.join("|"))
        }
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

#[test]
fn every_dta1_cell_binds_refuses_or_falls_back_as_wanted() {
    let all = judged();
    let (count, mismatched) = wrong(&all, |_, _| true);
    assert!(
        mismatched.is_empty(),
        "{} wrong out of {count}:\n{}",
        mismatched.len(),
        mismatched.join("\n")
    );
    let bound = all
        .iter()
        .filter(|(_, _, f)| f.starts_with("bound;"))
        .count();
    let refused = all
        .iter()
        .filter(|(_, _, f)| f.starts_with("error;"))
        .count();
    let fallback = all
        .iter()
        .filter(|(_, _, f)| f.starts_with("not yet: "))
        .count();
    assert_eq!((count, bound, refused, fallback), (1302, 563, 595, 144));
}

#[test]
fn no_try_temporal_call_binds_where_spark_refuses() {
    let all = judged();
    let refused_by_spark = |cell: &Cell, ansi: bool| {
        matches!(
            if ansi {
                &cell.spark_on
            } else {
                &cell.spark_off
            },
            SparkOutcome::Error { .. }
        )
    };
    let bound_wrongly: Vec<String> = all
        .iter()
        .filter(|(cell, ansi, found)| refused_by_spark(cell, *ansi) && found.starts_with("bound;"))
        .map(|(cell, ansi, found)| format!("{} [{}] (ansi {ansi}): {found}", cell.id, cell.group))
        .collect();
    assert!(bound_wrongly.is_empty(), "{bound_wrongly:#?}");
    let (count, mismatched) = wrong(&all, refused_by_spark);
    assert!(count >= 300);
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}

#[test]
fn every_try_temporal_call_spark_accepts_binds_without_falling_back() {
    let all = judged();
    let accepted = |cell: &Cell, ansi: bool| {
        let spec = if ansi {
            cell.wanted_on.as_str()
        } else {
            cell.wanted_off.as_str()
        };
        spec == "spark"
    };
    let fallen: Vec<String> = all
        .iter()
        .filter(|(cell, ansi, found)| accepted(cell, *ansi) && !found.starts_with("bound;"))
        .map(|(cell, ansi, found)| format!("{} [{}] (ansi {ansi}): {found}", cell.id, cell.group))
        .collect();
    assert!(fallen.is_empty(), "{fallen:#?}");
    let (count, mismatched) = wrong(&all, accepted);
    assert!(count >= 450);
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}

#[test]
fn try_temporal_types_nullability_and_output_names_match_spark() {
    let all = judged();
    let (count, mismatched) = wrong(&all, |cell, _| {
        cell.group.starts_with("add.")
            || cell.group.starts_with("sub.")
            || cell.group.starts_with("mul.")
            || cell.group.starts_with("div.")
            || cell.group.starts_with("nest.")
            || cell.group.starts_with("nullable.")
    });
    assert!(count >= 750);
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}

#[test]
fn try_temporal_refusals_carry_sparks_operator_sql_expr_and_parameters() {
    let all = judged();
    let (count, mismatched) = wrong(&all, |cell, ansi| {
        let spark = if ansi {
            &cell.spark_on
        } else {
            &cell.spark_off
        };
        matches!(spark, SparkOutcome::Error { .. })
    });
    assert!(count >= 300);
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}

#[test]
fn try_temporal_always_produces_nullable_output_even_over_non_nullable_columns() {
    let all = judged();
    let non_nullable: Vec<String> = all
        .iter()
        .filter(|(_, _, found)| found.starts_with("bound;") && !found.starts_with("bound;Y;"))
        .map(|(cell, ansi, found)| format!("{} [{}] (ansi {ansi}): {found}", cell.id, cell.group))
        .collect();
    assert!(non_nullable.is_empty(), "{non_nullable:#?}");
}

#[test]
fn dta1_covers_at_least_twenty_verbatim_corpus_statements_with_unique_groups() {
    let all = cells();
    let groups: BTreeSet<&str> = all.iter().map(|c| c.group.as_str()).collect();
    assert_eq!(groups.len(), all.len());
    let corpus = all
        .iter()
        .filter(|c| c.group.starts_with("corpus."))
        .count();
    assert!(corpus >= 20, "only {corpus} corpus cells");
}

#[test]
fn non_temporal_try_and_pmod_over_temporal_stay_unchanged() {
    let lookup = every_function();
    let world = world();
    for ansi in [true, false] {
        let sum = actual_outcome(&bind_with(
            &world,
            "SELECT try_add(i_nn, l_nn) FROM src",
            ansi,
            true,
            &lookup,
        ));
        assert_eq!(sum, "bound;Y;bigint;try_add(i_nn, l_nn)");
        let div = actual_outcome(&bind_with(
            &world,
            "SELECT try_divide(i_nn, sh_nn) FROM src",
            ansi,
            true,
            &lookup,
        ));
        assert_eq!(div, "bound;Y;double;try_divide(i_nn, sh_nn)");
        let pmod = actual_outcome(&bind_with(
            &world,
            "SELECT pmod(i_nn, dt_nn) FROM src",
            ansi,
            true,
            &lookup,
        ));
        assert_eq!(
            pmod,
            "not yet: try arithmetic over dates, times or intervals, which the dialect's operators type"
        );
        let try_mod = actual_outcome(&bind_with(
            &world,
            "SELECT try_mod(i_nn, dt_nn) FROM src",
            ansi,
            true,
            &lookup,
        ));
        assert_eq!(
            try_mod,
            "not yet: try arithmetic over dates, times or intervals, which the dialect's operators type"
        );
        let cast_array_null = actual_outcome(&bind_with(
            &world,
            "SELECT try_multiply(INTERVAL '1-1' YEAR TO MONTH, CAST(NULL AS ARRAY<INTERVAL>))",
            ansi,
            true,
            &lookup,
        ));
        assert_eq!(
            cast_array_null,
            "error;DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE;inputSql=\"NULL\";inputType=\"ARRAY<INTERVAL>\";paramIndex=second;requiredType=\"NUMERIC\";sqlExpr=\"(INTERVAL '1-1' YEAR TO MONTH * NULL)\""
        );
    }
    let string_div = actual_outcome(&bind_with(
        &world,
        "SELECT try_divide(s_nn, i_nn) FROM src",
        true,
        true,
        &lookup,
    ));
    assert_eq!(
        string_div,
        "not yet: a division whose string operand Spark converts twice, which one conversion cannot hold"
    );
}
