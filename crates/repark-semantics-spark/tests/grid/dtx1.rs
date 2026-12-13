use std::collections::BTreeSet;

use repark_analyzer::{Inputs, analyze};
use repark_conf::Settings;
use repark_connector_api::{
    Context, Relation, RelationName, TableDescription, ViewDescription, ViewKind,
};
use repark_error::Error;
use repark_plan_logical::{Statement, validate};
use repark_semantics_spark::Spark;
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_testkit::function_lookup::MemoryFunctions;
use repark_types::{DataType, DayTimeField, Field, Schema, YearMonthField};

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
    let text = std::fs::read_to_string(fixture("dtx1.rows.tsv")).unwrap();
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
    let time6 = DataType::time(6).unwrap();
    let ym_all = ym(YearMonthField::Year, YearMonthField::Month);
    let ds_all = dt(DayTimeField::Day, DayTimeField::Second);
    vec![
        col("dt_nn", DataType::Date, false),
        col("dt", DataType::Date, true),
        col("ts_nn", DataType::Timestamp, false),
        col("ts", DataType::Timestamp, true),
        col("ntz_nn", DataType::TimestampNtz, false),
        col("ntz", DataType::TimestampNtz, true),
        col("tm_nn", time6.clone(), false),
        col("tm", time6, true),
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
        col("iday", dt(DayTimeField::Day, DayTimeField::Day), false),
        col("idh", dt(DayTimeField::Day, DayTimeField::Hour), false),
        col("idm", dt(DayTimeField::Day, DayTimeField::Minute), false),
        col("ihr", dt(DayTimeField::Hour, DayTimeField::Hour), false),
        col("ihm", dt(DayTimeField::Hour, DayTimeField::Minute), false),
        col("iv_hs", dt(DayTimeField::Hour, DayTimeField::Second), false),
        col(
            "imin",
            dt(DayTimeField::Minute, DayTimeField::Minute),
            false,
        ),
        col("ims", dt(DayTimeField::Minute, DayTimeField::Second), false),
        col(
            "isec",
            dt(DayTimeField::Second, DayTimeField::Second),
            false,
        ),
        col("cal", DataType::CalendarInterval, false),
        col("s_nn", DataType::string(), false),
        col("s", DataType::string(), true),
        col("n_nn", DataType::Integer, false),
        col("n", DataType::Integer, true),
        col("b", DataType::Boolean, true),
        col("bn", DataType::Binary, true),
    ]
}

fn corpus_t_fields() -> Vec<Field> {
    vec![
        col("c", DataType::string(), false),
        col("ntz", DataType::TimestampNtz, true),
        col("i", ym(YearMonthField::Year, YearMonthField::Month), false),
        col("j", dt(DayTimeField::Day, DayTimeField::Second), false),
    ]
}

pub(super) fn add_time_relations(catalog: &mut MemoryCatalog) {
    let time6 = DataType::time(6).unwrap();
    for (name, fields) in [
        (
            "pt_tm",
            vec![
                col("tm", time6.clone(), true),
                col("i", DataType::Integer, true),
            ],
        ),
        (
            "t2",
            vec![
                col("s", DataType::string(), false),
                col("i", DataType::Integer, false),
            ],
        ),
    ] {
        let mut described = TableDescription::new(
            RelationName::named("ice", &["ns"], name),
            &format!("uuid-{name}"),
            Schema::new(fields),
        );
        described.metadata = Schema::new(iceberg_metadata());
        catalog.table(described, 0).unwrap();
    }
    let view = ViewDescription::new(
        RelationName::session(&[], "v_tm"),
        ViewKind::Temporary,
        "SELECT TIME '13:45:30.123456' AS tm, 1 AS i",
        ("ice", &["ns"]),
        Schema::new(vec![
            col("tm", time6, false),
            col("i", DataType::Integer, false),
        ]),
    );
    catalog.temporary(Relation::View(view)).unwrap();
}

fn world() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    for (name, fields) in [("src", src_fields()), ("t", corpus_t_fields())] {
        let mut described = TableDescription::new(
            RelationName::named("ice", &["ns"], name),
            &format!("uuid-{name}"),
            Schema::new(fields),
        );
        described.metadata = Schema::new(iceberg_metadata());
        catalog.table(described, 0).unwrap();
    }
    add_time_relations(&mut catalog);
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
fn every_dtx1_cell_binds_refuses_or_falls_back_as_wanted() {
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
    assert_eq!((count, bound, refused, fallback), (944, 414, 140, 390));
}

#[test]
fn no_extract_field_binds_where_spark_refuses() {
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
    assert!(count >= 200);
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}

#[test]
fn every_field_name_spark_accepts_binds_without_falling_back() {
    let all = judged();
    let accepted = |cell: &Cell, ansi: bool| {
        let wanted = if ansi {
            cell.wanted_on.as_str()
        } else {
            cell.wanted_off.as_str()
        };
        wanted == "spark"
    };
    let fallen: Vec<String> = all
        .iter()
        .filter(|(cell, ansi, found)| accepted(cell, *ansi) && !found.starts_with("bound;"))
        .map(|(cell, ansi, found)| format!("{} [{}] (ansi {ansi}): {found}", cell.id, cell.group))
        .collect();
    assert!(fallen.is_empty(), "{fallen:#?}");
    let (count, mismatched) = wrong(&all, accepted);
    assert!(count >= 290);
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}

#[test]
fn extract_result_types_nullability_and_output_names_equal_spark() {
    let all = judged();
    let (count, mismatched) = wrong(&all, |cell, _| {
        cell.group.starts_with("syn.")
            || cell.group.starts_with("date.")
            || cell.group.starts_with("ntz.")
            || cell.group.starts_with("time.ok.")
            || cell.group == "time.precisions"
            || cell.group.starts_with("ym.ok.")
            || cell.group.starts_with("ds.ok.")
            || cell.group == "cal.ok.all"
            || cell.group.starts_with("str.")
            || cell.group.starts_with("null.src.")
            || cell.group.starts_with("unicode.")
            || cell.group.starts_with("syntax.extract_")
            || cell.group.starts_with("syntax.date")
    });
    assert!(count >= 220);
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}

#[test]
fn bad_source_refusals_carry_sparks_inner_function_name_and_parameters() {
    let all = judged();
    let (count, mismatched) = wrong(&all, |cell, _| cell.group.starts_with("badsrc."));
    assert_eq!(count, 28);
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}

#[test]
fn non_foldable_and_typed_null_field_arguments_match_spark() {
    let all = judged();
    let (count, mismatched) = wrong(&all, |cell, _| {
        cell.group.starts_with("null.field.")
            || cell.group.starts_with("syntax.nonfoldable")
            || cell.group == "syntax.extract_comma_ident_col"
            || cell.group == "syntax.extract_comma_ident_unres"
            || cell.group == "syntax.foldable_nonlit"
    });
    assert_eq!(count, 18);
    assert!(mismatched.is_empty(), "{mismatched:#?}");
}

#[test]
fn dtx1_covers_at_least_twenty_verbatim_corpus_statements_with_unique_groups() {
    let all = cells();
    let groups: BTreeSet<&str> = all.iter().map(|c| c.group.as_str()).collect();
    assert_eq!(groups.len(), all.len());
    let corpus = all
        .iter()
        .filter(|c| c.group.starts_with("corpus."))
        .count();
    assert!(corpus >= 20, "only {corpus} corpus cells");
}
