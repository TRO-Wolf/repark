use std::collections::BTreeMap;

use repark_error::Condition;
use repark_parser_spark::{ParseOptions, parse_expression, parse_statement};
use repark_plan_spec::{Expr, ExprKind};
use repark_types::{SHORT_ZONE_IDS, Scalar, Zone, ZoneName, ZoneRules};

use super::check::{Outcome, Row, compare, options_for};
use super::zones;

const GRID: &str = include_str!("../fixtures/datetimes.txt");
const PRINTING: &str = include_str!("../fixtures/printing.txt");
const START: i64 = 1_765_141_200_123_456;

fn unescape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut characters = text.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            out.push(character);
            continue;
        }
        match characters.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

fn timed(setting: &str) -> ParseOptions {
    let mut options = options_for(setting).expect("a known setting");
    options.statement_start = Some(START);
    options
}

fn literal(expr: &Expr) -> Option<Scalar> {
    if let ExprKind::Literal { value } = &expr.kind {
        Some(value.clone())
    } else {
        None
    }
}

fn value(text: &str, options: &ParseOptions) -> Scalar {
    let expr = parse_expression(text, options).unwrap_or_else(|error| panic!("{text}: {error}"));
    literal(&expr).unwrap_or_else(|| panic!("{text}: not a literal"))
}

#[test]
fn the_measured_datetime_grid_parses_as_spark_parsed_it() {
    let mut counts = BTreeMap::<&str, usize>::new();
    let mut differing = Vec::new();
    let mut rows = 0;
    for line in GRID.lines().filter(|line| !line.is_empty()) {
        let fields: Vec<String> = line.split('\t').map(unescape).collect();
        let mut row = Row::from_fields(&fields[2..]);
        if fields[0] != "-" {
            row.window = Some((
                fields[0].parse().expect("before"),
                fields[1].parse().expect("after"),
            ));
        }
        let options = options_for(&row.setting).expect("a known setting");
        let outcome = compare(&row, &options);
        *counts.entry(outcome.label()).or_default() += 1;
        rows += 1;
        if !matches!(outcome, Outcome::Same { .. } | Outcome::BothRefuse { .. }) {
            differing.push(format!(
                "{} {} {} {} {}",
                row.id,
                row.setting,
                row.text,
                outcome.label(),
                outcome.detail()
            ));
        }
    }
    println!("datetime grid: {rows} rows {counts:?}");
    assert!(rows >= 20_000, "{rows} rows");
    assert!(
        differing.is_empty(),
        "{} differ: {:#?}",
        differing.len(),
        &differing[..differing.len().min(20)]
    );
}

#[test]
fn a_timestamp_prints_in_its_session_zone_as_spark_prints_it_and_reads_back() {
    let rules = zones::fixture();
    let mut printed = 0;
    let mut moved = 0;
    for line in PRINTING.lines().filter(|line| !line.is_empty()) {
        let fields: Vec<&str> = line.split('\t').collect();
        let (zone_id, micros, spark_sql, spark_back) = (fields[0], fields[1], fields[2], fields[3]);
        let micros: i64 = micros.parse().expect("micros");
        let name = ZoneName::read(zone_id).expect("a zone id");
        let zone = name.zone(&rules).expect("rules for the zone");
        assert!(matches!(zone, Zone::Region(_)), "{zone_id}");
        let ours = Scalar::Timestamp(micros).sql_in(zone);
        assert_eq!(ours, spark_sql, "{zone_id} {micros}");
        let options = timed(&format!("tz={zone_id}"));
        let back = value(&ours, &options);
        assert_eq!(
            back,
            Scalar::Timestamp(spark_back.parse().expect("Spark's value")),
            "{zone_id} {micros} {ours}"
        );
        printed += 1;
        if spark_back != micros.to_string() {
            moved += 1;
        }
    }
    println!("printed {printed}, read back to another instant as Spark does {moved}");
    assert!(printed >= 5_000, "{printed}");
}

#[test]
fn the_rules_fixture_is_the_measured_jvm_and_its_short_ids() {
    let rules = zones::fixture();
    assert!(
        rules.provenance.contains("tzdb=2025a"),
        "{}",
        rules.provenance
    );
    let ours: Vec<(String, String)> = SHORT_ZONE_IDS
        .iter()
        .map(|(short, long)| ((*short).to_string(), (*long).to_string()))
        .collect();
    assert_eq!(rules.short, ours);
    assert!(rules.region("America/New_York").is_some());
    assert!(rules.region("america/new_york").is_none());
}

const CLOCK_TEXTS: [&str; 9] = [
    "DATE 'today'",
    "DATE 'now'",
    "TIMESTAMP 'now'",
    "TIMESTAMP 'tomorrow'",
    "TIMESTAMP_NTZ 'now'",
    "TIMESTAMP_LTZ 'yesterday UTC'",
    "TIMESTAMP '18:00'",
    "TIMESTAMP '18:00:00 Pacific/Apia'",
    "DATE ' Today\t'",
];

const STILL_TEXTS: [&str; 7] = [
    "TIMESTAMP '2024-03-10 02:30:00'",
    "TIMESTAMP '2024-11-03 01:30:00 America/New_York'",
    "TIMESTAMP_NTZ '2024-11-03 01:30:00 Europe/London'",
    "DATE 'epoch'",
    "TIMESTAMP 'epoch'",
    "DATE '2024-02-29'",
    "TIME '18:00'",
];

#[test]
fn the_same_inputs_give_the_same_tree_and_a_new_instant_moves_only_clock_literals() {
    let options = timed("tz=America/New_York");
    let mut later = options.clone();
    later.statement_start = Some(START + 86_400_000_000 * 3 + 7);
    for text in CLOCK_TEXTS {
        let first = parse_expression(text, &options).expect(text);
        assert_eq!(
            parse_expression(text, &options).as_ref(),
            Ok(&first),
            "{text}"
        );
        assert_ne!(
            literal(&parse_expression(text, &later).expect(text)),
            literal(&first),
            "{text}"
        );
    }
    for text in STILL_TEXTS {
        let first = parse_expression(text, &options).expect(text);
        assert_eq!(
            parse_expression(text, &options).as_ref(),
            Ok(&first),
            "{text}"
        );
        assert_eq!(
            parse_expression(text, &later).as_ref(),
            Ok(&first),
            "{text}"
        );
    }
}

#[test]
fn each_clock_literal_of_a_statement_reads_the_clock_once_in_order() {
    let options = timed("tz=UTC");
    let expr = parse_expression(
        "array(TIMESTAMP 'now', TIMESTAMP 'now', TIMESTAMP 'epoch', TIMESTAMP 'now')",
        &options,
    )
    .expect("an array");
    let ExprKind::Call { args, .. } = &expr.kind else {
        panic!("a call: {expr:?}");
    };
    let values: Vec<Option<Scalar>> = args.iter().map(literal).collect();
    assert_eq!(
        values,
        vec![
            Some(Scalar::Timestamp(START)),
            Some(Scalar::Timestamp(START + 1)),
            Some(Scalar::Timestamp(0)),
            Some(Scalar::Timestamp(START + 2)),
        ]
    );
    let statement = "SELECT TIMESTAMP 'now' AS a, TIMESTAMP 'now' AS b";
    assert_eq!(
        parse_statement(statement, &options),
        parse_statement(statement, &options)
    );
}

#[test]
fn the_session_zone_reads_a_literal_without_a_zone() {
    let new_york = value(
        "TIMESTAMP '2024-07-01 12:00:00'",
        &timed("tz=America/New_York"),
    );
    let tokyo = value("TIMESTAMP '2024-07-01 12:00:00'", &timed("tz=Asia/Tokyo"));
    let written = value(
        "TIMESTAMP '2024-07-01 12:00:00 Asia/Tokyo'",
        &timed("tz=America/New_York"),
    );
    assert_eq!(new_york, Scalar::Timestamp(1_719_849_600_000_000));
    assert_eq!(tokyo, Scalar::Timestamp(1_719_802_800_000_000));
    assert_eq!(written, tokyo);
    let gap = value(
        "TIMESTAMP '2024-03-10 02:30:00'",
        &timed("tz=America/New_York"),
    );
    assert_eq!(gap, Scalar::Timestamp(1_710_055_800_000_000));
    let overlap = value(
        "TIMESTAMP '2024-11-03 01:30:00'",
        &timed("tz=America/New_York"),
    );
    assert_eq!(overlap, Scalar::Timestamp(1_730_611_800_000_000));
}

#[test]
fn a_literal_without_its_input_is_refused_by_name() {
    let mut no_clock = timed("tz=UTC");
    no_clock.statement_start = None;
    let error = parse_expression("TIMESTAMP 'now'", &no_clock).expect_err("needs the clock");
    assert_eq!(error.condition(), Condition::ReparkDatetimeInputMissing);
    assert!(
        error.message().contains("TIMESTAMP 'now'"),
        "{}",
        error.message()
    );
    assert!(
        error.message().contains("start instant"),
        "{}",
        error.message()
    );
    let mut no_rules = timed("tz=America/New_York");
    no_rules.zone_rules = None;
    let error =
        parse_expression("TIMESTAMP '2024-07-01 12:00:00'", &no_rules).expect_err("needs rules");
    assert_eq!(error.condition(), Condition::ReparkDatetimeInputMissing);
    assert!(
        error.message().contains("America/New_York"),
        "{}",
        error.message()
    );
    let mut fixed = timed("tz=+05:30");
    fixed.zone_rules = None;
    fixed.statement_start = None;
    assert_eq!(
        value("TIMESTAMP '2024-07-01 12:00:00'", &fixed),
        Scalar::Timestamp(1_719_815_400_000_000)
    );
    assert_eq!(value("DATE 'epoch'", &fixed), Scalar::Date(0));
    let error = parse_expression("TIMESTAMP '2024-07-01 12:00:00 Asia/Tokyo'", &fixed)
        .expect_err("needs rules");
    assert_eq!(error.condition(), Condition::ReparkDatetimeInputMissing);
    let wrong = parse_expression("TIMESTAMP '2024-13-01 12:00:00 Asia/Tokyo'", &fixed)
        .expect_err("invalid");
    assert_eq!(wrong.condition(), Condition::InvalidTypedLiteral);
}
