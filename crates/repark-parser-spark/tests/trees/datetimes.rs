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

const TIME_REQUESTS: &str = include_str!("../fixtures/time_literals.requests.txt");
const TIME_ANSWERS: &str = include_str!("../fixtures/time_literals.answers.txt");

#[derive(Default)]
struct Recorded {
    settings: BTreeMap<String, String>,
    question: String,
    outcome: String,
    condition: Option<String>,
    parameters: BTreeMap<String, String>,
    row: Vec<String>,
}

fn recorded(text: &str) -> BTreeMap<String, Recorded> {
    let mut found = BTreeMap::new();
    let mut current: Option<(String, Recorded)> = None;
    for line in text.lines() {
        let fields: Vec<String> = line
            .split('\t')
            .map(|field| repark_error::text::unescape(field).expect("an escaped field"))
            .collect();
        let (key, rest) = fields.split_first().expect("a key");
        if key == "cell" {
            current = Some((rest[0].clone(), Recorded::default()));
            continue;
        }
        if key == "end" {
            let (id, cell) = current.take().expect("an open cell");
            found.insert(id, cell);
            continue;
        }
        let (_, cell) = current.as_mut().expect("an open cell");
        match key.as_str() {
            "setting" => {
                cell.settings.insert(rest[0].clone(), rest[1].clone());
            }
            "question" => cell.question.clone_from(&rest[0]),
            "outcome" => cell.outcome.clone_from(&rest[0]),
            "condition" => cell.condition = Some(rest[0].clone()),
            "parameter" => {
                cell.parameters.insert(rest[0].clone(), rest[1].clone());
            }
            "row" => cell.row = rest.to_vec(),
            _ => {}
        }
    }
    found
}

fn recorded_options(cell: &Recorded) -> ParseOptions {
    let zone = cell
        .settings
        .get("spark.sql.session.timeZone")
        .map_or("UTC", String::as_str);
    ParseOptions {
        session_zone: ZoneName::read(zone).expect("a session zone"),
        statement_start: Some(START),
        zone_rules: Some(zones::supplied()),
        timestamp_ntz: cell
            .settings
            .get("spark.sql.timestampType")
            .is_some_and(|kind| kind == "TIMESTAMP_NTZ"),
        ..ParseOptions::default()
    }
}

#[test]
fn time_only_literals_and_their_neighbours_read_as_spark_read_them() {
    let cells = recorded(TIME_ANSWERS);
    let asked = TIME_REQUESTS
        .lines()
        .filter(|line| line.starts_with("cell\t"))
        .count();
    assert_eq!(cells.len(), asked);
    let mut failures = Vec::new();
    for (id, cell) in &cells {
        let text = cell
            .question
            .strip_prefix("SELECT ")
            .and_then(|rest| rest.strip_suffix(" AS r"))
            .expect("a literal question");
        let ours = parse_expression(text, &recorded_options(cell));
        let agrees = match (cell.outcome.as_str(), &ours) {
            ("refused", Err(error)) => {
                Some(error.condition().name()) == cell.condition.as_deref()
                    && error.parameters().all(|(name, value)| {
                        cell.parameters.get(name).map(String::as_str) == Some(value)
                    })
            }
            ("answered", Ok(expr)) => literal(expr).is_some_and(|value| {
                let stored =
                    repark_error::text::read_value::<Scalar>(&cell.row[0]).expect("a stored value");
                value.is_identical(&stored)
            }),
            _ => false,
        };
        if !agrees {
            failures.push(format!("{id}: {text:?} ours {ours:?}"));
        }
    }
    eprintln!(
        "{} of {} literal cells agree with Spark",
        cells.len() - failures.len(),
        cells.len()
    );
    assert!(cells.len() >= 100);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_blank_before_a_time_only_t_is_refused() {
    let start = 1_796_697_130_169_642;
    let zoned = |zone: &str, ntz: bool| ParseOptions {
        session_zone: ZoneName::read(zone).expect("a zone"),
        statement_start: Some(start),
        zone_rules: Some(zones::supplied()),
        timestamp_ntz: ntz,
        ..ParseOptions::default()
    };
    let (ltz, ntz) = (zoned("America/New_York", false), zoned("UTC", true));
    for (text, options) in [
        ("TIMESTAMP ' T12:00:00'", &ltz),
        ("TIMESTAMP '\tT12:00:00'", &ltz),
        ("TIMESTAMP_LTZ '\nT23:00'", &ltz),
        ("TIMESTAMP '  T12:00:00 UTC'", &ltz),
        ("TIMESTAMP ' T12:00:00 UTC'", &ntz),
        ("TIME ' T12:00:00'", &ltz),
        ("TIME '\tT12:00'", &ltz),
    ] {
        let error = parse_expression(text, options).expect_err("Spark refuses it");
        assert_eq!(
            error.condition(),
            Condition::InvalidTypedLiteral,
            "{text:?}"
        );
    }
    assert!(parse_expression("TIME 'T12:00:00'", &ltz).is_ok());
}

#[test]
fn a_rewind_restores_the_count_of_clock_reads() {
    let start = 1_796_697_130_000_000;
    let options = ParseOptions {
        statement_start: Some(start),
        ..ParseOptions::default()
    };
    let sql = "SELECT 1 FROM t GROUP BY GROUPING SETS ((TIMESTAMP 'now') + INTERVAL 1 DAY, (TIMESTAMP 'now'))";
    let tree = format!("{:?}", parse_statement(sql, &options));
    let shown: Vec<String> = tree
        .split("Scalar(TIMESTAMP '")
        .skip(1)
        .map(|part| part.split('\'').next().unwrap_or_default().to_string())
        .collect();
    let text = |micros: i64| {
        let sql = Scalar::Timestamp(micros).sql();
        sql.trim_start_matches("TIMESTAMP '")
            .trim_end_matches('\'')
            .to_string()
    };
    assert_eq!(shown, vec![text(start), text(start + 1)], "{tree}");
}

#[test]
fn a_session_zone_the_supplied_rules_do_not_know_is_refused_as_unknown() {
    let mut options = ParseOptions {
        session_zone: ZoneName::Region("Mars/Base".to_string()),
        statement_start: Some(START),
        zone_rules: Some(zones::supplied()),
        ..ParseOptions::default()
    };
    let text = "TIMESTAMP '2020-01-01 12:00:00'";
    let unknown = parse_expression(text, &options).expect_err("an unknown zone");
    assert_eq!(unknown.condition(), Condition::ReparkDatetimeZoneUnknown);
    assert!(unknown.message().contains("Mars/Base"));
    options.zone_rules = None;
    let missing = parse_expression(text, &options).expect_err("no rules");
    assert_eq!(missing.condition(), Condition::ReparkDatetimeInputMissing);
}
