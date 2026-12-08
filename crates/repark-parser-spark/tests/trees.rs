mod trees {
    pub mod check;
    pub mod command;
    pub mod datetimes;
    pub mod plan;
    pub mod shape;
    pub mod zones;
}

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use trees::check::{Outcome, Row, compare, options_for};

const FIXTURE: &str = include_str!("fixtures/trees.txt");
const PAST_THE_TYPE_BOUND: [&str; 3] = ["c08188", "c09284", "c09305"];
const QUERIES: &str = include_str!("fixtures/queries.txt");
const CHANGES: &str = include_str!("fixtures/changes.txt");
const COMMANDS: &str = include_str!("fixtures/commands.txt");
const ERRORS: &str = include_str!("fixtures/errors.txt");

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

fn rows_of(text: &str) -> Vec<Row> {
    text.lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let fields: Vec<String> = line.split('\t').map(unescape).collect();
            Row::from_fields(&fields)
        })
        .collect()
}

fn on_big_stack(body: fn()) {
    std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(body)
        .expect("a thread")
        .join()
        .expect("no panic");
}

#[test]
fn the_fixture_parses_as_spark_parsed_it() {
    on_big_stack(fixture);
}

fn fixture() {
    let rows = rows_of(FIXTURE);
    assert!(rows.len() > 1000, "{} rows", rows.len());
    let mut differing = Vec::new();
    let mut nodes = 0;
    for row in &rows {
        let options = options_for(&row.setting).expect("a known setting");
        let outcome = compare(row, &options);
        if PAST_THE_TYPE_BOUND.contains(&row.id.as_str()) {
            assert!(
                matches!(&outcome, Outcome::OursRefuses { ours } if ours.contains("REPARK_TYPE_NESTING_TOO_DEEP")),
                "{} {}",
                row.id,
                outcome.detail()
            );
            continue;
        }
        match outcome {
            Outcome::Same { nodes: counted, .. } => nodes += counted,
            Outcome::BothRefuse { .. } | Outcome::Extension => {}
            other => differing.push(format!(
                "{} {} {} {}",
                row.id,
                row.setting,
                other.label(),
                other.detail()
            )),
        }
    }
    assert!(nodes > 10_000, "{nodes} nodes");
    assert!(
        differing.is_empty(),
        "{} differ: {:#?}",
        differing.len(),
        &differing[..differing.len().min(20)]
    );
}

#[test]
fn the_query_fixture_parses_as_spark_parsed_it() {
    on_big_stack(queries);
}

fn queries() {
    statements(QUERIES, 5000, 50_000);
}

#[test]
fn the_change_fixture_parses_as_spark_parsed_it() {
    on_big_stack(changes);
}

fn changes() {
    statements(CHANGES, 3000, 30_000);
}

#[test]
fn the_command_fixture_parses_as_spark_parsed_it() {
    on_big_stack(commands);
}

fn commands() {
    statements(COMMANDS, 2000, 6_000);
}

fn statements(fixture: &str, least: usize, least_nodes: usize) {
    let rows = rows_of(fixture);
    assert!(rows.len() > least, "{} rows", rows.len());
    let mut differing = Vec::new();
    let (mut nodes, mut spans, mut same) = (0, 0, 0);
    for row in &rows {
        let options = options_for(&row.setting).expect("a known setting");
        match compare(row, &options) {
            Outcome::Same {
                nodes: counted,
                spans_equal,
                spans_total,
                ..
            } => {
                same += 1;
                nodes += counted;
                if spans_equal != spans_total {
                    spans += 1;
                }
            }
            Outcome::BothRefuse { .. }
            | Outcome::Extension
            | Outcome::OutsideGrammar
            | Outcome::OutsideUnit(_)
            | Outcome::Clock => {}
            other => differing.push(format!(
                "{} {} {} {}",
                row.id,
                row.setting,
                other.label(),
                other.detail()
            )),
        }
    }
    assert!(
        same > least && nodes > least_nodes,
        "{same} trees, {nodes} nodes"
    );
    assert!(
        differing.is_empty() && spans == 0,
        "{} differ, {spans} with other spans: {:#?}",
        differing.len(),
        &differing[..differing.len().min(20)]
    );
}

#[test]
fn the_error_fixture_refuses_with_sparks_whole_error() {
    on_big_stack(errors);
}

fn errors() {
    let rows = rows_of(ERRORS);
    assert!(rows.len() > 300, "{} rows", rows.len());
    let mut differing = Vec::new();
    for row in &rows {
        let options = options_for(&row.setting).expect("a known setting");
        let outcome = compare(row, &options);
        if outcome.label() != "both-refuse-exact" {
            differing.push(format!(
                "{} {} {} {}",
                row.id,
                row.setting,
                outcome.label(),
                outcome.detail()
            ));
        }
    }
    assert!(
        differing.is_empty(),
        "{} differ: {:#?}",
        differing.len(),
        &differing[..differing.len().min(20)]
    );
}

#[test]
#[ignore = "needs REPARK_PARSER_CORPUS, the scratch directory of Spark's trees for the whole corpus"]
fn the_whole_corpus_parses_as_spark_parsed_it() {
    on_big_stack(whole_corpus);
}

fn read_inputs(directory: &Path) -> BTreeMap<(String, String), String> {
    let inputs = fs::read_to_string(directory.join("inputs.tsv")).expect("inputs.tsv");
    let mut texts = BTreeMap::new();
    for line in inputs.lines().filter(|line| !line.is_empty()) {
        let fields: Vec<&str> = line.splitn(3, '\t').collect();
        texts.insert(
            (fields[0].to_string(), fields[1].to_string()),
            unescape(fields[2]),
        );
    }
    texts
}

fn clock_windows(path: &Path) -> BTreeMap<String, (i64, i64)> {
    fs::read_to_string(path.with_extension("clock"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            Some((
                fields.first()?.to_string(),
                (fields.get(2)?.parse().ok()?, fields.get(3)?.parse().ok()?),
            ))
        })
        .collect()
}

fn origin_only(report: &mut String, setting: &str, row: &Row, origin: bool, outcome: &Outcome) {
    if !origin {
        let _ = writeln!(
            report,
            "{setting}\t{}\t{}\torigin-only {}",
            row.id,
            row.text.replace('\n', " "),
            outcome.detail()
        );
    }
}

fn whole_corpus() {
    let Ok(directory) = std::env::var("REPARK_PARSER_CORPUS") else {
        return;
    };
    let directory = Path::new(&directory);
    let texts = read_inputs(directory);
    let mut report = String::new();
    let mut entries: Vec<_> = fs::read_dir(directory.join("spark"))
        .expect("the spark directory")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "tsv"))
        .collect();
    entries.sort();
    let mut totals = BTreeMap::<String, usize>::new();
    for path in entries {
        let setting = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or_default()
            .to_string();
        let Some(options) = options_for(&setting) else {
            continue;
        };
        let content = fs::read_to_string(&path).expect("a spark file");
        let windows = clock_windows(&path);
        let mut counts = BTreeMap::<String, usize>::new();
        let mut nodes = 0;
        let mut spans = (0, 0);
        for line in content.lines().filter(|line| !line.is_empty()) {
            let fields: Vec<&str> = line.split('\t').collect();
            let key = (fields[0].to_string(), fields[1].to_string());
            let Some(text) = texts.get(&key) else {
                continue;
            };
            let mut all = vec![
                fields[0].to_string(),
                setting.clone(),
                fields[1].to_string(),
                text.clone(),
            ];
            all.extend(fields[2..].iter().map(|field| unescape(field)));
            let mut row = Row::from_fields(&all);
            row.window = windows.get(&row.id).copied();
            let outcome = compare(&row, &options);
            let label = outcome.label();
            match &outcome {
                Outcome::Same {
                    nodes: counted,
                    spans_equal,
                    spans_total,
                    first_span_difference,
                } => {
                    nodes += counted;
                    spans.0 += spans_equal;
                    spans.1 += spans_total;
                    if let Some(difference) = first_span_difference {
                        let _ = writeln!(
                            report,
                            "{setting}\t{}\t{}\tspan {difference}",
                            row.id,
                            row.text.replace('\n', " ")
                        );
                    }
                }
                Outcome::BothRefuse {
                    parameters: true,
                    position: true,
                    message: true,
                    origin,
                    ..
                } => origin_only(&mut report, &setting, &row, *origin, &outcome),
                other => {
                    let _ = writeln!(
                        report,
                        "{setting}\t{}\t{}\t{} {}",
                        row.id,
                        row.text.replace('\n', " "),
                        other.label(),
                        other.detail()
                    );
                }
            }
            *counts.entry(label.to_string()).or_default() += 1;
            *totals.entry(label.to_string()).or_default() += 1;
        }
        let _ = writeln!(
            report,
            "# {setting} {counts:?} nodes={nodes} spans={}/{}",
            spans.0, spans.1
        );
    }
    let _ = writeln!(report, "# total {totals:?}");
    if let Ok(out) = std::env::var("REPARK_PARSER_OUT") {
        fs::write(out, &report).expect("the report");
    }
    println!("{totals:?}");
}

const PIECES: [&str; 71] = [
    "CREATE TABLE ",
    " TBLPROPERTIES (",
    " PARTITIONED BY (",
    "ALTER TABLE ",
    " ADD COLUMNS (",
    "DROP ",
    " IF EXISTS ",
    "ARRAY<",
    "STRUCT<",
    " CREATE BRANCH ",
    "SET ",
    " AS SELECT ",
    "(",
    ")",
    "'",
    "\"",
    "`",
    "--",
    "/*",
    "*/",
    "INTERVAL",
    "CAST",
    ",",
    "->",
    "=>",
    "::",
    "[",
    "]",
    "NOT",
    "é",
    "😀",
    "\\",
    "?",
    ":",
    "IN",
    "BETWEEN",
    "AND",
    "CASE",
    "END",
    "OVER",
    "-",
    ".",
    "X'",
    "1e9",
    "DATE '",
    "SELECT ",
    " FROM ",
    " JOIN ",
    " UNION ",
    " |> ",
    "LATERAL ",
    "WITH ",
    "VALUES ",
    " TABLESAMPLE ",
    " PIVOT ",
    " GROUP BY ",
    " ORDER BY ",
    " LIMIT ",
    " AS ",
    "INSERT INTO ",
    " OVERWRITE ",
    " PARTITION (",
    " WHERE ",
    " SET ",
    " WHEN MATCHED THEN ",
    " WHEN NOT MATCHED ",
    " BY SOURCE ",
    " USING ",
    " ON ",
    "DEFAULT",
    " IF NOT EXISTS ",
];

fn mutate(seed: &str, state: &mut u64, pieces: &[&str]) -> String {
    let mut text: Vec<char> = seed.chars().collect();
    for _ in 0..=(*state >> 60) % 3 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let at = usize::try_from(*state >> 33).unwrap_or(0) % (text.len() + 1);
        match *state % 4 {
            0 if at < text.len() => {
                text.remove(at);
            }
            1 if at < text.len() => {
                let end = (at + usize::try_from((*state >> 13) % 8).unwrap_or(1)).min(text.len());
                let copied: Vec<char> = text[at..end].to_vec();
                for (offset, character) in copied.into_iter().enumerate() {
                    text.insert(at + offset, character);
                }
            }
            2 => text.truncate(at),
            _ => {
                let piece = pieces[usize::try_from(*state >> 20).unwrap_or(0) % pieces.len()];
                for (offset, character) in piece.chars().enumerate() {
                    text.insert(at + offset, character);
                }
            }
        }
    }
    text.into_iter().collect()
}

#[test]
#[ignore = "needs REPARK_PARSER_CORPUS for the seed texts"]
fn mutated_corpus_texts_end_in_a_tree_or_an_error() {
    let Ok(directory) = std::env::var("REPARK_PARSER_CORPUS") else {
        return;
    };
    let inputs = fs::read_to_string(Path::new(&directory).join("inputs.tsv")).expect("inputs.tsv");
    let seeds: Vec<(bool, String)> = inputs
        .lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.splitn(3, '\t').collect();
            let entry = fields.get(1).copied()?;
            (entry == "expr" || entry == "plan").then(|| (entry == "plan", unescape(fields[2])))
        })
        .filter(|(_, text)| text.len() < 2_000)
        .collect();
    let options = [
        trees::check::options_for("ansi").expect("ansi"),
        trees::check::options_for("reserved").expect("reserved"),
        trees::check::options_for("dq").expect("dq"),
    ];
    let mut state: u64 = 20_261_207;
    let started = std::time::Instant::now();
    let (mut trees, mut errors) = (0usize, 0usize);
    let sample_to = std::env::var("REPARK_FUZZ_SAMPLE").ok();
    let mut sample = String::new();
    let mut refused_ansi = 0usize;
    for count in 0..300_000usize {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let (plan, seed) = &seeds[usize::try_from(state >> 33).unwrap_or(0) % seeds.len()];
        let mutated = mutate(seed, &mut state, &PIECES);
        let options = &options[count % options.len()];
        let parsed = if *plan {
            repark_parser_spark::parse_statement(&mutated, options).map(|_| ())
        } else {
            repark_parser_spark::parse_expression(&mutated, options).map(|_| ())
        };
        if parsed.is_ok() {
            trees += 1;
            continue;
        }
        errors += 1;
        if count.is_multiple_of(3) {
            refused_ansi += 1;
            if refused_ansi.is_multiple_of(3) {
                let entry = if *plan { "plan" } else { "expr" };
                let shown = mutated
                    .replace('\\', "\\\\")
                    .replace('\t', "\\t")
                    .replace('\n', "\\n")
                    .replace('\r', "\\r");
                let _ = writeln!(sample, "f{count}\t{entry}\t{shown}");
            }
        }
    }
    if let Some(path) = sample_to {
        fs::write(path, sample).expect("the fuzz sample");
    }
    println!(
        "mutated texts: {} trees, {} errors, {:?}",
        trees,
        errors,
        started.elapsed()
    );
    assert_eq!(trees + errors, 300_000);
}

#[test]
#[ignore = "needs REPARK_PARSER_CORPUS; run in release for a speed figure"]
fn the_slice_parses_at_a_measured_speed() {
    let Ok(directory) = std::env::var("REPARK_PARSER_CORPUS") else {
        return;
    };
    let texts: Vec<String> = read_inputs(Path::new(&directory)).into_values().collect();
    let bytes: usize = texts.iter().map(String::len).sum();
    let options = trees::check::options_for("ansi").expect("ansi");
    let started = std::time::Instant::now();
    let parsed = texts
        .iter()
        .filter(|text| repark_parser_spark::parse_statement(text, &options).is_ok())
        .count();
    let seconds = started.elapsed().as_secs_f64();
    println!(
        "{} statements, {parsed} parsed, {bytes} bytes, {seconds:.3} s, {:.1} MB/s",
        texts.len(),
        f64::from(u32::try_from(bytes).unwrap_or(u32::MAX)) / seconds / 1e6
    );
}
