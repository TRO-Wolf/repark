use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use repark_error::Condition;
use repark_error::text::escape;
use repark_function_api::Output;
use repark_testkit::stored::{Answer, AnswerSet, Typed};

use crate::arguments::{read, split_call};
use crate::assembled::Assembled;
use crate::cells::{
    Call, Ours, SETS, call_for, declared_families, judge, ours, run, sets, shown_and_key, type_text,
};

pub const GENERATED: &[&str] = &["g1", "c1"];
const HEADER: &str = "set\tcell\tmode\tfunction\tfield\tengine\tspark";
const REWRITE: &str = "REPARK_REWRITE_DIFFERENCES";

#[derive(Default)]
pub struct Judged {
    pub rows: BTreeSet<String>,
    pub not_yet: BTreeMap<String, usize>,
    pub unread: Vec<String>,
    pub crashes: Vec<String>,
    pub cells: usize,
}

type Verdict = Option<(&'static str, String, String)>;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/families")
}

fn load(prefix: &Path) -> AnswerSet {
    let with = |end: &str| PathBuf::from(format!("{}{end}", prefix.display()));
    AnswerSet::load(&with(".requests.txt"), &with(".answers.txt"))
        .unwrap_or_else(|error| panic!("{}: {error:?}", prefix.display()))
}

fn parameters<'a, 'b>(pairs: impl Iterator<Item = (&'a str, &'b str)>) -> String {
    let sorted: BTreeMap<&str, &str> = pairs.collect();
    sorted
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("; ")
}

fn spark_text(answer: &Typed) -> String {
    match answer {
        Typed::Typed { data_type, .. } => type_text(data_type),
        Typed::Refused { condition, .. } => condition.clone(),
        Typed::Unheld(reason) => reason.clone(),
    }
}

fn output_of(output: &Output) -> (String, bool) {
    match output {
        Output::Value {
            data_type,
            nullable,
        } => (type_text(data_type), *nullable),
        Output::Columns(columns) => columns.first().map_or_else(
            || (String::new(), false),
            |column| (type_text(&column.data_type), column.nullable),
        ),
    }
}

fn classify(answer: &Typed, found: &Ours, display: &str, problem: &str) -> Verdict {
    let verdict = match (answer, found) {
        (
            Typed::Typed {
                data_type,
                nullable,
                name,
                ..
            },
            Ours::Bound { output, .. },
        ) => {
            let (mine, mine_nullable) = output_of(output);
            if mine != type_text(data_type) {
                ("type", mine, type_text(data_type))
            } else if mine_nullable != *nullable {
                (
                    "nullability",
                    mine_nullable.to_string(),
                    nullable.to_string(),
                )
            } else if problem.starts_with("argument ") {
                ("conversion", problem.to_string(), String::new())
            } else {
                ("name", display.to_string(), name.clone())
            }
        }
        (
            Typed::Refused {
                condition,
                parameters: spark,
            },
            Ours::Refused(error),
        ) => {
            if error.condition().name() == condition {
                let theirs = spark.iter().map(|(k, v)| (k.as_str(), v.as_str()));
                (
                    "parameters",
                    parameters(error.parameters()),
                    parameters(theirs),
                )
            } else {
                (
                    "condition",
                    error.condition().name().to_string(),
                    condition.clone(),
                )
            }
        }
        (Typed::Typed { data_type, .. }, Ours::Refused(error)) => (
            "refuses",
            error.condition().name().to_string(),
            type_text(data_type),
        ),
        (Typed::Refused { condition, .. }, Ours::Bound { output, .. }) => {
            ("accepts", output_of(output).0, condition.clone())
        }
        (Typed::Unheld(_), _) => return None,
    };
    Some((verdict.0, verdict.1, verdict.2))
}

fn spelled_display(key: &str, arity: usize, fallback: String) -> String {
    repark_semantics_spark::SPELLINGS
        .iter()
        .find(|row| row.function == key && row.arity == arity)
        .and_then(|row| {
            let head = row.template.strip_prefix('(').unwrap_or(row.template);
            head.split('(').next().map(str::to_string)
        })
        .unwrap_or(fallback)
}

fn verdict(
    lookup: &Assembled,
    name: &str,
    call: &Call,
    ansi: bool,
    windowed: bool,
    answer: &Typed,
    judged: &mut Judged,
) -> Verdict {
    let Some(mut found) = ours(lookup, name, call, ansi, false) else {
        *judged.not_yet.entry(name.to_lowercase()).or_default() += 1;
        return Some(("not-yet", "resolve".to_string(), spark_text(answer)));
    };
    if windowed && let Ours::Bound { conversions, .. } = &mut found {
        conversions.clear();
    }
    let (display, key) = shown_and_key(lookup, name);
    let display = spelled_display(&key, call.arguments.len(), display);
    if let Ours::Refused(error) = &found {
        if error.condition() == Condition::InternalError {
            judged.crashes.push(format!("{name}: {}", error.message()));
        }
        if error.condition() == Condition::ReparkNotSupportedYet {
            *judged.not_yet.entry(key).or_default() += 1;
            return Some((
                "not-yet",
                parameters(error.parameters()),
                spark_text(answer),
            ));
        }
        if matches!(answer, Typed::Refused { condition, .. } if condition == "UNKNOWN") {
            return None;
        }
    }
    let written = name.to_lowercase();
    let problem = judge(answer, &found, call, &display, &written, &key)?;
    if key != written
        && let Some(primary) = ours(lookup, &key, call, ansi, false)
        && judge(
            answer,
            &primary,
            call,
            &spelled_display(&key, call.arguments.len(), key.clone()),
            &key,
            &key,
        )
        .is_none()
    {
        return None;
    }
    classify(answer, &found, &display, &problem)
}

pub fn judge_set(lookup: &Assembled, set: &str, answers: &[Answer]) -> Judged {
    let mut judged = Judged::default();
    for answer in answers {
        let question = answer.request().question();
        let (Ok(typing), Some((name, mut parts))) = (answer.typing(), split_call(question)) else {
            judged.unread.push(answer.id().to_string());
            continue;
        };
        if name == "extract"
            && let [single] = parts.as_slice()
            && let Some((field, source)) = single.split_once(" FROM ")
        {
            parts = vec![format!("'{field}'"), source.to_string()];
        }
        let (Some(parts), Some(first)) = (
            parts
                .iter()
                .map(|part| read(part))
                .collect::<Option<Vec<_>>>(),
            typing.tuples().first(),
        ) else {
            judged.unread.push(answer.id().to_string());
            continue;
        };
        judged.cells += 1;
        let mut modes: Vec<(&'static str, Verdict)> = Vec::new();
        for tuple in typing.tuples().iter().filter(|t| t.tuple == first.tuple) {
            for (ansi, mode) in [(true, "ansi"), (false, "legacy")] {
                if tuple.modes.covers(ansi) {
                    let call = call_for(typing, &parts, &tuple.tuple);
                    let windowed = question.contains(" OVER (");
                    let found = verdict(
                        lookup,
                        &name,
                        &call,
                        ansi,
                        windowed,
                        &tuple.answer,
                        &mut judged,
                    );
                    modes.push((mode, found));
                }
            }
        }
        if let [(_, Some(on)), (_, Some(off))] = modes.as_slice()
            && on == off
        {
            modes = vec![("both", Some(on.clone()))];
        }
        for (mode, found) in modes {
            let Some((field, engine, spark)) = found else {
                continue;
            };
            let function = name.to_lowercase();
            let cells = [set, answer.id(), mode, &function, field, &engine, &spark];
            judged.rows.insert(cells.map(escape).join("\t"));
        }
    }
    judged
}

pub fn generated_sets() -> Vec<(&'static str, AnswerSet)> {
    GENERATED
        .iter()
        .map(|set| (*set, load(&fixtures().join(set))))
        .collect()
}

fn lines<'a>(rows: impl Iterator<Item = &'a str>) -> String {
    let mut text = String::new();
    for row in rows {
        text.push_str(row);
        text.push('\n');
    }
    text
}

fn compare_with_file(file: &str, header: &str, rows: &BTreeSet<String>) {
    let path = fixtures().join(file);
    let text = lines(std::iter::once(header).chain(rows.iter().map(String::as_str)));
    if std::env::var_os(REWRITE).is_some() {
        std::fs::write(&path, &text).unwrap_or_else(|error| panic!("{file}: {error}"));
    }
    let stored_text =
        std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{file}: {error}"));
    let mut lines = stored_text.lines();
    assert_eq!(lines.next(), Some(header), "{file}: header");
    let stored: BTreeSet<String> = lines.map(str::to_string).collect();
    let missing: Vec<&String> = rows.difference(&stored).take(20).collect();
    let extra: Vec<&String> = stored.difference(rows).take(20).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "{file} differs from what the engine answers ({} rows now, {} stored); {REWRITE}=1 rewrites it\nnot stored:\n{missing:#?}\nno longer found:\n{extra:#?}",
        rows.len(),
        stored.len()
    );
}

#[test]
fn every_differing_cell_of_a_generated_set_is_a_row_of_the_stored_list() {
    let lookup = Assembled::new();
    let mut rows = BTreeSet::new();
    for (set, answers) in generated_sets() {
        let judged = judge_set(&lookup, set, answers.answers());
        eprintln!(
            "set {set}: {} cells, {} differing rows",
            judged.cells,
            judged.rows.len()
        );
        assert!(
            judged.unread.is_empty(),
            "set {set} unread: {:?}",
            judged.unread
        );
        assert!(
            judged.crashes.is_empty(),
            "set {set} crashes: {:?}",
            judged.crashes
        );
        assert!(
            judged.cells == answers.answers().len() && judged.cells > 0,
            "set {set}"
        );
        rows.extend(judged.rows);
    }
    compare_with_file("differences.tsv", HEADER, &rows);
}

#[test]
fn the_not_yet_count_of_every_function_in_every_set_is_stored() {
    let lookup = Assembled::new();
    let families = declared_families();
    let mut rows = BTreeSet::new();
    for (set, answers) in SETS.iter().zip(sets()) {
        let tally = run(&lookup, &families, answers.answers());
        rows.extend(
            tally
                .not_yet_by
                .iter()
                .map(|(name, count)| format!("{set}\t{name}\t{count}")),
        );
    }
    for (set, answers) in generated_sets() {
        let judged = judge_set(&lookup, set, answers.answers());
        rows.extend(
            judged
                .not_yet
                .iter()
                .map(|(name, count)| format!("{set}\t{name}\t{count}")),
        );
    }
    compare_with_file("not-yet.tsv", "set\tfunction\tcount", &rows);
}

#[test]
fn a_fresh_set_named_by_the_environment_is_compared_by_function_and_field() {
    let Some(prefix) = std::env::var_os("REPARK_FRESH_SET") else {
        return;
    };
    let prefix = PathBuf::from(prefix);
    let answers = load(&prefix);
    let judged = judge_set(&Assembled::new(), "fresh", answers.answers());
    let mut groups: BTreeMap<(String, String), (usize, String)> = BTreeMap::new();
    for row in &judged.rows {
        let fields: Vec<&str> = row.split('\t').collect();
        let group = groups
            .entry((fields[3].to_string(), fields[4].to_string()))
            .or_default();
        group.0 += 1;
        if group.1.is_empty() {
            group.1 = row.clone();
        }
    }
    let mut fields: BTreeMap<&str, usize> = BTreeMap::new();
    for ((_, field), (count, _)) in &groups {
        *fields.entry(field.as_str()).or_default() += count;
    }
    eprintln!(
        "fresh {}: {} cells, {} differing rows, by field {fields:?}",
        prefix.display(),
        judged.cells,
        judged.rows.len()
    );
    let report: Vec<String> = groups
        .iter()
        .map(|((function, field), (count, example))| {
            format!("{function}\t{field}\t{count}\t{example}")
        })
        .collect();
    let report = lines(report.iter().map(String::as_str));
    let path = PathBuf::from(format!("{}.groups.tsv", prefix.display()));
    std::fs::write(&path, report).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let rows = lines(judged.rows.iter().map(String::as_str));
    let path = PathBuf::from(format!("{}.differences.tsv", prefix.display()));
    std::fs::write(&path, rows).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert!(judged.unread.is_empty(), "unread: {:?}", judged.unread);
    assert!(judged.crashes.is_empty(), "crashes: {:?}", judged.crashes);
}
