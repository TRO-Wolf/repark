use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use repark_error::text::read_value;
use repark_plan_logical::{
    Expr, Plan, Project, ProjectItem, SetKind, Statement, Subquery, SubqueryKind,
};
use repark_testkit::stored::{Answer, AnswerSet};
use repark_types::{DataType, Field};

use crate::aggregated::{Seen, is_distinct, outer_uses, render, written};
use crate::composed::{
    Engine, compare_with_file, full_type, judge_all, lines, shape_of, world_cells,
};
use crate::sorted::raw_end;
use crate::support::fixture;
use crate::windowed::{Lines, hides, item_value, plan_lines_within, relation_columns, split_lines};
use repark_semantics_spark::SPARK_SUBQUERIES;

const FIELDS: [&str; 4] = ["items", "keys", "filters", "aggregates"];
const OUTER: &str = "outer reference";
const UNNAMED: &str = "(OuterReference)";
const DEEPEST: usize = 64;
const BETWEEN: &str = "(between (with ";
const DEFINED: &str = " (commonexpressiondef ";

pub fn subqueried() -> AnswerSet {
    AnswerSet::load(
        &fixture("subqueried.requests.txt"),
        &fixture("subqueried.answers.txt"),
    )
    .unwrap()
}

fn joined(lines: &Lines) -> String {
    FIELDS
        .iter()
        .zip(lines)
        .map(|(field, found)| format!("{field} [{}]", found.join("; ")))
        .collect::<Vec<_>>()
        .join(" ")
}

fn kind_word(kind: &SubqueryKind) -> &'static str {
    match kind {
        SubqueryKind::Scalar => "scalar",
        SubqueryKind::Exists => "exists",
        SubqueryKind::In { .. } => "in",
        SubqueryKind::Quantified { .. } => "quantified",
    }
}

type Found<'p> = (usize, &'p Plan, &'p Subquery);

fn collect<'p>(plan: &'p Plan, depth: usize, out: &mut Vec<Found<'p>>) {
    let mut nodes = vec![plan];
    while let Some(node) = nodes.pop() {
        let mut pending: Vec<&Expr> = node.expressions().into_iter().rev().collect();
        while let Some(expr) = pending.pop() {
            if let Expr::Subquery(subquery) = expr {
                out.push((depth, plan, subquery));
                if depth < DEEPEST {
                    collect(&subquery.plan, depth + 1, out);
                }
            }
            pending.extend(expr.children().into_iter().rev());
        }
        nodes.extend(node.inputs().into_iter().rev());
    }
}

fn grouped(plan: &Plan) -> bool {
    let mut current = plan;
    let mut parent = None;
    let mut selected = false;
    loop {
        let next = match current {
            Plan::Project(node) if !selected => {
                selected = !hides(node);
                &node.input
            }
            Plan::Filter(node) => &node.input,
            Plan::Sort(node) => &node.input,
            Plan::Limit(node) => &node.input,
            Plan::Aggregate(_) => return !is_distinct(current, parent),
            _ => return false,
        };
        parent = Some(current);
        current = next;
    }
}

fn level_lines(plan: &Plan, base: Seen) -> Lines {
    let mut lines = plan_lines_within(plan, base);
    if grouped(plan) {
        lines[0].clear();
    }
    if let Plan::SetOperation(node) = plan
        && node.distinct
        && node.kind == SetKind::Union
    {
        lines[1].push("(distinct)".to_string());
    }
    lines
}

fn converts(top: &Project) -> bool {
    let below = top.input.shows();
    below.len() == top.items.len()
        && top
            .items
            .iter()
            .any(|item| matches!(item, ProjectItem::Define(_)))
        && top.items.iter().zip(&below).all(|(item, shown)| match item {
            ProjectItem::Keep(reference) => reference.id == shown.id,
            ProjectItem::Define(definition) => matches!(
                &definition.value,
                Expr::Cast(cast) if matches!(cast.input.as_ref(), Expr::Column(column) if column.id == shown.id)
            ),
        })
}

fn inner_lines(subquery: &Subquery, base: Seen) -> Lines {
    if let (SubqueryKind::In { .. }, Plan::Project(top)) = (&subquery.kind, subquery.plan.as_ref())
        && converts(top)
    {
        let seen = base.clone();
        let mut lines = level_lines(&top.input, base);
        let columns = relation_columns(&top.input);
        let mut items: Vec<String> = top
            .items
            .iter()
            .map(|item| written(&render(&item_value(item), &columns, &seen)))
            .collect();
        items.append(&mut lines[0]);
        lines[0] = items;
        return lines;
    }
    level_lines(&subquery.plan, base)
}

fn outers(found: &[String]) -> String {
    if found.is_empty() {
        return String::new();
    }
    format!(" outers [{}]", found.join("; "))
}

fn read_once(subject: &str) -> bool {
    let column = subject
        .strip_prefix("(outer ")
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or(subject);
    column
        .strip_prefix("(col ")
        .and_then(|rest| rest.strip_suffix(')'))
        .is_some_and(|at| at.parse::<usize>().is_ok())
}

fn unfold(chars: &[char], at: usize) -> Option<(usize, String)> {
    let body_start = at + BETWEEN.len();
    if chars.get(body_start) != Some(&'(') {
        return None;
    }
    let body_end = raw_end(chars, body_start + 1);
    let defined: Vec<char> = DEFINED.chars().collect();
    let subject_start = body_end + 1 + defined.len();
    if !chars.get(body_end + 1..)?.starts_with(&defined) || chars.get(subject_start) != Some(&'(') {
        return None;
    }
    let subject_end = raw_end(chars, subject_start + 1);
    let subject: String = chars.get(subject_start..=subject_end)?.iter().collect();
    let tail: String = chars
        .get(subject_end + 1..subject_end + 4)?
        .iter()
        .collect();
    if tail != ")))" || !read_once(&subject) {
        return None;
    }
    let body: String = chars.get(body_start..=body_end)?.iter().collect();
    Some((
        subject_end + 4,
        body.replace("(commonexpressionref)", &subject),
    ))
}

fn fused(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mark: Vec<char> = BETWEEN.chars().collect();
    let mut out = String::new();
    let mut at = 0;
    while let Some(&found) = chars.get(at) {
        if chars[at..].starts_with(&mark)
            && let Some((end, body)) = unfold(&chars, at)
        {
            out.push_str(&body);
            at = end;
        } else {
            out.push(found);
            at += 1;
        }
    }
    out
}

fn outer_texts(level: &Plan, subquery: &Subquery) -> (Vec<String>, Seen) {
    let columns = relation_columns(level);
    let mut seen = Seen::with_targets();
    let mut texts = Vec::new();
    for id in outer_uses(&subquery.plan) {
        let text = match columns.iter().position(|found| *found == id) {
            Some(at) => format!("(col {at})"),
            None => "(attribute ?)".to_string(),
        };
        seen.insert(id, text.clone());
        texts.push(written(&text));
    }
    (texts, seen)
}

fn engine_records(statement: &Statement) -> Vec<String> {
    let Statement::Query(query) = statement else {
        return Vec::new();
    };
    let mut found = Vec::new();
    collect(&query.input, 1, &mut found);
    let mut records: Vec<String> = found
        .into_iter()
        .map(|(depth, level, subquery)| {
            let (outer, base) = outer_texts(level, subquery);
            let columns: Vec<String> = subquery
                .plan
                .shows()
                .iter()
                .map(|shown| format!("{} {}", full_type(shown.data_type), shown.nullable))
                .collect();
            format!(
                "{depth} {} {} {} outer {} columns [{}]{} {}",
                kind_word(&subquery.kind),
                full_type(&subquery.data_type),
                subquery.nullable,
                outer.len(),
                columns.join("; "),
                outers(&outer),
                joined(&inner_lines(subquery, base))
            )
        })
        .collect();
    records.sort();
    records
}

struct Pending {
    head: String,
    columns: Vec<String>,
    outer: Vec<String>,
    bound: Vec<String>,
    filters: Vec<String>,
}

impl Pending {
    fn finish(self) -> String {
        let lines = split_lines(self.bound.iter(), &self.filters)
            .map(|field| field.iter().map(|line| fused(line)).collect());
        format!(
            "{} columns [{}]{} {}",
            self.head,
            self.columns.join("; "),
            outers(&self.outer),
            joined(&lines)
        )
    }
}

fn header(depth: &str, rest: &str) -> Option<String> {
    let (kind, rest) = rest.split_once(' ')?;
    let (rest, outer) = rest.rsplit_once(" outer ")?;
    let (shown, nullable) = rest.rsplit_once(' ')?;
    let data_type: DataType = read_value(shown).ok()?;
    Some(format!(
        "{depth} {kind} {} {nullable} outer {outer}",
        full_type(&data_type)
    ))
}

fn spark_records(bound: &[String]) -> (Vec<String>, Vec<String>) {
    let mut outer = Vec::new();
    let mut records = Vec::new();
    let mut pending: Option<Pending> = None;
    for line in bound {
        let Some(body) = line
            .strip_prefix("(subquery ")
            .and_then(|rest| rest.strip_suffix(')'))
        else {
            outer.push(line.clone());
            continue;
        };
        let (depth, rest) = body.split_once(' ').unwrap_or((body, ""));
        let (word, text) = rest.split_once(' ').unwrap_or((rest, ""));
        match word {
            "column" => {
                if let (Some(open), Ok(field)) = (pending.as_mut(), read_value::<Field>(text)) {
                    open.columns.push(format!(
                        "{} {}",
                        full_type(field.data_type()),
                        field.nullable()
                    ));
                }
            }
            "outer" => pending
                .iter_mut()
                .for_each(|open| open.outer.push(written(text))),
            "bound" => pending
                .iter_mut()
                .for_each(|open| open.bound.push(text.to_string())),
            "where" => pending
                .iter_mut()
                .for_each(|open| open.filters.push(text.to_string())),
            _ => {
                records.extend(pending.take().map(Pending::finish));
                pending = Some(Pending {
                    head: header(depth, rest).unwrap_or_else(|| body.to_string()),
                    columns: Vec::new(),
                    outer: Vec::new(),
                    bound: Vec::new(),
                    filters: Vec::new(),
                });
            }
        }
    }
    records.extend(pending.map(Pending::finish));
    records.sort();
    (outer, records)
}

#[derive(Default)]
pub struct Subqueried {
    pub rows: BTreeSet<String>,
    pub crashes: Vec<String>,
    pub tally: BTreeMap<String, [usize; 3]>,
    pub outer: [usize; 3],
}

fn unnamed_outer(record: &str) -> String {
    let mut text = record.to_string();
    if let Some(start) = text.find(" outers [")
        && let Some(end) = text[start..].find(']')
    {
        text.replace_range(start..=start + end, "");
    }
    let mut out = String::new();
    let mut rest = text.as_str();
    while let Some(at) = rest.find("(outer (") {
        out.push_str(&rest[..at]);
        let after = &rest[at + "(outer ".len()..];
        let inner = after.find(')').map_or(after.len(), |end| end + 1);
        out.push_str("(outerreference)");
        rest = after.get(inner + 1..).unwrap_or("");
    }
    out.push_str(rest);
    out
}

fn binding_rows(answer: &Answer, statement: &Statement, shape: &str) -> Vec<String> {
    let Ok(binding) = answer.binding() else {
        return Vec::new();
    };
    let (outer, spark) = spark_records(binding.bound());
    let spark_lines = split_lines(outer.iter(), binding.filters());
    let mine_lines = match statement {
        Statement::Query(query) => level_lines(&query.input, Seen::with_targets()),
        _ => Lines::default(),
    };
    let mut mine = engine_records(statement);
    if binding.bound().iter().any(|line| line.contains(UNNAMED)) {
        mine = mine.iter().map(String::as_str).map(unnamed_outer).collect();
        mine.sort();
    }
    let mut rows = Vec::new();
    for (at, field) in FIELDS.iter().enumerate() {
        if mine_lines[at] != spark_lines[at] {
            rows.push(format!(
                "{}\t{shape}\tbinding\t{field}\t{}\t{}",
                answer.id(),
                mine_lines[at].join("; "),
                spark_lines[at].join("; ")
            ));
        }
    }
    if mine != spark {
        rows.push(format!(
            "{}\t{shape}\tbinding\tsubqueries\t{}\t{}",
            answer.id(),
            mine.join(" || "),
            spark.join(" || ")
        ));
    }
    rows
}

fn spark_outer(answer: &Answer) -> bool {
    answer.binding().is_ok_and(|binding| {
        binding.bound().iter().any(|line| {
            line.strip_prefix("(subquery ")
                .and_then(|body| body.strip_suffix(')'))
                .and_then(|body| body.rsplit_once(" outer "))
                .is_some_and(|(_, count)| count.parse::<usize>().is_ok_and(|n| n > 0))
        })
    })
}

fn falls_back_by_outer(row: &str) -> bool {
    row.split('\t').any(|field| {
        field
            .strip_prefix("not yet: ")
            .is_some_and(|name| name.contains(OUTER))
    })
}

pub fn judge_subqueried<'a>(
    engine: &Engine,
    answers: impl IntoIterator<Item = &'a Answer>,
) -> Subqueried {
    let mut judged = Subqueried::default();
    for answer in answers {
        let shape = shape_of(answer.id());
        let one = judge_all(engine, [answer]);
        judged.crashes.extend(one.crashes.iter().cloned());
        if !one.crashes.is_empty() {
            continue;
        }
        let counts = judged.tally.entry(shape.clone()).or_default();
        let mut rows = one.rows;
        let bound = engine.bind(answer);
        if spark_outer(answer) {
            judged.outer[0] += 1;
            if rows.iter().any(|row| falls_back_by_outer(row)) {
                judged.outer[1] += 1;
            }
            if matches!(bound, Ok(Ok(_))) {
                judged.outer[2] += 1;
            }
        }
        if rows.is_empty()
            && !answer.is_refused()
            && let Ok(Ok(statement)) = bound
        {
            rows.extend(binding_rows(answer, &statement, &shape));
        }
        let [equal, refused, _] = one.tally.values().next().copied().unwrap_or_default();
        if rows.is_empty() {
            counts[0] += equal;
            counts[1] += refused;
        } else {
            counts[2] += 1;
        }
        judged.rows.extend(rows);
    }
    judged
}

#[test]
fn every_subqueried_cell_is_equal_to_spark_or_a_stored_difference() {
    let set = subqueried();
    let engine = Engine::new(&world_cells(&set));
    let judged = judge_subqueried(&engine, set.answers());
    for (shape, [equal, refused, differ]) in &judged.tally {
        eprintln!("subqueried {shape}: equal {equal} refused-equal {refused} differ {differ}");
    }
    eprintln!(
        "outer references: {} cells, {} refused by name, {} bound",
        judged.outer[0], judged.outer[1], judged.outer[2]
    );
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
    let cells: usize = judged.tally.values().map(|c| c[0] + c[1] + c[2]).sum();
    assert_eq!(cells, set.answers().len());
    assert_eq!(judged.outer, [63, 14, 41]);
    compare_with_file(&fixture("subqueried.differences.tsv"), &judged.rows);
}

#[test]
fn a_fresh_subqueried_set_named_by_the_environment_is_compared_by_field() {
    let Some(prefix) = std::env::var_os("REPARK_SUBQUERIED_FRESH") else {
        return;
    };
    let prefix = PathBuf::from(prefix);
    let with = |end: &str| PathBuf::from(format!("{}{end}", prefix.display()));
    let set = AnswerSet::load(&with(".requests.txt"), &with(".answers.txt")).unwrap();
    let stored = subqueried();
    let mut worlds = world_cells(&stored);
    worlds.extend(world_cells(&set));
    let engine = Engine::new(&worlds);
    let judged = judge_subqueried(&engine, set.answers());
    let mut by_field: BTreeMap<String, usize> = BTreeMap::new();
    for row in &judged.rows {
        let fields: Vec<&str> = row.split('\t').collect();
        *by_field
            .entry(format!("{} {} {}", fields[1], fields[2], fields[3]))
            .or_default() += 1;
    }
    eprintln!(
        "fresh {}: {} cells, {} rows, crashes {}, outer {:?}, by shape kind field {by_field:#?}",
        prefix.display(),
        set.answers().len(),
        judged.rows.len(),
        judged.crashes.len(),
        judged.outer
    );
    std::fs::write(
        with(".differences.tsv"),
        lines(judged.rows.iter().map(String::as_str)),
    )
    .unwrap();
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
}

#[test]
fn every_subquery_rule_cites_a_subqueried_cell_that_agrees() {
    let set = subqueried();
    let engine = Engine::new(&world_cells(&set));
    let mut wanted: Vec<&str> = Vec::new();
    for cited in [
        SPARK_SUBQUERIES.placements.cells,
        SPARK_SUBQUERIES.columns.cells,
        SPARK_SUBQUERIES.arity.cells,
        SPARK_SUBQUERIES.types.cells,
    ] {
        assert!(!cited.is_empty());
        wanted.extend(cited.iter().copied());
    }
    let found: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| wanted.contains(&answer.id()))
        .collect();
    assert_eq!(found.len(), wanted.len(), "a cited cell is missing");
    let judged = judge_subqueried(&engine, found);
    let condition_rows: Vec<&String> = judged
        .rows
        .iter()
        .filter(|row| !row.contains("\terror text\t"))
        .collect();
    assert!(condition_rows.is_empty(), "{condition_rows:#?}");
}

#[test]
fn a_subquery_nested_two_hundred_deep_ends_in_an_answer_or_a_named_refusal() {
    let set = subqueried();
    let engine = Engine::new(&world_cells(&set));
    let Some(plain) = set
        .answers()
        .iter()
        .find(|answer| answer.request().question() == "SELECT (SELECT (SELECT (SELECT 1)))")
    else {
        panic!("the three-deep cell is missing");
    };
    for depth in [3, 40, 200] {
        let text = format!("SELECT {}1{}", "(SELECT ".repeat(depth), ")".repeat(depth));
        let bound = engine.bind_text(plain, &text);
        match bound {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => assert!(
                crate::support::is_not_yet(&error)
                    || error.condition() != repark_error::Condition::InternalError,
                "{depth}: {}",
                error.message()
            ),
            Err(crash) => panic!("{depth}: {crash}"),
        }
    }
}
