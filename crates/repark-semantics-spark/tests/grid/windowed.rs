use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use repark_plan_logical::{
    AggregateCall, ColumnId, Expr, FrameBound, FrameUnit, Plan, Project, ProjectItem, Statement,
    WindowCall, WindowFunction,
};
use repark_testkit::stored::{Answer, AnswerSet};

use crate::aggregated::{Seen, call_parts, calls, headed, is_distinct, render, written};
use crate::composed::{Engine, compare_with_file, judge_all, lines, shape_of, world_cells};
use crate::joined::walk;
use crate::support::fixture;
use repark_semantics_spark::{SPARK_AGGREGATES, SPARK_WINDOWS};
use repark_types::Scalar;

pub fn windowed() -> AnswerSet {
    AnswerSet::load(
        &fixture("windowed.requests.txt"),
        &fixture("windowed.answers.txt"),
    )
    .unwrap()
}

const FIELDS: [&str; 4] = ["items", "keys", "filters", "aggregates"];
const RANKED: [&str; 3] = ["rank", "dense_rank", "percent_rank"];
const OFFSETS: [&str; 2] = ["lag", "lead"];
const WRONG_COMPARISON: &str = "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON";

pub type Lines = [Vec<String>; 4];

pub fn hides(project: &Project) -> bool {
    let mut current = project.input.as_ref();
    loop {
        current = match current {
            Plan::Sort(node) => &node.input,
            Plan::Filter(node) => &node.input,
            Plan::Limit(node) => &node.input,
            Plan::Project(below) => {
                return below.items.len() > project.items.len()
                    && project
                        .items
                        .iter()
                        .all(|kept| below.items.iter().any(|shown| shown.id() == kept.id()));
            }
            _ => return false,
        };
    }
}

fn chain(plan: &Plan) -> (Vec<&Plan>, &Plan) {
    let mut nodes: Vec<&Plan> = Vec::new();
    let mut current = plan;
    let mut selected = false;
    let mut below = false;
    loop {
        let parent = nodes.last().copied();
        let next = match current {
            Plan::Filter(node) => &node.input,
            Plan::Sort(node) if !below => &node.input,
            Plan::Limit(node) if !below => &node.input,
            Plan::Project(node) if !selected && !below => {
                selected = !hides(node);
                &node.input
            }
            Plan::Window(node) if selected => {
                below = true;
                &node.input
            }
            Plan::Aggregate(node) if !selected && is_distinct(current, parent) => &node.input,
            Plan::Aggregate(node) if selected && !matches!(parent, Some(Plan::Aggregate(_))) => {
                below = true;
                &node.input
            }
            _ => return (nodes, current),
        };
        nodes.push(current);
        current = next;
    }
}

pub fn item_value(item: &ProjectItem) -> Expr {
    match item {
        ProjectItem::Keep(reference) => Expr::Column(reference.clone()),
        ProjectItem::Define(definition) => definition.value.clone(),
    }
}

fn aggregate_text(call: &AggregateCall, columns: &[ColumnId], seen: &Seen) -> String {
    let name = call.signature.id().name();
    let shown = if SPARK_AGGREGATES.spelled.rule.1.contains(&name) {
        1
    } else {
        usize::MAX
    };
    let parts = call
        .arguments
        .iter()
        .take(shown)
        .map(|argument| render(argument, columns, seen))
        .collect();
    let mode = if call.distinct { "distinct" } else { "all" };
    headed(&format!("aggregate {name} {mode}"), parts)
}

fn bound_text(bound: &FrameBound, columns: &[ColumnId], seen: &Seen) -> String {
    match bound {
        FrameBound::UnboundedPreceding => "unboundedpreceding".to_string(),
        FrameBound::CurrentRow => "currentrow".to_string(),
        FrameBound::UnboundedFollowing => "unboundedfollowing".to_string(),
        FrameBound::Preceding(value) | FrameBound::Following(value) => render(value, columns, seen),
    }
}

pub fn window_text(call: &WindowCall, columns: &[ColumnId], seen: &Seen) -> String {
    let inner = |value: &Expr| render(value, columns, seen);
    let head = match &call.function {
        WindowFunction::Aggregate(aggregate) => aggregate_text(aggregate, columns, seen),
        WindowFunction::Window(function) => {
            let name = function.signature.id().name();
            let mut parts: Vec<String> = function.arguments.iter().map(inner).collect();
            if RANKED.contains(&name) {
                parts.extend(call.order.iter().map(|key| inner(&key.value)));
            }
            if OFFSETS.contains(&name) {
                for filler in ["(lit 1)", "(lit NULL)"]
                    .iter()
                    .skip(parts.len().saturating_sub(1))
                {
                    parts.push((*filler).to_string());
                }
            }
            let flagged = SPARK_WINDOWS.null_flag.rule.iter();
            if let Some((_, at)) = flagged.into_iter().find(|(found, _)| *found == name) {
                parts.truncate(*at);
            }
            headed(name, parts)
        }
    };
    let partition = headed("partition", call.partition.iter().map(inner).collect());
    let mut all = vec![head, partition];
    for key in &call.order {
        all.push(format!(
            "(order {} {} {})",
            if key.ascending { "asc" } else { "desc" },
            if key.nulls_first {
                "nulls_first"
            } else {
                "nulls_last"
            },
            inner(&key.value)
        ));
    }
    let unit = match call.frame.unit {
        FrameUnit::Rows => "rows",
        FrameUnit::Range => "range",
    };
    all.push(format!(
        "(frame {unit} {} {})",
        bound_text(&call.frame.start, columns, seen),
        bound_text(&call.frame.end, columns, seen)
    ));
    headed("window", all)
}

fn seen_of(nodes: &[&Plan], through: &[&ProjectItem], columns: &[ColumnId], base: Seen) -> Seen {
    let mut seen = base;
    for item in through.iter().rev() {
        if let ProjectItem::Define(definition) = item {
            let text = render(&definition.value, columns, &seen);
            seen.insert(definition.column.id, text);
        }
    }
    for node in nodes.iter().rev() {
        match node {
            Plan::Project(project) => {
                for item in &project.items {
                    if let ProjectItem::Define(definition) = item {
                        let text = render(&definition.value, columns, &seen);
                        seen.insert(definition.column.id, text);
                    }
                }
            }
            Plan::Aggregate(aggregate) => {
                for item in &aggregate.keys {
                    if let ProjectItem::Define(definition) = item {
                        let text = render(&definition.value, columns, &seen);
                        seen.insert(definition.column.id, text);
                    }
                }
                for definition in &aggregate.aggregates {
                    let (name, parts) = call_parts(definition, columns, &seen);
                    let call = headed("AggregateExpression", vec![headed(&name, parts)]);
                    seen.insert(definition.column.id, call);
                }
            }
            Plan::Window(window) => {
                for definition in &window.functions {
                    let text = window_text(&definition.call, columns, &seen);
                    seen.insert(definition.column.id, text);
                }
            }
            _ => {}
        }
    }
    seen
}

pub fn engine_lines(statement: &Statement) -> Lines {
    let Statement::Query(query) = statement else {
        return Lines::default();
    };
    plan_lines(&query.input)
}

pub fn relation_columns(plan: &Plan) -> Vec<ColumnId> {
    let (_, relation) = chain(plan);
    walk(relation, &mut Vec::new(), &mut Vec::new())
}

pub fn plan_lines(plan: &Plan) -> Lines {
    plan_lines_within(plan, Seen::with_targets())
}

pub fn plan_lines_within(plan: &Plan, base: Seen) -> Lines {
    let (nodes, relation) = chain(plan);
    let mut joins = Vec::new();
    let mut through = Vec::new();
    let columns = walk(relation, &mut joins, &mut through);
    let seen = seen_of(&nodes, &through, &columns, base);
    let mut out = Lines::default();
    let mut aggregates = Vec::new();
    let mut projected = false;
    for (at, node) in nodes.iter().enumerate() {
        let parent = at
            .checked_sub(1)
            .and_then(|above| nodes.get(above))
            .copied();
        match node {
            Plan::Project(project) if !projected => {
                projected = true;
                out[0].extend(
                    project
                        .items
                        .iter()
                        .map(|item| written(&render(&item_value(item), &columns, &seen))),
                );
            }
            Plan::Sort(sort) => {
                for key in &sort.keys {
                    out[1].push(written(&format!(
                        "(order {} {} {})",
                        if key.ascending { "asc" } else { "desc" },
                        if key.nulls_first {
                            "nulls_first"
                        } else {
                            "nulls_last"
                        },
                        render(&key.value, &columns, &seen)
                    )));
                }
            }
            Plan::Aggregate(_) if is_distinct(node, parent) && !projected => {
                out[1].push("(distinct)".to_string());
            }
            Plan::Aggregate(aggregate) => {
                for definition in &aggregate.aggregates {
                    let (name, parts) = call_parts(definition, &columns, &seen);
                    let mode = if definition.call.distinct {
                        "distinct"
                    } else {
                        "all"
                    };
                    aggregates.push(headed(&format!("aggregate {name} {mode}"), parts));
                }
                for key in &aggregate.keys {
                    let text = render(&item_value(key), &columns, &seen);
                    out[1].push(written(&format!("(group {text})")));
                }
            }
            Plan::Filter(filter) => {
                out[2].push(written(&render(&filter.condition, &columns, &seen)));
            }
            _ => {}
        }
    }
    out[3] = calls(aggregates.iter().map(String::as_str));
    out
}

pub fn spark_lines(answer: &Answer) -> Lines {
    let Ok(binding) = answer.binding() else {
        return Lines::default();
    };
    split_lines(binding.bound().iter(), binding.filters())
}

pub fn split_lines<'a>(bound: impl Iterator<Item = &'a String>, filters: &[String]) -> Lines {
    let mut out = Lines::default();
    let mut aggregates = Vec::new();
    for line in bound {
        if line.starts_with("(order ") || line.starts_with("(group ") || line == "(distinct)" {
            out[1].push(written(line));
        } else if line.starts_with("(aggregate ") {
            aggregates.push(line.as_str());
        } else if !line.starts_with("(join ") {
            out[0].push(written(line));
        }
    }
    out[2] = filters.iter().map(|line| written(line)).collect();
    out[3] = calls(aggregates.into_iter());
    out
}

fn holds_window(lines: &Lines) -> bool {
    lines.iter().flatten().any(|line| line.contains("(window "))
}

#[derive(Default)]
pub struct Windowed {
    pub rows: BTreeSet<String>,
    pub crashes: Vec<String>,
    pub tally: BTreeMap<String, [usize; 3]>,
}

pub fn judge_windowed<'a>(
    engine: &Engine,
    answers: impl IntoIterator<Item = &'a Answer>,
) -> Windowed {
    let mut judged = Windowed::default();
    for answer in answers {
        let shape = shape_of(answer.id());
        let one = judge_all(engine, [answer]);
        judged.crashes.extend(one.crashes.iter().cloned());
        if !one.crashes.is_empty() {
            continue;
        }
        let counts = judged.tally.entry(shape.clone()).or_default();
        let mut rows = one.rows;
        if rows.is_empty()
            && !answer.is_refused()
            && let Ok(Ok(statement)) = engine.bind(answer)
        {
            let mine = engine_lines(&statement);
            let spark = spark_lines(answer);
            if holds_window(&mine) || holds_window(&spark) {
                for (at, field) in FIELDS.iter().enumerate() {
                    if mine[at] != spark[at] {
                        rows.insert(format!(
                            "{}\t{shape}\tbinding\t{field}\t{}\t{}",
                            answer.id(),
                            mine[at].join("; "),
                            spark[at].join("; ")
                        ));
                    }
                }
            }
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
fn every_windowed_cell_is_equal_to_spark_or_a_stored_difference() {
    let set = windowed();
    let engine = Engine::new(&world_cells(&set));
    let judged = judge_windowed(&engine, set.answers());
    for (shape, [equal, refused, differ]) in &judged.tally {
        eprintln!("windowed {shape}: equal {equal} refused-equal {refused} differ {differ}");
    }
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
    let cells: usize = judged.tally.values().map(|c| c[0] + c[1] + c[2]).sum();
    assert_eq!(cells, set.answers().len());
    compare_with_file(&fixture("windowed.differences.tsv"), &judged.rows);
}

#[test]
fn a_fresh_windowed_set_named_by_the_environment_is_compared_by_field() {
    let Some(prefix) = std::env::var_os("REPARK_WINDOWED_FRESH") else {
        return;
    };
    let prefix = PathBuf::from(prefix);
    let with = |end: &str| PathBuf::from(format!("{}{end}", prefix.display()));
    let set = AnswerSet::load(&with(".requests.txt"), &with(".answers.txt")).unwrap();
    let stored = windowed();
    let mut worlds = world_cells(&stored);
    worlds.extend(world_cells(&set));
    let engine = Engine::new(&worlds);
    let judged = judge_windowed(&engine, set.answers());
    let mut by_field: BTreeMap<String, usize> = BTreeMap::new();
    for row in &judged.rows {
        let fields: Vec<&str> = row.split('\t').collect();
        *by_field
            .entry(format!("{} {} {}", fields[1], fields[2], fields[3]))
            .or_default() += 1;
    }
    eprintln!(
        "fresh {}: {} cells, {} rows, crashes {}, by shape kind field {by_field:#?}",
        prefix.display(),
        set.answers().len(),
        judged.rows.len(),
        judged.crashes.len()
    );
    std::fs::write(
        with(".differences.tsv"),
        lines(judged.rows.iter().map(String::as_str)),
    )
    .unwrap();
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
}

fn chosen<'a>(set: &'a AnswerSet, cells: &[&str]) -> Vec<&'a Answer> {
    let found: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| cells.contains(&answer.id()))
        .collect();
    assert_eq!(found.len(), cells.len(), "a cited cell is missing");
    found
}

#[test]
fn every_window_rule_cites_a_windowed_cell_that_agrees() {
    let set = windowed();
    let engine = Engine::new(&world_cells(&set));
    let mut wanted: Vec<&str> = Vec::new();
    for cited in [
        SPARK_WINDOWS.ordered.cells,
        SPARK_WINDOWS.unordered.cells,
        SPARK_WINDOWS.fixed.cells,
        SPARK_WINDOWS.takes_order.cells,
        SPARK_WINDOWS.range_kept.cells,
    ] {
        assert!(!cited.is_empty());
        wanted.extend(cited.iter().copied());
    }
    wanted.extend(["a3e.s1.calls172", "a3e.s1.functions22"]);
    wanted.sort_unstable();
    wanted.dedup();
    let judged = judge_windowed(&engine, chosen(&set, &wanted));
    assert!(judged.crashes.is_empty(), "{:?}", judged.crashes);
    assert!(judged.rows.is_empty(), "{:#?}", judged.rows);
}

#[test]
fn an_ignore_nulls_clause_sets_the_flag_argument_the_rule_names() {
    let set = windowed();
    let engine = Engine::new(&world_cells(&set));
    for answer in chosen(&set, SPARK_WINDOWS.null_flag.cells) {
        let Ok(Ok(Statement::Query(query))) = engine.bind(answer) else {
            panic!("{} is not bound", answer.id());
        };
        let (nodes, _) = chain(&query.input);
        let calls: Vec<&WindowCall> = nodes
            .iter()
            .filter_map(|node| match node {
                Plan::Window(window) => Some(window.functions.iter().map(|def| &def.call)),
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(calls.len(), 1, "{}", answer.id());
        let (name, arguments) = match &calls[0].function {
            WindowFunction::Aggregate(call) => (call.signature.id().name(), &call.arguments),
            WindowFunction::Window(call) => (call.signature.id().name(), &call.arguments),
        };
        let at = repark_analyzer::WindowRules::null_flag(&SPARK_WINDOWS, name);
        let flag = at.and_then(|at| arguments.get(at));
        assert!(
            matches!(flag, Some(Expr::Literal(Scalar::Boolean(true)))),
            "{}: {name} {at:?}",
            answer.id()
        );
    }
}

#[test]
fn a_window_spark_refuses_is_refused_with_its_condition() {
    let set = windowed();
    let engine = Engine::new(&world_cells(&set));
    for (cell, condition) in [
        ("a3e.s1.places316", "_LEGACY_ERROR_TEMP_1034"),
        (
            "a3e.s1.ranges1628",
            "DATATYPE_MISMATCH.RANGE_FRAME_MULTI_ORDER",
        ),
        ("a3e.s1.fixed309", "_LEGACY_ERROR_TEMP_1036"),
        (
            "a3e.s1.specs174",
            "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW",
        ),
        ("a3e.s1.checked1657", WRONG_COMPARISON),
        ("a3e.s1.checked1668", WRONG_COMPARISON),
        ("a3e.s1.checked1681", WRONG_COMPARISON),
        ("a3e.s1.checked1689", WRONG_COMPARISON),
        ("a3e.s1.checked1692", WRONG_COMPARISON),
    ] {
        let answer = chosen(&set, &[cell])[0];
        let spark = answer
            .error()
            .unwrap()
            .condition_name()
            .unwrap()
            .to_string();
        assert_eq!(spark, condition, "{cell}");
        let error = engine.bind(answer).unwrap().unwrap_err();
        let construct = error.parameter("construct").unwrap_or_default();
        assert!(
            error.condition().name() == condition || construct.contains(condition),
            "{cell}: {}",
            error.message()
        );
    }
}

#[test]
fn one_function_under_two_windows_is_bound_to_two_columns() {
    let set = windowed();
    let engine = Engine::new(&world_cells(&set));
    let twice: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| shape_of(answer.id()) == "twice")
        .collect();
    assert_eq!(twice.len(), 18);
    for answer in twice {
        let Ok(Ok(Statement::Query(query))) = engine.bind(answer) else {
            panic!("{} is not bound", answer.id());
        };
        let (nodes, _) = chain(&query.input);
        let columns: usize = nodes
            .iter()
            .map(|node| match node {
                Plan::Window(window) => window.functions.len(),
                _ => 0,
            })
            .sum();
        let windows: BTreeSet<String> = spark_lines(answer)[0].iter().cloned().collect();
        assert_eq!(columns, windows.len(), "{}", answer.id());
    }
}
