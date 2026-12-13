use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use repark_error::text::print_value;
use repark_plan_logical::{ColumnId, Expr, Generate, Plan, ProjectItem, Statement};
use repark_semantics_spark::SPARK_GENERATORS;
use repark_testkit::stored::{Answer, AnswerSet};
use repark_types::Scalar;

use crate::aggregated::{Seen, call_parts, headed, render, written};
use crate::composed::{
    Engine, Judged, compare_with_file, composed, judge_all, lines, shape_of, world_cells,
};
use crate::support::fixture;
use crate::windowed::window_text;

const FIELDS: [&str; 3] = ["items", "generators", "filters"];
const SET_ASIDE: [&str; 6] = [
    "(order ",
    "(group ",
    "(aggregate ",
    "(join ",
    "(distinct)",
    "(subquery ",
];

type Lines = [Vec<String>; 3];

pub fn generated() -> AnswerSet {
    AnswerSet::load(
        &fixture("generated.requests.txt"),
        &fixture("generated.answers.txt"),
    )
    .unwrap()
}

fn class_of(function: &str) -> &str {
    match function.trim_end_matches("_outer") {
        "explode" => "Explode",
        "posexplode" => "PosExplode",
        "json_tuple" => "JsonTuple",
        "inline" => "Inline",
        "stack" => "Stack",
        other => other,
    }
}

fn whole(value: &Expr) -> Option<i64> {
    match value {
        Expr::Literal(Scalar::Long(found)) => Some(*found),
        Expr::Literal(Scalar::Integer(found)) => Some(i64::from(*found)),
        _ => None,
    }
}

fn generate_line(node: &Generate, columns: &[ColumnId], seen: &Seen) -> String {
    let name = node.call.signature.id().name();
    if name == "range" {
        let values: Vec<String> = node
            .call
            .arguments
            .iter()
            .map(|value| whole(value).map_or_else(|| "?".to_string(), |found| found.to_string()))
            .collect();
        let slices = values.get(3).cloned().unwrap_or_else(|| "none".to_string());
        let shown = values
            .get(..3)
            .map(|three| three.join(" "))
            .unwrap_or_default();
        return format!("(range {shown} {slices})");
    }
    let mut parts = vec![
        "generate".to_string(),
        class_of(name).to_string(),
        if node.outer { "outer" } else { "inner" }.to_string(),
    ];
    parts.extend(
        node.call
            .arguments
            .iter()
            .map(|argument| render(argument, columns, seen)),
    );
    for column in &node.columns {
        let typed = print_value(&column.data_type).unwrap_or_default();
        let typed = typed.trim_end();
        parts.push(format!(
            "(output {} {typed} {})",
            column.label, column.nullable
        ));
    }
    written(&format!("({})", parts.join(" ")))
}

fn chain(plan: &Plan) -> (Vec<&Plan>, &Plan) {
    let mut nodes: Vec<&Plan> = Vec::new();
    let mut current = plan;
    loop {
        let under = matches!(
            nodes.last().copied(),
            Some(Plan::Project(_) | Plan::Generate(_))
        );
        let next = match current {
            Plan::Project(_) if under => return (nodes, current),
            Plan::Project(node) => &node.input,
            Plan::Filter(node) => &node.input,
            Plan::Sort(node) => &node.input,
            Plan::Limit(node) => &node.input,
            Plan::Aggregate(node) => &node.input,
            Plan::Window(node) => &node.input,
            Plan::Generate(node) => &node.input,
            _ => return (nodes, current),
        };
        nodes.push(current);
        current = next;
    }
}

fn leaf(plan: &Plan) -> Option<&Generate> {
    let mut current = plan;
    loop {
        current = match current {
            Plan::Generate(node) => return Some(node),
            Plan::Project(node) => &node.input,
            _ => return None,
        };
    }
}

fn relation<'p>(plan: &'p Plan, leaves: &mut Vec<&'p Generate>) -> Vec<ColumnId> {
    if let Plan::Join(join) = plan {
        let mut ids = relation(&join.left, leaves);
        ids.extend(relation(&join.right, leaves));
        return ids;
    }
    leaves.extend(leaf(plan));
    plan.shows().iter().map(|shown| shown.id).collect()
}

fn item_value(item: &ProjectItem) -> Expr {
    match item {
        ProjectItem::Keep(reference) => Expr::Column(reference.clone()),
        ProjectItem::Define(definition) => definition.value.clone(),
    }
}

pub fn engine_lines(statement: &Statement) -> Lines {
    let Statement::Query(query) = statement else {
        return Lines::default();
    };
    let (nodes, bottom) = chain(&query.input);
    let mut leaves = Vec::new();
    let mut columns = relation(bottom, &mut leaves);
    for node in nodes.iter().rev() {
        if let Plan::Generate(generate) = node {
            columns.extend(generate.columns.iter().map(|column| column.id));
        }
    }
    let mut seen = Seen::with_targets();
    for node in nodes.iter().rev() {
        match node {
            Plan::Project(project) => {
                for item in &project.items {
                    if let ProjectItem::Define(definition) = item
                        && let Expr::Column(_) = definition.value
                    {
                        let text = render(&definition.value, &columns, &seen);
                        seen.insert(definition.column.id, text);
                    }
                }
            }
            Plan::Window(window) => {
                for definition in &window.functions {
                    let text = window_text(&definition.call, &columns, &seen);
                    seen.insert(definition.column.id, text);
                }
            }
            Plan::Aggregate(aggregate) => {
                for definition in &aggregate.aggregates {
                    let (name, parts) = call_parts(definition, &columns, &seen);
                    let call = headed("AggregateExpression", vec![headed(&name, parts)]);
                    seen.insert(definition.column.id, call);
                }
            }
            _ => {}
        }
    }
    let mut out = Lines::default();
    for node in &nodes {
        match node {
            Plan::Project(project) => out[0].extend(
                project
                    .items
                    .iter()
                    .map(|item| written(&render(&item_value(item), &columns, &seen))),
            ),
            Plan::Generate(generate) => out[1].push(generate_line(generate, &columns, &seen)),
            Plan::Filter(filter) => {
                out[2].push(written(&render(&filter.condition, &columns, &seen)));
            }
            _ => {}
        }
    }
    out[1].extend(
        leaves
            .iter()
            .map(|found| generate_line(found, &columns, &seen)),
    );
    out[1].sort();
    out
}

pub fn spark_lines(answer: &Answer) -> Lines {
    let Ok(binding) = answer.binding() else {
        return Lines::default();
    };
    let mut out = Lines::default();
    for line in binding.bound() {
        if line.starts_with("(generate ") || line.starts_with("(range ") {
            out[1].push(written(line));
        } else if !SET_ASIDE.iter().any(|head| line.starts_with(head)) {
            out[0].push(written(line));
        }
    }
    out[1].sort();
    out[2] = binding.filters().iter().map(|line| written(line)).collect();
    out
}

fn grouped(statement: &Statement) -> bool {
    let Statement::Query(query) = statement else {
        return false;
    };
    chain(&query.input)
        .0
        .iter()
        .any(|node| matches!(node, Plan::Aggregate(_)))
}

fn spark_grouped(answer: &Answer) -> bool {
    answer.binding().is_ok_and(|binding| {
        binding
            .bound()
            .iter()
            .any(|line| line.starts_with("(group ") || line.starts_with("(aggregate "))
    })
}

pub fn judge_generated<'a>(
    engine: &Engine,
    answers: impl IntoIterator<Item = &'a Answer>,
) -> Judged {
    let mut judged = Judged::default();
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
            let grouped = grouped(&statement) || spark_grouped(answer);
            for (at, field) in FIELDS.iter().enumerate() {
                if mine[at] != spark[at] && !(at == 0 && grouped) {
                    rows.insert(format!(
                        "{}\t{shape}\tbinding\t{field}\t{}\t{}",
                        answer.id(),
                        mine[at].join("; "),
                        spark[at].join("; ")
                    ));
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
fn every_generated_cell_is_equal_to_spark_or_a_stored_difference() {
    let set = generated();
    let engine = Engine::new(&world_cells(&set));
    let judged = judge_generated(&engine, set.answers());
    for (shape, [equal, refused, differ]) in &judged.tally {
        eprintln!("generated {shape}: equal {equal} refused-equal {refused} differ {differ}");
    }
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
    let cells: usize = judged.tally.values().map(|c| c[0] + c[1] + c[2]).sum();
    assert_eq!(cells, set.answers().len());
    compare_with_file(&fixture("generated.differences.tsv"), &judged.rows);
}

#[test]
fn a_fresh_generated_set_named_by_the_environment_is_compared_by_field() {
    let Some(prefix) = std::env::var_os("REPARK_GENERATED_FRESH") else {
        return;
    };
    let prefix = PathBuf::from(prefix);
    let with = |end: &str| PathBuf::from(format!("{}{end}", prefix.display()));
    let set = AnswerSet::load(&with(".requests.txt"), &with(".answers.txt")).unwrap();
    let stored = generated();
    let mut worlds = world_cells(&stored);
    worlds.extend(world_cells(&set));
    let engine = Engine::new(&worlds);
    let judged = judge_generated(&engine, set.answers());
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
    let rows: BTreeSet<&str> = judged.rows.iter().map(String::as_str).collect();
    std::fs::write(with(".differences.tsv"), lines(rows.into_iter())).unwrap();
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
}

#[test]
fn every_generator_rule_cites_a_generated_cell_that_agrees() {
    let set = generated();
    let engine = Engine::new(&world_cells(&set));
    let rules = &SPARK_GENERATORS;
    let mut cited: Vec<&str> = [
        rules.places.cells,
        rules.aliases.cells,
        rules.not_generator.cells,
        rules.table_functions.cells,
        rules.not_table_function.cells,
        rules.table_aliases.cells,
        rules.range_column.cells,
        rules.range_arity.cells,
    ]
    .concat();
    cited.sort_unstable();
    cited.dedup();
    let found: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| cited.contains(&answer.id()))
        .collect();
    assert_eq!(found.len(), cited.len(), "a cited cell is missing");
    let judged = judge_generated(&engine, found);
    let wrong: Vec<&String> = judged
        .rows
        .iter()
        .filter(|row| {
            let fields: Vec<&str> = row.split('\t').collect();
            fields[2] != "error text" || fields[4] != format!("not yet: the error {}", fields[5])
        })
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

fn listed_generators(count: usize) -> String {
    let items: Vec<String> = (0..count)
        .map(|at| format!("explode(a) AS x{at}"))
        .collect();
    format!("SELECT {} FROM p", items.join(", "))
}

fn chained_views(count: usize) -> String {
    let views: Vec<String> = (0..count)
        .map(|at| format!("LATERAL VIEW explode(a) t{at} AS x{at}"))
        .collect();
    format!("SELECT x0 FROM p {}", views.join(" "))
}

fn outcome_of(engine: &Engine, answer: &Answer, text: &str) -> String {
    match engine.bind_text(answer, text) {
        Ok(Ok(_)) => "bound".to_string(),
        Ok(Err(error)) => crate::composed::engine_refusal(&error),
        Err(crash) => format!("crash {crash}"),
    }
}

#[test]
fn generators_stack_to_the_plan_depth_limit_and_one_more_is_refused_by_name() {
    let set = generated();
    let engine = Engine::new(&world_cells(&set));
    let answer = set
        .answers()
        .iter()
        .find(|answer| answer.id() == "gn.x0.shape0")
        .unwrap();
    let refused = "not yet: a statement that nests deeper than 4096 levels";
    for text_of in [listed_generators as fn(usize) -> String, chained_views] {
        assert_eq!(outcome_of(&engine, answer, &text_of(4089)), "bound");
        assert_eq!(outcome_of(&engine, answer, &text_of(4090)), refused);
    }
    let Ok(Err(error)) = engine.bind_text(answer, &listed_generators(4096)) else {
        panic!("4,096 generators in one list are refused");
    };
    assert_eq!(crate::composed::engine_refusal(&error), refused);
    let Some(repark_error::QueryContext::Fragment(fragment)) = error.context() else {
        panic!("the refusal points at the list");
    };
    assert_eq!(fragment.span.start, "SELECT ".len());
}

const DEFAULTED: [(&str, &str); 22] = [
    ("def1.k0", "(lit 2147483647)"),
    ("def1.k2", "(lit 1)"),
    ("def1.k3", "(lit 10000)"),
    ("def1.k4", "(lit 10000)"),
    ("def1.k5", "(lit 10000)"),
    ("def1.k6", "(lit CAST(NULL AS STRING))"),
    ("def1.k7", "(lit -1)"),
    ("def1.k8", "(lit '')"),
    ("def1.k9", "(lit 0)"),
    ("def1.k10", "(lit 1)"),
    ("def1.k11", "(lit -1)"),
    ("def1.k15", "(lit 10000)"),
    ("def1.k16", "(lit 10000)"),
    ("def1.k17", "(lit 1)"),
    ("def1f.k0", "(lit 1)"),
    ("def1f.k2", "(lit 1)"),
    ("def1f.k10", "(lit NULL)"),
    ("def1f.k11", "(lit -1)"),
    ("def1f.k12", "(lit 10000)"),
    ("def1f.k13", "(lit -1)"),
    ("def1f.k14", "(lit 10000)"),
    ("def1f.k15", "(lit CAST(NULL AS STRING))"),
];

const CLASSES: [(&str, &str); 2] = [
    ("(stringreplace ", "(replace "),
    ("(stringlocate ", "(locate "),
];

fn same_but_class(row: &str) -> bool {
    let fields: Vec<&str> = row.split('\t').collect();
    let (Some(field), Some(mine), Some(spark)) = (fields.get(3), fields.get(4), fields.get(5))
    else {
        return false;
    };
    let spark = CLASSES
        .iter()
        .fold((*spark).to_string(), |text, (class, name)| {
            text.replace(class, name)
        });
    *field == "items" && *mine == spark
}

#[test]
fn every_defaulted_argument_is_in_the_bound_tree_as_spark_binds_it() {
    let set = composed();
    let engine = Engine::new(&world_cells(&set));
    for (cell, literal) in DEFAULTED {
        let answer = set
            .answers()
            .iter()
            .find(|answer| answer.id() == cell)
            .unwrap();
        let spark = answer.binding().unwrap().bound().join(" ");
        assert!(spark.contains(literal), "{cell}: Spark's tree {spark}");
        let Ok(Ok(statement)) = engine.bind(answer) else {
            panic!("{cell} does not bind");
        };
        let grouped = crate::aggregated::lines_seen(&statement, Seen::with_targets());
        let items = engine_lines(&statement);
        let mine: Vec<&String> = items.iter().chain(&grouped).flatten().collect();
        assert!(
            mine.iter().any(|line| line.contains(literal)),
            "{cell}: {mine:?}"
        );
        assert_eq!(grouped, crate::aggregated::spark_lines(answer), "{cell}");
        let rows: Vec<String> = judge_generated(&engine, [answer])
            .rows
            .into_iter()
            .filter(|row| !same_but_class(row))
            .collect();
        assert!(rows.is_empty(), "{cell}: {rows:#?}");
    }
}
