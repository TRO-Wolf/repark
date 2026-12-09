use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use repark_plan_logical::{
    ColumnId, Expr, Grouping, Plan, Project, ProjectItem, SetKind, Statement,
};
use repark_testkit::stored::{Answer, AnswerSet};
use repark_types::DataType;

use crate::aggregated::{engine_lines, is_distinct};
use crate::composed::{Engine, compare_with_file, judge_all, lines, shape_of, world_cells};
use crate::support::fixture;
use repark_semantics_spark::SPARK_SORTS;

const KEPT: &[&str] = &[
    "col",
    "attribute",
    "field",
    "fields",
    "item",
    "value",
    "order",
    "distinct",
    "group",
];

pub fn sorted() -> AnswerSet {
    AnswerSet::load(
        &fixture("sorted.requests.txt"),
        &fixture("sorted.answers.txt"),
    )
    .unwrap()
}

fn distinct(plan: &Plan) -> bool {
    matches!(plan, Plan::Aggregate(node) if node.aggregates.is_empty() && matches!(node.grouping, Grouping::Plain))
}

fn hides(project: &Project) -> bool {
    let Plan::Sort(sort) = project.input.as_ref() else {
        return false;
    };
    let Plan::Project(below) = sort.input.as_ref() else {
        return false;
    };
    below.items.len() > project.items.len()
        && project
            .items
            .iter()
            .zip(&below.items)
            .all(|(kept, shown)| kept.id() == shown.id())
}

fn chain(plan: &Plan) -> (Vec<&Plan>, &Plan, bool) {
    let mut nodes = Vec::new();
    let mut current = plan;
    let mut selected = false;
    loop {
        let next = match current {
            Plan::Filter(node) => &node.input,
            Plan::Project(node) if !selected => {
                selected = !hides(node);
                &node.input
            }
            Plan::Sort(node) if !selected => &node.input,
            Plan::Limit(node) if !selected => &node.input,
            Plan::Aggregate(node) if !selected && distinct(current) => &node.input,
            _ => return (nodes, current, selected),
        };
        nodes.push(current);
        current = next;
    }
}

fn render(expr: &Expr, columns: &[ColumnId], names: &BTreeMap<ColumnId, String>) -> String {
    let inner = |value: &Expr| render(value, columns, names);
    match expr {
        Expr::Column(reference) => match columns.iter().position(|id| *id == reference.id) {
            Some(at) => format!("(col {at})"),
            None => format!(
                "(attribute {})",
                names.get(&reference.id).map_or("?", String::as_str)
            ),
        },
        Expr::Field(access) => format!("(field {} {})", inner(&access.input), access.ordinal),
        Expr::Element(access) => {
            let kind = if matches!(access.input.data_type(), DataType::Map { .. }) {
                "value"
            } else {
                "item"
            };
            format!("({kind} {} {})", inner(&access.input), inner(&access.key))
        }
        Expr::Literal(value) => format!("(lit {})", value.sql()),
        Expr::Call(call) => {
            let parts: Vec<String> = call.arguments.iter().map(inner).collect();
            format!("(fn {})", parts.join(" "))
        }
        Expr::Cast(cast) => format!("(fn {})", inner(&cast.input)),
        Expr::Case(case) => {
            let mut parts = Vec::new();
            for when in &case.branches {
                parts.push(inner(&when.condition));
                parts.push(inner(&when.value));
            }
            parts.extend(case.otherwise.as_deref().map(inner));
            format!("(fn {})", parts.join(" "))
        }
        Expr::Outer(_) | Expr::Variable(_) | Expr::Lambda(_) | Expr::Subquery(_) => {
            "(fn)".to_string()
        }
    }
}

fn grouped(plan: &Plan) -> bool {
    let mut current = plan;
    let mut parent: Option<&Plan> = None;
    loop {
        let next = match current {
            Plan::Project(node) => &node.input,
            Plan::Sort(node) => &node.input,
            Plan::Filter(node) => &node.input,
            Plan::Limit(node) => &node.input,
            Plan::Aggregate(node) if is_distinct(current, parent) => &node.input,
            Plan::Aggregate(_) => return true,
            _ => return false,
        };
        parent = Some(current);
        current = next;
    }
}

pub fn engine_keys(statement: &Statement) -> Vec<String> {
    let Statement::Query(query) = statement else {
        return Vec::new();
    };
    if grouped(&query.input) {
        let [keys, _, _] = engine_lines(statement);
        return keys
            .iter()
            .filter(|key| key.starts_with("(order ") || *key == "(distinct)")
            .map(|key| normal(key))
            .collect();
    }
    let (nodes, relation, selected) = chain(&query.input);
    let union = !selected
        && matches!(relation, Plan::SetOperation(node) if node.distinct && node.kind == SetKind::Union);
    let columns: Vec<ColumnId> = relation.shows().iter().map(|shown| shown.id).collect();
    let mut names = BTreeMap::new();
    for node in &nodes {
        if let Plan::Project(project) = node {
            for item in &project.items {
                if let ProjectItem::Define(definition) = item {
                    names.insert(definition.column.id, definition.column.label.clone());
                }
            }
        }
    }
    let mut keys = Vec::new();
    for node in nodes {
        if let Plan::Sort(sort) = node {
            for key in &sort.keys {
                keys.push(format!(
                    "(order {} {} {})",
                    if key.ascending { "asc" } else { "desc" },
                    if key.nulls_first {
                        "nulls_first"
                    } else {
                        "nulls_last"
                    },
                    render(&key.value, &columns, &names)
                ));
            }
        }
        if distinct(node) {
            keys.push("(distinct)".to_string());
        }
    }
    if union {
        keys.push("(distinct)".to_string());
    }
    keys.iter().map(|key| normal(key)).collect()
}

pub fn spark_keys(answer: &Answer) -> Vec<String> {
    answer
        .binding()
        .map(|binding| {
            binding
                .bound()
                .iter()
                .filter(|line| line.starts_with("(order ") || line.as_str() == "(distinct)")
                .map(|line| normal(line))
                .collect()
        })
        .unwrap_or_default()
}

pub fn raw_end(chars: &[char], mut at: usize) -> usize {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    while let Some(&found) = chars.get(at) {
        match quote {
            Some(open) if found == open => quote = None,
            None if matches!(found, '\'' | '"' | '`') => quote = Some(found),
            None if found == '(' => depth += 1,
            None if found == ')' && depth == 0 => return at,
            None if found == ')' => depth -= 1,
            Some(_) | None => {}
        }
        at += 1;
    }
    at
}

fn element(chars: &[char], mut at: usize, out: &mut String) -> usize {
    while chars.get(at) == Some(&' ') {
        at += 1;
    }
    let word_end = |mut end: usize| {
        while chars
            .get(end)
            .is_some_and(|found| *found != ' ' && *found != ')')
        {
            end += 1;
        }
        end
    };
    if chars.get(at) != Some(&'(') {
        let end = word_end(at);
        out.push(' ');
        out.extend(&chars[at..end]);
        return end;
    }
    let end = word_end(at + 1);
    let head: String = chars[at + 1..end].iter().collect();
    if head == "attribute" || head == "lit" {
        let close = raw_end(chars, end);
        if head == "attribute" {
            out.push_str(" (attribute");
            out.extend(
                chars[end..close]
                    .iter()
                    .flat_map(|found| found.to_lowercase()),
            );
            out.push(')');
        }
        return close + 1;
    }
    let kept = KEPT.contains(&head.as_str());
    if kept {
        out.push_str(" (");
        out.push_str(&head);
    }
    at = end;
    loop {
        while chars.get(at) == Some(&' ') {
            at += 1;
        }
        match chars.get(at) {
            None => break,
            Some(')') => {
                at += 1;
                break;
            }
            Some(_) => at = element(chars, at, out),
        }
    }
    if kept {
        out.push(')');
    }
    at
}

pub fn normal(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    let mut at = 0;
    while at < chars.len() {
        at = element(&chars, at, &mut out);
    }
    out.trim().to_string()
}

#[derive(Default)]
pub struct Sorted {
    pub rows: BTreeSet<String>,
    pub crashes: Vec<String>,
    pub tally: BTreeMap<String, [usize; 3]>,
}

pub fn judge_sorted<'a>(engine: &Engine, answers: impl IntoIterator<Item = &'a Answer>) -> Sorted {
    let mut judged = Sorted::default();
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
            && answer
                .binding()
                .is_ok_and(|binding| !binding.bound().is_empty())
            && let Ok(Ok(statement)) = engine.bind(answer)
        {
            let mine = engine_keys(&statement);
            let spark = spark_keys(answer);
            if mine != spark {
                rows.insert(format!(
                    "{}\t{shape}\tsort keys\tkeys\t{}\t{}",
                    answer.id(),
                    mine.join("; "),
                    spark.join("; ")
                ));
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
fn every_sorted_cell_is_equal_to_spark_or_a_stored_difference() {
    let set = sorted();
    let engine = Engine::new(&world_cells(&set));
    let judged = judge_sorted(&engine, set.answers());
    for (shape, [equal, refused, differ]) in &judged.tally {
        eprintln!("sorted {shape}: equal {equal} refused-equal {refused} differ {differ}");
    }
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
    let cells: usize = judged.tally.values().map(|c| c[0] + c[1] + c[2]).sum();
    assert_eq!(cells, set.answers().len());
    compare_with_file(&fixture("sorted.differences.tsv"), &judged.rows);
}

#[test]
fn a_fresh_sorted_set_named_by_the_environment_is_compared_by_field() {
    let Some(prefix) = std::env::var_os("REPARK_SORTED_FRESH") else {
        return;
    };
    let prefix = PathBuf::from(prefix);
    let with = |end: &str| PathBuf::from(format!("{}{end}", prefix.display()));
    let set = AnswerSet::load(&with(".requests.txt"), &with(".answers.txt")).unwrap();
    let stored = sorted();
    let mut worlds = world_cells(&stored);
    worlds.extend(world_cells(&set));
    let engine = Engine::new(&worlds);
    let judged = judge_sorted(&engine, set.answers());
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

#[test]
fn the_key_form_keeps_columns_and_steps_and_drops_calls_and_literals() {
    assert_eq!(
        normal("(order asc nulls_first (Add (Cast (col 0)) (lit 1)))"),
        "(order asc nulls_first (col 0))"
    );
    assert_eq!(
        normal("(order desc nulls_last (field (attribute (a + 1)) 0))"),
        "(order desc nulls_last (field (attribute (a + 1)) 0))"
    );
    assert_eq!(
        normal("(order asc nulls_first (item (col 1) (lit ')')))"),
        "(order asc nulls_first (item (col 1)))"
    );
    assert_eq!(normal("(distinct)"), "(distinct)");
}

fn sort_cells() -> Vec<&'static str> {
    let mut cells: Vec<&'static str> = Vec::new();
    for cited in [
        SPARK_SORTS.sources.cells,
        SPARK_SORTS.on_failure.cells,
        SPARK_SORTS.ascending.cells,
        SPARK_SORTS.nulls_first.cells,
        SPARK_SORTS.ordinal.cells,
        SPARK_SORTS.all.cells,
        SPARK_SORTS.unsortable.cells,
        SPARK_SORTS.distinct.cells,
    ] {
        cells.extend(cited.iter().copied());
    }
    cells.sort_unstable();
    cells.dedup();
    cells
}

#[test]
fn every_sort_rule_cites_a_sorted_cell_that_agrees() {
    let set = sorted();
    let engine = Engine::new(&world_cells(&set));
    let wanted = sort_cells();
    let chosen: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| wanted.contains(&answer.id()))
        .collect();
    assert_eq!(chosen.len(), wanted.len(), "a cited cell is missing");
    let judged = judge_sorted(&engine, chosen);
    assert!(judged.crashes.is_empty(), "{:?}", judged.crashes);
    let disagreeing: Vec<&String> = judged
        .rows
        .iter()
        .filter(|row| !row.contains("\tnot yet: the error ORDER_BY_POS_OUT_OF_RANGE\t"))
        .collect();
    assert!(disagreeing.is_empty(), "{disagreeing:#?}");
}
