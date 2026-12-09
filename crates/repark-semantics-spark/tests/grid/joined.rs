use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use repark_plan_logical::{ColumnId, Expr, Join, JoinKind, Plan, Project, ProjectItem, Statement};
use repark_testkit::stored::{Answer, AnswerSet};

use crate::aggregated::{Seen, call_parts, calls, headed, is_distinct, render, written};
use crate::composed::{Engine, compare_with_file, judge_all, lines, shape_of, world_cells};
use crate::support::fixture;
use repark_semantics_spark::SPARK_JOINS;

pub fn joined() -> AnswerSet {
    AnswerSet::load(
        &fixture("joined.requests.txt"),
        &fixture("joined.answers.txt"),
    )
    .unwrap()
}

const FIELDS: [&str; 5] = ["items", "keys", "filters", "aggregates", "joins"];

type Lines = [Vec<String>; 5];

fn reaches_join(plan: &Plan) -> bool {
    let mut current = plan;
    while let Plan::Project(project) = current {
        current = &project.input;
    }
    matches!(current, Plan::Join(_))
}

pub fn walk<'p>(
    plan: &'p Plan,
    joins: &mut Vec<&'p Join>,
    through: &mut Vec<&'p ProjectItem>,
) -> Vec<ColumnId> {
    if !reaches_join(plan) {
        return plan.shows().iter().map(|shown| shown.id).collect();
    }
    match plan {
        Plan::Join(join) => {
            joins.push(join);
            let mut ids = walk(&join.left, joins, through);
            ids.extend(walk(&join.right, joins, through));
            ids
        }
        Plan::Project(project) => {
            through.extend(project.items.iter());
            walk(&project.input, joins, through)
        }
        _ => plan.shows().iter().map(|shown| shown.id).collect(),
    }
}

fn hides(project: &Project) -> bool {
    let mut current = project.input.as_ref();
    let mut sorted = false;
    loop {
        current = match current {
            Plan::Sort(node) => {
                sorted = true;
                &node.input
            }
            Plan::Filter(node) => &node.input,
            Plan::Limit(node) => &node.input,
            Plan::Project(below) => {
                return (sorted || !matches!(below.input.as_ref(), Plan::Join(_)))
                    && below.items.len() > project.items.len()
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
    let mut grouped = false;
    loop {
        let parent = nodes.last().copied();
        let next = match current {
            Plan::Filter(node) => &node.input,
            Plan::Project(node)
                if !(selected || grouped && matches!(node.input.as_ref(), Plan::Join(_))) =>
            {
                selected = !hides(node);
                &node.input
            }
            Plan::Sort(node) if !selected => &node.input,
            Plan::Limit(node) if !selected => &node.input,
            Plan::Aggregate(node)
                if !grouped && (!selected || matches!(parent, Some(Plan::Project(_)))) =>
            {
                grouped = !is_distinct(current, parent);
                &node.input
            }
            _ => return (nodes, current),
        };
        nodes.push(current);
        current = next;
    }
}

fn kind_word(kind: JoinKind) -> &'static str {
    match kind {
        JoinKind::Inner => "inner",
        JoinKind::Left => "left_outer",
        JoinKind::Right => "right_outer",
        JoinKind::Full => "full_outer",
        JoinKind::Semi => "left_semi",
        JoinKind::Anti => "left_anti",
    }
}

fn item_value(item: &ProjectItem) -> Expr {
    match item {
        ProjectItem::Keep(reference) => Expr::Column(reference.clone()),
        ProjectItem::Define(definition) => definition.value.clone(),
    }
}

fn seen_of(nodes: &[&Plan], through: &[&ProjectItem], columns: &[ColumnId]) -> Seen {
    let mut seen = Seen::with_targets();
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
                        let named = if let Expr::Column(_) = definition.value {
                            render(&definition.value, columns, &seen)
                        } else {
                            format!("(attribute {})", definition.column.label)
                        };
                        seen.insert(definition.column.id, named);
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
            _ => {}
        }
    }
    seen
}

pub fn engine_lines(statement: &Statement) -> Lines {
    let Statement::Query(query) = statement else {
        return Lines::default();
    };
    let (nodes, relation) = chain(&query.input);
    let mut joins = Vec::new();
    let mut through = Vec::new();
    let columns = walk(relation, &mut joins, &mut through);
    let seen = seen_of(&nodes, &through, &columns);
    let mut out = Lines::default();
    let mut aggregates = Vec::new();
    for (at, node) in nodes.iter().enumerate() {
        let parent = at
            .checked_sub(1)
            .and_then(|above| nodes.get(above))
            .copied();
        match node {
            Plan::Project(project) => out[0].extend(
                project
                    .items
                    .iter()
                    .map(|item| written(&render(&item_value(item), &columns, &seen))),
            ),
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
            Plan::Aggregate(_) if is_distinct(node, parent) => {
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
    out[4] = joins
        .iter()
        .map(|join| {
            let condition = join.condition.as_ref().map_or_else(
                || "none".to_string(),
                |value| render(value, &columns, &seen),
            );
            written(&format!("(join {} {condition})", kind_word(join.kind)))
        })
        .collect();
    out
}

fn spark_join(line: &str) -> String {
    written(&line.replacen("(join cross ", "(join inner ", 1))
}

pub fn spark_lines(answer: &Answer) -> Lines {
    let Ok(binding) = answer.binding() else {
        return Lines::default();
    };
    let mut out = Lines::default();
    let mut aggregates = Vec::new();
    for line in binding.bound() {
        if line.starts_with("(order ") || line.starts_with("(group ") || line == "(distinct)" {
            out[1].push(written(line));
        } else if line.starts_with("(aggregate ") {
            aggregates.push(line.as_str());
        } else if line.starts_with("(join ") {
            out[4].push(spark_join(line));
        } else {
            out[0].push(written(line));
        }
    }
    out[2] = binding.filters().iter().map(|line| written(line)).collect();
    out[3] = calls(aggregates.into_iter());
    out
}

fn grouped(lines: &Lines) -> bool {
    !lines[3].is_empty() || lines[1].iter().any(|key| key.starts_with("(group "))
}

#[derive(Default)]
pub struct Joined {
    pub rows: BTreeSet<String>,
    pub crashes: Vec<String>,
    pub tally: BTreeMap<String, [usize; 3]>,
}

pub fn judge_joined<'a>(engine: &Engine, answers: impl IntoIterator<Item = &'a Answer>) -> Joined {
    let mut judged = Joined::default();
    for answer in answers {
        let shape = shape_of(answer.id());
        let one = judge_all(engine, [answer]);
        judged.crashes.extend(one.crashes.iter().cloned());
        if !one.crashes.is_empty() {
            continue;
        }
        let counts = judged.tally.entry(shape.clone()).or_default();
        let mut rows = one.rows;
        let walked = answer
            .binding()
            .is_ok_and(|binding| !binding.bound().is_empty() || !binding.filters().is_empty());
        if rows.is_empty()
            && !answer.is_refused()
            && walked
            && let Ok(Ok(statement)) = engine.bind(answer)
        {
            let mine = engine_lines(&statement);
            let spark = spark_lines(answer);
            let either_grouped = grouped(&mine) || grouped(&spark);
            for (at, field) in FIELDS.iter().enumerate() {
                if at == 0 && either_grouped {
                    continue;
                }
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
fn every_joined_cell_is_equal_to_spark_or_a_stored_difference() {
    let set = joined();
    let engine = Engine::new(&world_cells(&set));
    let judged = judge_joined(&engine, set.answers());
    for (shape, [equal, refused, differ]) in &judged.tally {
        eprintln!("joined {shape}: equal {equal} refused-equal {refused} differ {differ}");
    }
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
    let cells: usize = judged.tally.values().map(|c| c[0] + c[1] + c[2]).sum();
    assert_eq!(cells, set.answers().len());
    compare_with_file(&fixture("joined.differences.tsv"), &judged.rows);
}

#[test]
fn a_fresh_joined_set_named_by_the_environment_is_compared_by_field() {
    let Some(prefix) = std::env::var_os("REPARK_JOINED_FRESH") else {
        return;
    };
    let prefix = PathBuf::from(prefix);
    let with = |end: &str| PathBuf::from(format!("{}{end}", prefix.display()));
    let set = AnswerSet::load(&with(".requests.txt"), &with(".answers.txt")).unwrap();
    let stored = joined();
    let mut worlds = world_cells(&stored);
    worlds.extend(world_cells(&set));
    let engine = Engine::new(&worlds);
    let judged = judge_joined(&engine, set.answers());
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

fn bound_cell(cell: &str) -> (Result<Statement, repark_error::Error>, Answer) {
    let set = joined();
    let engine = Engine::new(&world_cells(&set));
    let answer = set
        .answers()
        .iter()
        .find(|a| a.id() == cell)
        .unwrap()
        .clone();
    (engine.bind(&answer).unwrap(), answer)
}

fn nullability(statement: &Statement) -> Vec<bool> {
    statement
        .output()
        .iter()
        .map(|shown| shown.column.nullable)
        .collect()
}

#[test]
fn a_column_both_sides_hold_is_refused_as_ambiguous() {
    let (mine, answer) = bound_cell("a3d.s1.names1320");
    let error = mine.unwrap_err();
    assert_eq!(error.condition().name(), "AMBIGUOUS_REFERENCE");
    assert!(answer.is_refused());
}

#[test]
fn the_side_an_outer_join_may_not_match_becomes_nullable_and_its_fields_do_not() {
    for (cell, wanted) in [
        ("a3d.s1.kinds1343", [false, false, true, true]),
        ("a3d.s1.kinds1361", [true, true, true, true]),
    ] {
        let (mine, answer) = bound_cell(cell);
        let statement = mine.unwrap();
        assert_eq!(nullability(&statement), wanted, "{cell}");
        let spark: Vec<bool> = answer
            .columns()
            .unwrap()
            .iter()
            .map(repark_testkit::stored::Column::nullable)
            .collect();
        assert_eq!(spark, wanted, "{cell}");
        for (shown, column) in statement.output().iter().zip(answer.columns().unwrap()) {
            assert!(
                shown
                    .column
                    .data_type
                    .equals_ignore_field_ids(column.data_type()),
                "{cell}"
            );
        }
    }
}

#[test]
fn a_semi_join_lets_the_select_list_see_only_its_left_side() {
    let (mine, _) = bound_cell("a3d.s1.output491");
    assert_eq!(mine.unwrap().output().len(), 2);
    let (mine, answer) = bound_cell("a3d.s1.output537");
    assert_eq!(
        mine.unwrap_err().condition().name(),
        answer.error().unwrap().condition_name().unwrap()
    );
}

#[test]
fn using_and_natural_keep_one_copy_of_each_key_in_star() {
    for (cell, count) in [
        ("a3d.s1.using163", 3),
        ("a3d.s1.using523", 3),
        ("a3d.s1.clauses249", 3),
    ] {
        let (mine, answer) = bound_cell(cell);
        assert_eq!(mine.unwrap().output().len(), count, "{cell}");
        assert_eq!(answer.columns().unwrap().len(), count, "{cell}");
    }
}

#[test]
fn a_table_read_twice_gets_new_column_ids() {
    let (mine, _) = bound_cell("a3d.s1.names936");
    let statement = mine.unwrap();
    let output = statement.output();
    assert_eq!(output.len(), 2);
    assert_ne!(output[0].column.id, output[1].column.id);
}

fn refused_by_name(row: &str) -> bool {
    let fields: Vec<&str> = row.split('\t').collect();
    matches!(fields.get(4..6), Some([engine, spark])
        if *engine == format!("not yet: the error {spark}"))
}

#[test]
fn every_join_rule_cites_a_joined_cell_that_agrees() {
    let set = joined();
    let engine = Engine::new(&world_cells(&set));
    let mut wanted: Vec<&str> = Vec::new();
    for cited in [
        SPARK_JOINS.not_boolean.cells,
        SPARK_JOINS.using_missing.cells,
        SPARK_JOINS.using_key.cells,
        SPARK_JOINS.merge.cells,
        SPARK_JOINS.natural.cells,
        SPARK_JOINS.natural_kinds.cells,
        SPARK_JOINS.qualified_star_hidden.cells,
    ] {
        assert!(!cited.is_empty());
        wanted.extend(cited.iter().copied());
    }
    let chosen: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| wanted.contains(&answer.id()))
        .collect();
    wanted.sort_unstable();
    wanted.dedup();
    assert_eq!(chosen.len(), wanted.len(), "a cited cell is missing");
    let judged = judge_joined(&engine, chosen);
    assert!(judged.crashes.is_empty(), "{:?}", judged.crashes);
    let disagreeing: Vec<&String> = judged
        .rows
        .iter()
        .filter(|row| !refused_by_name(row))
        .collect();
    assert!(disagreeing.is_empty(), "{disagreeing:#?}");
}

#[test]
fn a_join_condition_that_differs_per_row_is_refused_and_a_filter_over_the_join_is_not() {
    let set = joined();
    let engine = Engine::new(&world_cells(&set));
    let cited = SPARK_JOINS.not_deterministic.cells;
    let chosen: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| cited.contains(&answer.id()))
        .collect();
    assert_eq!(chosen.len(), cited.len());
    let judged = judge_joined(&engine, chosen);
    assert_eq!(judged.rows.len(), cited.len(), "{:#?}", judged.rows);
    for row in &judged.rows {
        assert!(refused_by_name(row), "{row}");
        assert!(row.ends_with(SPARK_JOINS.not_deterministic.rule), "{row}");
    }
    for cell in ["a3df1.s1.clauses0", "a3df1.s1.clauses2"] {
        let (mine, answer) = bound_cell(cell);
        assert!(mine.is_ok() && !answer.is_refused(), "{cell}");
    }
}

#[test]
fn a_side_that_lists_the_key_twice_loses_every_copy() {
    for cell in ["c.s9.more18", "c.s9.more20", "c.s9.more22"] {
        let (mine, answer) = bound_cell(cell);
        let spark: Vec<bool> = answer
            .columns()
            .unwrap()
            .iter()
            .map(repark_testkit::stored::Column::nullable)
            .collect();
        assert_eq!(spark.len(), 2, "{cell}");
        assert_eq!(nullability(&mine.unwrap()), spark, "{cell}");
    }
}

#[test]
fn a_cast_in_a_join_condition_shows_its_target_on_both_sides() {
    for (cell, wanted) in [
        ("a3d.s1.pairs1", "(cast (col 0) BOOLEAN)"),
        ("a3d.s1.types405", "(cast (cast (col 0) "),
    ] {
        let (mine, answer) = bound_cell(cell);
        let mine = engine_lines(&mine.unwrap());
        let spark = spark_lines(&answer);
        assert!(spark[4][0].contains(wanted), "{cell}: {:?}", spark[4]);
        assert_eq!(mine[4], spark[4], "{cell}");
    }
}
