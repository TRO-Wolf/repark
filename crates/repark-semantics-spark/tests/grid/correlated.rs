use repark_plan_logical::{ColumnId, Expr, Node, Plan, ProjectItem, Statement, walk};
use repark_semantics_spark::SPARK_SUBQUERIES;
use repark_testkit::stored::{Answer, AnswerSet};
use repark_types::DataType;

use crate::composed::{Engine, compare_with_file, world_cells};
use crate::subqueried::judge_subqueried;
use crate::support::fixture;

pub fn correlated() -> AnswerSet {
    AnswerSet::load(
        &fixture("correlated.requests.txt"),
        &fixture("correlated.answers.txt"),
    )
    .unwrap()
}

#[test]
fn every_correlated_cell_is_equal_to_spark_or_a_stored_difference() {
    let set = correlated();
    let engine = Engine::new(&world_cells(&set));
    let judged = judge_subqueried(&engine, set.answers());
    for (shape, [equal, refused, differ]) in &judged.tally {
        eprintln!("correlated {shape}: equal {equal} refused-equal {refused} differ {differ}");
    }
    eprintln!(
        "outer references: {} cells, {} refused by name, {} bound",
        judged.outer[0], judged.outer[1], judged.outer[2]
    );
    assert!(judged.crashes.is_empty(), "{:#?}", judged.crashes);
    let cells: usize = judged.tally.values().map(|c| c[0] + c[1] + c[2]).sum();
    assert_eq!(cells, set.answers().len());
    compare_with_file(&fixture("correlated.differences.tsv"), &judged.rows);
    assert_eq!(judged.outer, [745, 102, 635]);
}

#[test]
fn every_correlated_rule_cites_a_correlated_cell_that_agrees() {
    let set = correlated();
    let engine = Engine::new(&world_cells(&set));
    let cited = SPARK_SUBQUERIES.correlated.cells;
    assert_eq!(cited.len(), SPARK_SUBQUERIES.correlated.rule.len());
    let found: Vec<&Answer> = set
        .answers()
        .iter()
        .filter(|answer| cited.contains(&answer.id()))
        .collect();
    assert_eq!(found.len(), cited.len(), "a cited cell is missing");
    let judged = judge_subqueried(&engine, found);
    let rows: Vec<&String> = judged
        .rows
        .iter()
        .filter(|row| !row.contains("\terror text\t"))
        .collect();
    assert!(rows.is_empty(), "{rows:#?}");
}

type Held = (ColumnId, DataType, bool);

fn held_and_outer(statement: &Statement) -> (Vec<Held>, Vec<Held>) {
    let mut held = Vec::new();
    let mut outer = Vec::new();
    walk(statement, &mut |node| match node {
        Node::Scan(scan) => held.extend(scan.columns.iter().map(|read| {
            let column = &read.column;
            (column.id, column.data_type.clone(), column.nullable)
        })),
        Node::Plan(Plan::Project(project)) => {
            held.extend(project.items.iter().map(|item| match item {
                ProjectItem::Keep(kept) => (kept.id, kept.data_type.clone(), kept.nullable),
                ProjectItem::Define(defined) => {
                    let column = &defined.column;
                    (column.id, column.data_type.clone(), column.nullable)
                }
            }));
        }
        Node::Expr(Expr::Outer(reference)) => outer.push((
            reference.id,
            reference.data_type.clone(),
            reference.nullable,
        )),
        Node::Plan(_) | Node::Expr(_) => {}
    });
    (held, outer)
}

#[test]
fn every_outer_reference_keeps_the_type_and_nullability_of_the_column_it_reads() {
    let set = correlated();
    let engine = Engine::new(&world_cells(&set));
    let mut checked = 0;
    let mut wrong = Vec::new();
    for answer in set.answers() {
        let Ok(Ok(statement)) = engine.bind(answer) else {
            continue;
        };
        let (held, outer) = held_and_outer(&statement);
        for reference in outer {
            if !held.iter().any(|column| column.0 == reference.0) {
                continue;
            }
            checked += 1;
            if !held.contains(&reference) {
                wrong.push(format!("{}: {reference:?}", answer.id()));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(checked > 200, "{checked} outer references checked");
}
