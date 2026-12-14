use repark_connector_api::RelationName;
use repark_error::stack::{CALLER_DEPTH, PLAN_NESTING_LIMIT};
use repark_parser_spark::{ParseOptions, parse_measured, parse_query};

use super::{ViewBodies, budget};

fn nested(levels: usize) -> String {
    format!("SELECT {}1{} AS v", "(".repeat(levels), ")".repeat(levels))
}

#[test]
fn a_statement_the_parser_measures_at_64_or_less_runs_inline() {
    let measured = parse_measured(&nested(15), &ParseOptions::default()).unwrap();
    assert!(
        measured.depth >= 15,
        "the parser reached {}",
        measured.depth
    );
    let spent = budget(&measured.statement, &ViewBodies::new(), measured.depth);
    assert_eq!(spent, measured.depth);
    assert!(spent <= CALLER_DEPTH, "a budget of {spent} hops");
}

#[test]
fn a_common_table_expression_chain_multiplies_the_budget_past_inline() {
    let text = format!(
        "WITH a AS ({}), b AS (SELECT v FROM a) SELECT v FROM b",
        nested(10)
    );
    let measured = parse_measured(&text, &ParseOptions::default()).unwrap();
    assert!(
        measured.depth <= CALLER_DEPTH,
        "the parser reached {}",
        measured.depth
    );
    let spent = budget(&measured.statement, &ViewBodies::new(), measured.depth);
    assert_eq!(spent, measured.depth * 3);
    assert!(spent > CALLER_DEPTH, "a budget of {spent} runs inline");
}

#[test]
fn a_view_body_forces_the_hop() {
    let measured = parse_measured("SELECT v FROM w", &ParseOptions::default()).unwrap();
    let mut views = ViewBodies::new();
    views.add(
        RelationName::session(&[], "w"),
        parse_query("SELECT 1 AS v", &ParseOptions::default()).unwrap(),
    );
    assert!(measured.depth <= CALLER_DEPTH);
    assert_eq!(
        budget(&measured.statement, &views, measured.depth),
        PLAN_NESTING_LIMIT
    );
}

#[test]
fn a_set_operation_chain_adds_a_level_for_each_link() {
    let chain = vec!["SELECT 1 AS v"; 40].join(" UNION ALL ");
    let measured = parse_measured(&chain, &ParseOptions::default()).unwrap();
    let spent = budget(&measured.statement, &ViewBodies::new(), measured.depth);
    assert_eq!(spent, measured.depth + 39);
    let text = format!("WITH a AS ({chain}) SELECT v FROM a");
    let measured = parse_measured(&text, &ParseOptions::default()).unwrap();
    let spent = budget(&measured.statement, &ViewBodies::new(), measured.depth);
    assert_eq!(spent, (measured.depth + 39) * 2);
}
