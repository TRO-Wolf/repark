use repark_error::stack::{PLAN_NESTING_LIMIT, with_depth};

use super::{depth, on_small_stack};
use crate::expr::{Expr, UnaryOp};
use crate::origin::Origin;
use crate::relation::{FilterClause, Relation};
use crate::statement::Statement;
use crate::text::{MAX_PLAN_DEPTH, Text, print_value, read_value};

fn origin() -> Origin {
    Origin::text(0, 0, 1, 0)
}

fn expressions(levels: usize) -> Expr {
    let mut expr = Expr::int(origin(), 1);
    for _ in 0..levels {
        expr = Expr::unary(origin(), UnaryOp::Not, expr);
    }
    expr
}

fn relations(levels: usize, condition: Expr) -> Relation {
    let mut relation = Relation::filter(
        origin(),
        Relation::one_row(origin()),
        condition,
        FilterClause::Where,
    );
    for _ in 0..levels {
        relation = Relation::filter(
            origin(),
            relation,
            Expr::int(origin(), 1),
            FilterClause::Where,
        );
    }
    relation
}

fn both(levels: usize) -> Statement {
    let half = levels / 2;
    Statement::query(origin(), relations(half, expressions(levels - half)))
}

fn at_the_limit<T: Text + PartialEq + Clone + 'static>(name: &str, make: fn(usize) -> T) {
    let levels = PLAN_NESTING_LIMIT - depth(&print_value(&make(0)));
    let tree = make(levels);
    let text = print_value(&tree);
    assert_eq!(depth(&text), PLAN_NESTING_LIMIT, "{name}");
    let back: T = read_value(&text).expect("a tree at the limit reads back");
    let same = with_depth(PLAN_NESTING_LIMIT, || back == tree).expect("a stack");
    assert!(same, "{name}: read back unequal");
    let copy = with_depth(PLAN_NESTING_LIMIT, || tree.clone()).expect("a stack");
    assert_eq!(
        print_value(&copy),
        text,
        "{name}: a clone prints differently"
    );
    drop(copy);
    drop(back);
    drop(tree);
    let past = print_value(&make(levels + 1));
    let Err(error) = read_value::<T>(&past) else {
        panic!("{name}: a tree past the limit was read");
    };
    let limit = format!("limit of {PLAN_NESTING_LIMIT} groups");
    assert!(error.message().contains(&limit), "{}", error.message());
    assert!(error.message().contains("line "), "{}", error.message());
}

#[test]
fn an_expression_chain_at_the_limit_reads_back_on_a_small_stack() {
    on_small_stack(|| at_the_limit("expressions", expressions));
}

#[test]
fn a_relation_chain_at_the_limit_reads_back_on_a_small_stack() {
    on_small_stack(|| at_the_limit("relations", |n| relations(n, Expr::int(origin(), 1))));
}

#[test]
fn a_statement_nesting_both_at_the_limit_reads_back_on_a_small_stack() {
    on_small_stack(|| at_the_limit("both", both));
}

#[test]
fn the_stored_form_bound_is_the_plan_limit() {
    assert_eq!(MAX_PLAN_DEPTH, PLAN_NESTING_LIMIT);
    assert_eq!(<Expr as Text>::MAX_DEPTH, PLAN_NESTING_LIMIT);
    assert_eq!(<Statement as Text>::MAX_DEPTH, PLAN_NESTING_LIMIT);
}
