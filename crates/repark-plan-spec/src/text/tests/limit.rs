use std::fmt::Debug;

use repark_error::stack::PLAN_NESTING_LIMIT;

use super::{depth, on_small_stack};
use crate::expr::{Expr, UnaryOp};
use crate::origin::Origin;
use crate::relation::{FilterClause, Relation};
use crate::statement::Statement;
use crate::text::{MAX_PLAN_DEPTH, Text, print_value, read_value};
use crate::walk::Walk;

fn origin() -> Origin {
    Origin::text(0, 0, 1, 0)
}

fn expressions(levels: usize, leaf: i32) -> Expr {
    let mut expr = Expr::int(origin(), leaf);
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

fn both(levels: usize, leaf: i32) -> Statement {
    let half = levels / 2;
    Statement::query(origin(), relations(half, expressions(levels - half, leaf)))
}

fn at_the_limit<T>(name: &str, make: fn(usize, i32) -> T)
where
    T: Text + PartialEq + Clone + Debug + Walk + 'static,
{
    let levels = PLAN_NESTING_LIMIT - depth(&print_value(&make(0, 1)).expect("a stored text"));
    let tree = make(levels, 1);
    let text = print_value(&tree).expect("a stored text");
    assert_eq!(depth(&text), PLAN_NESTING_LIMIT, "{name}");
    let back: T = read_value(&text).expect("a tree at the limit reads back");
    let same = back == tree;
    assert!(same, "{name}: read back unequal");
    let copy = tree.clone();
    assert!(copy == tree, "{name}: a clone compares unequal");
    let other = make(levels, 2);
    assert!(other != tree, "{name}: a changed leaf compares equal");
    let shown = format!("{tree:?}");
    assert_eq!(shown, format!("{copy:?}"), "{name}");
    assert!(shown.matches("Not").count() + shown.matches("Filter").count() >= levels / 2);
    let mut visits = 0usize;
    tree.walk(&mut |_| visits += 1);
    assert!(visits > levels, "{name}: {visits} visits");
    assert_eq!(
        print_value(&copy).expect("a stored text"),
        text,
        "{name}: a clone prints differently"
    );
    drop(other);
    drop(copy);
    drop(back);
    drop(tree);
    let past = print_value(&make(levels + 1, 1)).expect("a stored text");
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
    on_small_stack(|| {
        at_the_limit("relations", |n, leaf| {
            relations(n, Expr::int(origin(), leaf))
        });
    });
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
