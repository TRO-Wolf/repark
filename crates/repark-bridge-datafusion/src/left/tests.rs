use std::sync::Arc;

use datafusion::arrow::datatypes::DataType as ArrowType;
use datafusion::common::Column;
use datafusion::logical_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, exists, in_subquery, lit, not_exists, not_in_subquery,
    out_ref_col, scalar_subquery,
};

use super::left_after_optimize;

fn one_row() -> LogicalPlan {
    LogicalPlanBuilder::empty(true)
        .project(vec![lit(1_i32).alias("#1")])
        .unwrap()
        .build()
        .unwrap()
}

fn inner() -> Arc<LogicalPlan> {
    Arc::new(
        LogicalPlanBuilder::empty(true)
            .project(vec![lit(2_i32).alias("#2")])
            .unwrap()
            .build()
            .unwrap(),
    )
}

fn filtered(condition: Expr) -> LogicalPlan {
    LogicalPlanBuilder::from(one_row())
        .filter(condition)
        .unwrap()
        .build()
        .unwrap()
}

fn projected(value: Expr) -> LogicalPlan {
    LogicalPlanBuilder::from(one_row())
        .project(vec![value.alias("#3")])
        .unwrap()
        .build()
        .unwrap()
}

fn first() -> Expr {
    Expr::Column(Column::new_unqualified("#1"))
}

#[test]
fn a_plan_without_a_subquery_construct_has_nothing_left() {
    assert_eq!(left_after_optimize(&projected(first())), None);
    assert_eq!(left_after_optimize(&filtered(first().eq(lit(1_i32)))), None);
}

#[test]
fn a_scalar_subquery_left_after_optimize_is_named() {
    assert_eq!(
        left_after_optimize(&projected(scalar_subquery(inner()))).as_deref(),
        Some("ScalarSubquery left after optimize")
    );
}

#[test]
fn an_in_subquery_left_after_optimize_is_named() {
    assert_eq!(
        left_after_optimize(&projected(in_subquery(first(), inner()))).as_deref(),
        Some("InSubquery left after optimize")
    );
}

#[test]
fn an_exists_left_after_optimize_is_named() {
    assert_eq!(
        left_after_optimize(&filtered(exists(inner()))).as_deref(),
        Some("Exists left after optimize")
    );
}

#[test]
fn an_outer_reference_left_after_optimize_is_named() {
    let outer = out_ref_col(ArrowType::Int32, Column::new_unqualified("#9"));
    assert_eq!(
        left_after_optimize(&filtered(first().eq(outer))).as_deref(),
        Some("OuterReferenceColumn left after optimize")
    );
}

#[test]
fn an_outer_reference_in_a_node_below_the_top_is_found() {
    let outer = out_ref_col(ArrowType::Int32, Column::new_unqualified("#1"));
    let correlated = LogicalPlanBuilder::from(inner().as_ref().clone())
        .filter(Expr::Column(Column::new_unqualified("#2")).eq(outer))
        .unwrap()
        .build()
        .unwrap();
    let below = LogicalPlanBuilder::from(correlated)
        .project(vec![lit(3_i32).alias("#4")])
        .unwrap()
        .build()
        .unwrap();
    let joined = LogicalPlanBuilder::from(one_row())
        .cross_join(below)
        .unwrap()
        .build()
        .unwrap();
    assert_eq!(
        left_after_optimize(&joined).as_deref(),
        Some("OuterReferenceColumn left after optimize")
    );
}

#[test]
fn the_first_construct_in_the_plan_names_the_outcome() {
    let both = projected(scalar_subquery(inner()) + lit(1_i32));
    let found = left_after_optimize(
        &LogicalPlanBuilder::from(both)
            .filter(exists(inner()))
            .unwrap()
            .build()
            .unwrap(),
    );
    assert_eq!(found.as_deref(), Some("Exists left after optimize"));
}

#[test]
fn a_construct_in_a_later_expression_of_a_node_is_found() {
    let later = LogicalPlanBuilder::from(one_row())
        .project(vec![first().alias("#5"), exists(inner()).alias("#6")])
        .unwrap()
        .build()
        .unwrap();
    assert_eq!(
        left_after_optimize(&later).as_deref(),
        Some("Exists left after optimize")
    );
}

fn correlated() -> Arc<LogicalPlan> {
    let outer = out_ref_col(ArrowType::Int32, Column::new_unqualified("#1"));
    Arc::new(
        LogicalPlanBuilder::from(inner().as_ref().clone())
            .filter(Expr::Column(Column::new_unqualified("#2")).eq(outer))
            .unwrap()
            .build()
            .unwrap(),
    )
}

#[test]
fn a_correlated_scalar_subquery_left_after_optimize_is_named_as_a_scalar_subquery() {
    assert_eq!(
        left_after_optimize(&projected(scalar_subquery(correlated()))).as_deref(),
        Some("ScalarSubquery left after optimize")
    );
}

#[test]
fn a_negated_or_correlated_in_subquery_or_exists_left_after_optimize_is_named() {
    let cases = [
        (
            "NOT IN",
            filtered(not_in_subquery(first(), inner())),
            "InSubquery",
        ),
        (
            "correlated IN",
            filtered(in_subquery(first(), correlated())),
            "InSubquery",
        ),
        ("NOT EXISTS", filtered(not_exists(inner())), "Exists"),
        (
            "correlated EXISTS",
            filtered(exists(correlated())),
            "Exists",
        ),
    ];
    for (shape, plan, construct) in cases {
        assert_eq!(
            left_after_optimize(&plan),
            Some(format!("{construct} left after optimize")),
            "{shape}"
        );
    }
}

#[test]
fn a_construct_in_a_middle_part_item_or_node_is_found() {
    let middle_item = LogicalPlanBuilder::from(one_row())
        .project(vec![
            first().alias("#5"),
            exists(inner()).alias("#6"),
            first().alias("#7"),
        ])
        .unwrap()
        .build()
        .unwrap();
    let middle_part = projected(in_subquery(first() + lit(1_i32), inner()));
    let middle_node = LogicalPlanBuilder::from(filtered(exists(inner())))
        .project(vec![first().alias("#8")])
        .unwrap()
        .build()
        .unwrap();
    let cases = [
        ("a middle projection item", middle_item, "Exists"),
        ("a middle part of an expression", middle_part, "InSubquery"),
        ("a middle node of the plan", middle_node, "Exists"),
    ];
    for (shape, plan, construct) in cases {
        assert_eq!(
            left_after_optimize(&plan),
            Some(format!("{construct} left after optimize")),
            "{shape}"
        );
    }
}

#[test]
fn an_outer_reference_of_a_not_null_field_left_after_optimize_is_named() {
    let field = datafusion::arrow::datatypes::Field::new("#9", ArrowType::Int32, false);
    let outer = Expr::OuterReferenceColumn(Arc::new(field), Column::new_unqualified("#9"));
    assert_eq!(
        left_after_optimize(&filtered(first().eq(outer))).as_deref(),
        Some("OuterReferenceColumn left after optimize")
    );
    assert_eq!(
        left_after_optimize(&projected(outer_not_null())).as_deref(),
        Some("OuterReferenceColumn left after optimize")
    );
}

fn outer_not_null() -> Expr {
    let field = datafusion::arrow::datatypes::Field::new("#8", ArrowType::Int64, false);
    Expr::OuterReferenceColumn(Arc::new(field), Column::new_unqualified("#8"))
}
