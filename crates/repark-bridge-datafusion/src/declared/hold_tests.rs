use std::sync::Arc;

use datafusion::arrow::datatypes::DataType as ArrowType;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, ScalarUDF, col, lit};

use super::flag_tests::echo;
use super::{Declared, hold};

fn declared_call() -> Expr {
    let udf = Arc::new(ScalarUDF::new_from_impl(Declared {
        inner: echo(true, false),
        bound: ArrowType::Int64,
        nullable: Some(false),
        held: false,
    }));
    Expr::ScalarFunction(ScalarFunction::new_udf(udf, vec![col("column1")]))
}

fn projected(expr: Expr) -> LogicalPlan {
    LogicalPlanBuilder::values(vec![vec![lit(1_i64)]])
        .unwrap()
        .project(vec![
            expr.alias("v"),
            Expr::IsNull(Box::new(col("column1"))).alias("w"),
        ])
        .unwrap()
        .build()
        .unwrap()
}

fn flag(plan: &LogicalPlan) -> bool {
    plan.schema().field(0).is_nullable()
}

#[test]
fn a_held_plan_reports_a_declared_call_nullable_and_unholding_restores_its_flag() {
    let plan = projected(declared_call());
    assert!(!flag(&plan));
    let held = hold(plan, true).unwrap();
    assert!(flag(&held));
    assert!(!flag(&hold(held, false).unwrap()));
}

#[test]
fn a_null_test_over_a_declared_call_survives_the_optimizer_while_held() {
    let state = SessionStateBuilder::new().with_default_features().build();
    let plan = projected(Expr::IsNull(Box::new(declared_call())));
    let optimized = hold(plan, true)
        .and_then(|held| state.optimizer().optimize(held, &state, |_, _| {}))
        .and_then(|optimized| hold(optimized, false))
        .unwrap();
    assert!(
        format!("{}", optimized.display_indent()).contains("echo("),
        "{}",
        optimized.display_indent()
    );
}

#[test]
fn a_union_over_a_declared_call_takes_its_inputs_flags() {
    let left = projected(declared_call());
    let right = projected(declared_call());
    let union = LogicalPlanBuilder::from(left)
        .union(right)
        .unwrap()
        .build()
        .unwrap();
    assert!(!flag(&union));
    let held = hold(union, true).unwrap();
    assert!(flag(&held));
    assert!(!flag(&hold(held, false).unwrap()));
}

#[test]
fn a_plan_with_no_null_test_is_not_held() {
    let plan = LogicalPlanBuilder::values(vec![vec![lit(1_i64)]])
        .unwrap()
        .project(vec![declared_call().alias("v")])
        .unwrap()
        .build()
        .unwrap();
    assert!(!flag(&hold(plan, true).unwrap()));
}
