use datafusion::execution::session_state::SessionStateBuilder;
use repark_function_api::{FunctionId, Mode, Output, ResolvedSignature};
use repark_plan_logical::{
    AggregateCall, AggregateDef, Column, Expr, Grouping, Ids, OuterReference, Plan, Quantifier,
    SortKey, Statement, Subquery, SubqueryKind,
};
use repark_types::{DataType, Scalar};

use super::{LEVELS, OUTSIDE, held};
use crate::Functions;

fn signature(name: &str, arguments: Vec<DataType>, output: DataType) -> ResolvedSignature {
    ResolvedSignature::new(
        FunctionId::builtin(name).unwrap(),
        arguments,
        Output::Value {
            data_type: output,
            nullable: false,
        },
        Mode::new(Vec::new()).unwrap(),
        false,
    )
    .unwrap()
}

fn outer(column: &Column, depth: u32) -> Expr {
    Expr::Outer(OuterReference {
        id: column.id,
        depth,
        data_type: column.data_type.clone(),
        nullable: column.nullable,
    })
}

fn scalar(plan: Plan, correlation: &[&Column]) -> Expr {
    Expr::Subquery(Subquery {
        kind: SubqueryKind::Scalar,
        plan: Box::new(plan),
        correlation: correlation.iter().map(|column| column.id).collect(),
        data_type: DataType::Integer,
        nullable: true,
    })
}

fn one(ids: &mut Ids, value: Expr) -> Plan {
    let column = ids.column("x", DataType::Integer, true);
    Plan::one_row().project(vec![column.define(value)])
}

fn outside(ids: &mut Ids) -> (Column, Plan) {
    let a = ids.column("a", DataType::Integer, false);
    let base = Plan::one_row().project(vec![a.clone().define(Expr::literal(Scalar::Integer(1)))]);
    let counted = ids.column("n", DataType::Long, false);
    let call = AggregateCall {
        signature: signature("count", Vec::new(), DataType::Long),
        arguments: Vec::new(),
        distinct: false,
        filter: None,
        order: Vec::new(),
    };
    let inner = Plan::one_row().aggregate(
        Vec::new(),
        Grouping::Plain,
        vec![AggregateDef {
            column: counted,
            call,
        }],
    );
    let inner = one_on(ids, inner, outer(&a, 1));
    (
        a.clone(),
        base.project(vec![
            a.keep(),
            ids.column("s", DataType::Integer, true)
                .define(scalar(inner, &[&a])),
        ]),
    )
}

fn one_on(ids: &mut Ids, input: Plan, value: Expr) -> Plan {
    let column = ids.column("x", DataType::Integer, true);
    input.project(vec![column.define(value)])
}

fn query(plan: Plan, column: &Column) -> Statement {
    Statement::query(plan, &[(column.id, "a")])
}

fn found(statement: &Statement) -> Option<String> {
    let state = SessionStateBuilder::new().with_default_features().build();
    held(statement, &Functions::of(&state))
}

#[test]
fn an_outer_reference_two_levels_out_is_held_by_its_depth() {
    let mut ids = Ids::new();
    let a = ids.column("a", DataType::Integer, false);
    let base = Plan::one_row().project(vec![a.clone().define(Expr::literal(Scalar::Integer(1)))]);
    let innermost = one(&mut ids, outer(&a, 2));
    let middle = one(&mut ids, scalar(innermost, &[]));
    let plan = base.project(vec![
        a.keep(),
        ids.column("s", DataType::Integer, true)
            .define(scalar(middle, &[])),
    ]);
    assert_eq!(found(&query(plan, &a)).as_deref(), Some(LEVELS));
    let mut ids = Ids::new();
    let a = ids.column("a", DataType::Integer, false);
    let base = Plan::one_row().project(vec![a.clone().define(Expr::literal(Scalar::Integer(1)))]);
    let innermost = one(&mut ids, Expr::literal(Scalar::Integer(2)));
    let middle = one(&mut ids, scalar(innermost, &[]));
    let plan = base.project(vec![
        a.keep(),
        ids.column("s", DataType::Integer, true)
            .define(scalar(middle, &[])),
    ]);
    assert_eq!(found(&query(plan, &a)), None);
}

#[test]
fn a_correlated_scalar_subquery_in_a_sort_key_is_held_by_its_place() {
    let mut ids = Ids::new();
    let a = ids.column("a", DataType::Integer, false);
    let base = Plan::one_row().project(vec![a.clone().define(Expr::literal(Scalar::Integer(1)))]);
    let inner = one(&mut ids, outer(&a, 1));
    let plan = base.sort(vec![SortKey {
        value: scalar(inner, &[&a]),
        ascending: true,
        nulls_first: true,
    }]);
    assert_eq!(
        found(&query(plan, &a)).as_deref(),
        Some("Subquery scalar correlated in Sort")
    );
}

#[test]
fn an_outer_reference_outside_a_filter_is_held() {
    let mut ids = Ids::new();
    let (a, plan) = outside(&mut ids);
    assert_eq!(found(&query(plan, &a)).as_deref(), Some(OUTSIDE));
}

#[test]
fn a_quantified_subquery_is_held_by_its_kind() {
    let mut ids = Ids::new();
    let a = ids.column("a", DataType::Integer, false);
    let base = Plan::one_row().project(vec![a.clone().define(Expr::literal(Scalar::Integer(1)))]);
    let inner = one(&mut ids, Expr::literal(Scalar::Integer(2)));
    let quantified = Expr::Subquery(Subquery {
        kind: SubqueryKind::Quantified {
            value: Box::new(a.reference()),
            comparison: signature(
                ">",
                vec![DataType::Integer, DataType::Integer],
                DataType::Boolean,
            ),
            quantifier: Quantifier::All,
        },
        plan: Box::new(inner),
        correlation: Vec::new(),
        data_type: DataType::Boolean,
        nullable: true,
    });
    let plan = base.filter(quantified);
    assert_eq!(
        found(&query(plan, &a)).as_deref(),
        Some("Subquery quantified")
    );
}

mod branches;

mod sweep;

mod translation;
