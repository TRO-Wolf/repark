use std::sync::Arc;

use datafusion::arrow::datatypes::DataType as ArrowType;
use datafusion::common::DFSchema;
use datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::{Expr as Built, TableSource};
use repark_plan_logical::{Ids, OuterReference, Plan, Subquery, SubqueryKind};
use repark_types::{DataType, Scalar};

use crate::translate::{DEPTH, Stop, Tables, Translator};
use crate::{Functions, Naming};

struct Nowhere;

impl Tables for Nowhere {
    fn source(&self, _catalog: Option<&str>, _name: &[String]) -> Option<Arc<dyn TableSource>> {
        None
    }
}

fn state() -> SessionState {
    SessionStateBuilder::new().with_default_features().build()
}

fn subquery(kind: SubqueryKind, plan: Plan) -> Subquery {
    Subquery {
        kind,
        plan: Box::new(plan),
        correlation: Vec::new(),
        data_type: DataType::Integer,
        nullable: true,
    }
}

fn stopped(found: Result<Built, Stop>) -> String {
    match found {
        Err(Stop::Not(what)) => what,
        Err(Stop::Fail(error)) => panic!("failed: {error}"),
        Ok(built) => panic!("built {built}"),
    }
}

#[test]
fn only_a_scalar_subquery_translates() {
    let state = state();
    let functions = Functions::of(&state);
    let mut translator = Translator::new(Naming::Hash, &functions, &state, &Nowhere);
    let exists = subquery(SubqueryKind::Exists, Plan::one_row());
    assert_eq!(stopped(translator.subquery(&exists, 0)), "Subquery");
    let listed = subquery(
        SubqueryKind::In {
            values: vec![literal(1)],
        },
        Plan::one_row(),
    );
    assert_eq!(stopped(translator.subquery(&listed, 0)), "Subquery");
}

#[test]
fn a_subquery_of_two_columns_answers_its_first_and_one_of_none_stops() {
    let state = state();
    let functions = Functions::of(&state);
    let mut ids = Ids::new();
    let x = ids.column("x", DataType::Integer, false);
    let y = ids.column("y", DataType::Integer, false);
    let plan = || {
        Plan::one_row().project(vec![
            x.clone().define(literal(1)),
            y.clone().define(literal(2)),
        ])
    };
    for naming in crate::NAMINGS {
        let mut translator = Translator::new(naming, &functions, &state, &Nowhere);
        let built = translator.subquery(&subquery(SubqueryKind::Scalar, plan()), 0);
        let Ok(Built::ScalarSubquery(made)) = built else {
            panic!("not a scalar subquery");
        };
        let fields = made.subquery.schema().fields();
        assert_eq!(fields.len(), 1, "{naming:?}");
        assert_eq!(fields[0].name(), &naming.id(x.id), "{naming:?}");
    }
    let mut translator = Translator::new(Naming::Hash, &functions, &state, &Nowhere);
    let none = subquery(SubqueryKind::Scalar, Plan::one_row());
    assert_eq!(
        stopped(translator.subquery(&none, 0)),
        "Subquery of no column"
    );
}

#[test]
fn a_subquery_of_one_column_answers_its_plan_as_translated() {
    let state = state();
    let functions = Functions::of(&state);
    let mut ids = Ids::new();
    let x = ids.column("x", DataType::Integer, false);
    let plan = || Plan::one_row().project(vec![x.clone().define(literal(1))]);
    for naming in crate::NAMINGS {
        let mut translator = Translator::new(naming, &functions, &state, &Nowhere);
        let Ok((direct, _)) = translator.plan(&plan(), 0) else {
            panic!("the plan translates");
        };
        let mut translator = Translator::new(naming, &functions, &state, &Nowhere);
        let built = translator.subquery(&subquery(SubqueryKind::Scalar, plan()), 0);
        let Ok(Built::ScalarSubquery(made)) = built else {
            panic!("not a scalar subquery");
        };
        assert_eq!(made.subquery.as_ref(), &direct, "{naming:?}");
    }
}

fn literal(value: i32) -> repark_plan_logical::Expr {
    repark_plan_logical::Expr::literal(Scalar::Integer(value))
}

#[test]
fn a_subquery_plan_counts_on_from_its_expression_depth_and_leaves_the_scope_as_it_was() {
    let state = state();
    let functions = Functions::of(&state);
    let mut ids = Ids::new();
    let x = ids.column("x", DataType::Integer, false);
    let plan = Plan::one_row().project(vec![x.define(literal(1))]);
    let mut translator = Translator::new(Naming::Hash, &functions, &state, &Nowhere);
    let scope = Arc::new(DFSchema::empty());
    translator.scope = Arc::clone(&scope);
    let one = subquery(SubqueryKind::Scalar, plan);
    assert!(translator.subquery(&one, 0).is_ok());
    assert!(Arc::ptr_eq(&translator.scope, &scope));
    assert_eq!(
        stopped(translator.subquery(&one, DEPTH - 1)),
        format!("a plan deeper than {DEPTH}")
    );
    assert!(translator.subquery(&one, DEPTH - 2).is_ok());
}

#[test]
fn an_outer_reference_is_named_by_its_id_with_its_type_and_nullability() {
    let state = state();
    let functions = Functions::of(&state);
    let mut ids = Ids::new();
    let a = ids.column("a", DataType::Integer, true);
    for naming in crate::NAMINGS {
        let translator = Translator::new(naming, &functions, &state, &Nowhere);
        for nullable in [true, false] {
            let reference = OuterReference {
                id: a.id,
                depth: 1,
                data_type: DataType::Integer,
                nullable,
            };
            let Ok(Built::OuterReferenceColumn(field, column)) = translator.outer(&reference)
            else {
                panic!("not an outer reference");
            };
            assert_eq!(field.name(), &naming.id(a.id));
            assert_eq!(field.data_type(), &ArrowType::Int32);
            assert_eq!(field.is_nullable(), nullable);
            assert_eq!(column.name, naming.id(a.id));
            assert_eq!(column.relation, None);
        }
    }
    let translator = Translator::new(Naming::Hash, &functions, &state, &Nowhere);
    let variant = OuterReference {
        id: a.id,
        depth: 1,
        data_type: DataType::Variant,
        nullable: true,
    };
    assert_eq!(
        stopped(translator.outer(&variant)),
        format!("Outer of {}", DataType::Variant.simple_string())
    );
}
