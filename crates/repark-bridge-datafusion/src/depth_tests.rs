use std::sync::{Arc, Mutex};
use std::thread::ThreadId;

use datafusion::arrow::datatypes::{
    DataType as ArrowType, Field as ArrowField, Schema as ArrowSchema,
};
use datafusion::datasource::empty::EmptyTable;
use datafusion::datasource::provider_as_source;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::TableSource;
use repark_error::stack::CALLER_DEPTH;
use repark_function_api::Mode;
use repark_plan_logical::{
    CastKind, CatalogRef, Expr, Ids, Plan, Scan, Statement, Subquery, SubqueryKind, TableRef,
};
use repark_types::{DataType, Field, Scalar, Schema};

use super::reached;
use crate::translate::{DEPTH, Tables};
use crate::{Functions, Naming, Outcome, bridge_then};

struct Watched {
    source: Arc<dyn TableSource>,
    threads: Mutex<Vec<ThreadId>>,
}

impl Tables for Watched {
    fn source(&self, _catalog: Option<&str>, _name: &[String]) -> Option<Arc<dyn TableSource>> {
        self.threads
            .lock()
            .unwrap()
            .push(std::thread::current().id());
        Some(Arc::clone(&self.source))
    }
}

fn truth(casts: usize) -> Expr {
    let mode = Mode::new(Vec::new()).unwrap();
    (0..casts).fold(Expr::literal(Scalar::Boolean(true)), |value, _| {
        value.cast(DataType::Boolean, false, CastKind::Explicit, mode.clone())
    })
}

fn under(filters: usize, plan: Plan) -> Plan {
    (0..filters).fold(plan, |plan, _| plan.filter(truth(0)))
}

fn filters(levels: usize) -> Plan {
    under(levels - 1, Plan::one_row())
}

fn refused(plan: &Plan) -> String {
    reached(plan).expect_err("refused")
}

#[test]
fn a_plan_is_measured_by_its_levels_up_to_the_bound() {
    for levels in [1, 2, 64, DEPTH] {
        assert_eq!(reached(&filters(levels)).ok(), Some(levels));
    }
    assert_eq!(
        refused(&filters(DEPTH + 1)),
        format!("a plan deeper than {DEPTH}")
    );
}

#[test]
fn an_expression_counts_its_nesting_under_its_node() {
    let plan = Plan::one_row().filter(truth(9));
    assert_eq!(reached(&plan).ok(), Some(11));
    let plan = under(9, Plan::one_row().filter(truth(DEPTH - 11)));
    assert_eq!(reached(&plan).ok(), Some(DEPTH));
    let plan = under(9, Plan::one_row().filter(truth(DEPTH - 10)));
    assert_eq!(refused(&plan), format!("a plan deeper than {DEPTH}"));
}

fn scan(ids: &mut Ids) -> Scan {
    let schema = Schema::new(vec![Field::new("a", DataType::Boolean, false)]);
    Scan::of(
        ids,
        TableRef::new(CatalogRef::Session, &["t"], schema),
        &[0],
        None,
    )
}

fn scanned(levels: usize) -> Statement {
    let mut ids = Ids::new();
    let scan = scan(&mut ids);
    let id = scan.columns[0].column.id;
    Statement::query(under(levels - 1, Plan::Scan(scan)), &[(id, "a")])
}

fn subqueried(levels: usize) -> Statement {
    let mut ids = Ids::new();
    let inner = under(levels - 1, Plan::Scan(scan(&mut ids)));
    let held = Expr::Subquery(Subquery {
        kind: SubqueryKind::Scalar,
        plan: Box::new(inner),
        correlation: Vec::new(),
        data_type: DataType::Boolean,
        nullable: true,
    });
    let x = ids.column("x", DataType::Boolean, true);
    let id = x.id;
    Statement::query(Plan::one_row().project(vec![x.define(held)]), &[(id, "x")])
}

fn left() -> Outcome {
    Outcome::NotBridged("ScalarSubquery left after optimize".to_string())
}

fn input(statement: &Statement) -> &Plan {
    let Statement::Query(query) = statement else {
        panic!("not a query");
    };
    &query.input
}

fn planned(levels: usize) -> (Vec<ThreadId>, ThreadId, Outcome) {
    run(&scanned(levels), levels)
}

fn run(statement: &Statement, levels: usize) -> (Vec<ThreadId>, ThreadId, Outcome) {
    let state = SessionStateBuilder::new().with_default_features().build();
    let functions = Functions::of(&state);
    let schema = ArrowSchema::new(vec![ArrowField::new("a", ArrowType::Boolean, false)]);
    let watched = Watched {
        source: provider_as_source(Arc::new(EmptyTable::new(Arc::new(schema)))),
        threads: Mutex::new(Vec::new()),
    };
    assert_eq!(reached(input(statement)).ok(), Some(levels));
    let (then, outcome) = bridge_then(
        statement,
        &state,
        &functions,
        &watched,
        Naming::Hash,
        |report| (std::thread::current().id(), report.outcome),
    );
    (watched.threads.into_inner().unwrap(), then, outcome)
}

#[test]
fn a_plan_past_the_caller_depth_is_planned_and_its_report_consumed_on_its_own_thread() {
    let caller = std::thread::current().id();
    let (threads, then, outcome) = planned(CALLER_DEPTH);
    assert_eq!(outcome, Outcome::Bridged);
    assert_eq!(threads, vec![caller]);
    assert_eq!(then, caller);
    let (threads, then, outcome) = planned(CALLER_DEPTH + 1);
    assert_eq!(outcome, Outcome::Bridged);
    assert_eq!(threads, vec![then]);
    assert_ne!(then, caller);
}

#[test]
fn a_subquery_plan_counts_its_levels_under_its_expression() {
    for levels in [1, 2, 64, DEPTH - 2] {
        assert_eq!(reached(input(&subqueried(levels))).ok(), Some(levels + 2));
    }
    assert_eq!(
        refused(input(&subqueried(DEPTH - 1))),
        format!("a plan deeper than {DEPTH}")
    );
}

#[test]
fn a_subquery_past_the_caller_depth_is_planned_on_its_own_thread() {
    let caller = std::thread::current().id();
    let (threads, then, outcome) = run(&subqueried(8), 10);
    assert_eq!(outcome, left());
    assert_eq!(threads, vec![caller]);
    assert_eq!(then, caller);
    let (threads, then, outcome) = run(&subqueried(CALLER_DEPTH - 1), CALLER_DEPTH + 1);
    assert_eq!(outcome, left());
    assert_eq!(threads, vec![then]);
    assert_ne!(then, caller);
}
