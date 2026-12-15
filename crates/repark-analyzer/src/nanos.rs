use repark_error::{Condition, Error};
use repark_plan_logical::{CastKind, Expr, Node, Plan, SetKind, Statement as Bound, walk};
use repark_plan_spec::Origin;
use repark_types::DataType;

use crate::analyze::Binder;
use crate::rules::Nanos;
use crate::unsupported::Unsupported;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reached {
    No,
    Yes,
}

pub(crate) fn refused(binder: &Binder<'_>, error: Error, origin: &Origin) -> Error {
    if binder.nanos == Reached::No || error.condition() == Condition::ReparkNotSupportedYet {
        return error;
    }
    binder.refuse(&Unsupported::Nanosecond("a refusal"), origin)
}

pub(crate) fn fence(binder: &Binder<'_>, bound: &Bound, origin: &Origin) -> Result<(), Error> {
    let types = binder.types();
    let mut found: Option<&'static str> = None;
    walk(bound, &mut |node: Node<'_>| {
        if found.is_none() {
            found = site(node).and_then(|site| types.nanos(&site));
        }
    });
    match found {
        Some(what) => Err(binder.refuse(&Unsupported::Nanosecond(what), origin)),
        None => Ok(()),
    }
}

pub(crate) fn involves(expr: &Expr) -> bool {
    let mut pending = vec![expr];
    while let Some(current) = pending.pop() {
        if holds(current) {
            return true;
        }
        pending.extend(current.children());
    }
    false
}

#[must_use]
pub fn over_nanos(bound: &Bound) -> bool {
    let mut found = bound
        .output()
        .iter()
        .any(|shown| shown.column.data_type.holds_nanos());
    walk(bound, &mut |node: Node<'_>| {
        found = found || node_holds(node);
    });
    found
}

fn node_holds(node: Node<'_>) -> bool {
    match node {
        Node::Scan(scan) => scan
            .columns
            .iter()
            .any(|scanned| scanned.column.data_type.holds_nanos()),
        Node::Expr(expr) => holds(expr),
        Node::Plan(plan) => plan
            .shows_from(Vec::new())
            .iter()
            .any(|shown| shown.data_type.holds_nanos()),
    }
}

fn holds(expr: &Expr) -> bool {
    expr.data_type().holds_nanos()
}

fn site(node: Node<'_>) -> Option<Nanos<'_>> {
    match node {
        Node::Scan(_) => None,
        Node::Expr(expr) => expr_site(expr),
        Node::Plan(plan) => plan_site(plan).map(Nanos::Kind),
    }
}

fn expr_site(expr: &Expr) -> Option<Nanos<'_>> {
    let result = expr.data_type();
    let arguments: Vec<_> = expr.children().into_iter().map(Expr::data_type).collect();
    if !result.holds_nanos() && !arguments.iter().any(DataType::holds_nanos) {
        return None;
    }
    Some(match expr {
        Expr::Column(_) => Nanos::Read,
        Expr::Literal(_) => Nanos::Literal,
        Expr::Cast(cast) => Nanos::Cast {
            from: cast.input.data_type(),
            to: &cast.data_type,
            implicit: cast.kind == CastKind::Implicit,
        },
        Expr::Call(call) => Nanos::Call {
            function: call.signature.id(),
            arguments,
            result,
        },
        Expr::Case(_) => Nanos::Case { arguments, result },
        Expr::Outer(_) => Nanos::Kind("an outer reference"),
        Expr::Variable(_) => Nanos::Kind("a variable"),
        Expr::Field(_) => Nanos::Kind("a field access"),
        Expr::Element(_) => Nanos::Kind("an element access"),
        Expr::Lambda(_) => Nanos::Kind("a lambda"),
        Expr::Subquery(_) => Nanos::Kind("a subquery"),
    })
}

fn plan_site(plan: &Plan) -> Option<&'static str> {
    match plan {
        Plan::Aggregate(aggregate) => (plan
            .shows()
            .iter()
            .any(|shown| shown.data_type.holds_nanos())
            || aggregate
                .aggregates
                .iter()
                .any(|def| def.call.arguments.iter().any(holds)))
        .then_some("an aggregate or a group key"),
        Plan::Window(window) => window
            .functions
            .iter()
            .any(|def| {
                def.column.data_type.holds_nanos()
                    || def.call.partition.iter().any(holds)
                    || def.call.order.iter().any(|key| holds(&key.value))
            })
            .then_some("a window"),
        Plan::Sort(sort) => sort
            .keys
            .iter()
            .any(|key| holds(&key.value))
            .then_some("a sort key"),
        Plan::Generate(generate) => (generate
            .columns
            .iter()
            .any(|column| column.data_type.holds_nanos())
            || generate.call.arguments.iter().any(holds))
        .then_some("a generator"),
        Plan::SetOperation(set) => (set
            .columns
            .iter()
            .any(|column| column.data_type.holds_nanos())
            && (set.distinct || !matches!(set.kind, SetKind::Union)))
        .then_some("a distinct set operation"),
        Plan::Scan(_)
        | Plan::Values(_)
        | Plan::Project(_)
        | Plan::Filter(_)
        | Plan::Join(_)
        | Plan::DependentJoin(_)
        | Plan::Limit(_) => None,
    }
}
