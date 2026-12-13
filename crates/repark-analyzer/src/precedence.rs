use repark_error::{Error, QueryContext};
use repark_function_api::{MAX_ARGUMENTS, Written};
use repark_plan_spec::{
    CallScope, Expr, ExprKind, FilterClause, JoinCondition, NullTreatment, Origin, Relation,
    RelationKind, Statement, StatementKind, Visit, Walk,
};

use crate::analyze::{Binder, Inputs};
use crate::rules::{Seat, Standing};
use crate::unsupported::{Unsupported, not_supported_yet};

const RETRIES: usize = 8;

type Span = (usize, usize);

struct Place {
    node: usize,
    span: Span,
    seat: Seat,
}

enum Fault {
    Unknown(String, Origin),
    Count(String, usize, Origin),
    Unheld(Span),
}

pub(crate) fn span_of(error: &Error) -> Option<Span> {
    match error.context() {
        Some(QueryContext::Fragment(fragment)) => Some((fragment.span.start, fragment.span.stop)),
        Some(QueryContext::Position(_) | QueryContext::Command(_)) | None => None,
    }
}

fn direct(relation: &Relation) -> Vec<(&Expr, Seat)> {
    if let RelationKind::Project { items, .. } = &relation.kind {
        return items.iter().map(|item| (item, Seat::Other)).collect();
    }
    if let RelationKind::Filter {
        condition, clause, ..
    } = &relation.kind
    {
        let seat = match clause {
            FilterClause::Having => Seat::Having,
            FilterClause::Where | FilterClause::Qualify => Seat::Other,
        };
        return vec![(condition, seat)];
    }
    if let RelationKind::Join {
        condition: JoinCondition::On { condition },
        ..
    } = &relation.kind
    {
        return vec![(condition, Seat::Other)];
    }
    if let RelationKind::Aggregate {
        grouping, items, ..
    } = &relation.kind
    {
        let items = items.iter().map(|item| (item, Seat::Items));
        return items
            .chain(grouping.iter().map(|key| (key, Seat::Grouping)))
            .collect();
    }
    if let RelationKind::Sort { order, .. } = &relation.kind {
        return order
            .iter()
            .map(|item| (&item.value, Seat::Order))
            .collect();
    }
    Vec::new()
}

fn spanned(expr: &Expr) -> Option<Span> {
    expr.origin.span().map(|span| (span.start, span.stop))
}

fn holds(outer: Span, inner: Span) -> bool {
    outer.0 <= inner.0 && inner.1 <= outer.1
}

fn is_subquery(expr: &Expr) -> bool {
    matches!(
        expr.kind,
        ExprKind::ScalarSubquery { .. } | ExprKind::Exists { .. } | ExprKind::InSubquery { .. }
    )
}

fn aggregated(binder: &Binder<'_>, condition: &Expr) -> Vec<Span> {
    let mut calls = Vec::new();
    let mut nested = Vec::new();
    condition.walk(&mut |visit| {
        let Visit::Expr(expr) = visit else {
            return;
        };
        if is_subquery(expr) {
            nested.extend(spanned(expr));
        }
        if let ExprKind::Call { name, args, .. } = &expr.kind
            && let Some([single]) = name.parts()
            && binder.is_aggregate(single, args.len())
        {
            calls.extend(spanned(expr));
        }
    });
    calls.retain(|call| !nested.iter().any(|outer| holds(*outer, *call)));
    calls
}

fn places(query: &Relation, binder: &Binder<'_>) -> Vec<Place> {
    let mut found = Vec::new();
    query.walk(&mut |visit| {
        if let Visit::Relation(relation) = visit {
            let node = std::ptr::from_ref(relation) as usize;
            for (expr, seat) in direct(relation) {
                if let Some(span) = spanned(expr) {
                    found.push(Place { node, span, seat });
                }
                if seat == Seat::Having {
                    found.extend(aggregated(binder, expr).into_iter().map(|span| Place {
                        node,
                        span,
                        seat: Seat::HavingAggregate,
                    }));
                }
            }
        }
    });
    found
}

fn innermost(places: &[Place], at: Span) -> Option<&Place> {
    places
        .iter()
        .filter(|place| holds(place.span, at))
        .min_by_key(|place| place.span.1.saturating_sub(place.span.0))
}

fn home(places: &[Place], at: Span) -> Option<usize> {
    innermost(places, at).map(|place| place.node)
}

fn seat(places: &[Place], at: Span) -> Seat {
    innermost(places, at).map_or(Seat::Other, |place| place.seat)
}

fn apart(statement: &Statement, at: Span, call: Span) -> bool {
    let mut found = false;
    statement.walk(&mut |visit| {
        if let Visit::Expr(expr) = visit
            && is_subquery(expr)
            && let Some(span) = spanned(expr)
            && holds(span, at)
            && !holds(span, call)
        {
            found = true;
        }
    });
    found
}

fn fault(binder: &Binder<'_>, expr: &Expr) -> Option<Fault> {
    let ExprKind::Call {
        name,
        args,
        distinct,
        filter,
        nulls,
        within_group,
        scope,
    } = &expr.kind
    else {
        return None;
    };
    let [single] = name.parts()? else {
        return None;
    };
    let operators = binder.inputs.dialect.operators();
    let between = operators.between().is_some_and(|form| {
        args.len() == 3
            && binder
                .inputs
                .dialect
                .identifiers()
                .same(single, form.name, false)
    });
    let special = crate::structure::constructor(name, scope).is_some()
        || crate::group::grouping::which(single).is_some()
        || between
        || binder.is_zip(single)
        || *distinct
        || filter.is_some()
        || !matches!(nulls, NullTreatment::Unspecified)
        || !within_group.is_empty()
        || !matches!(scope, CallScope::Any)
        || args
            .iter()
            .any(|arg| matches!(arg.kind, ExprKind::Lambda { .. }));
    if special || args.len() > MAX_ARGUMENTS {
        return None;
    }
    let positional = vec![Written::Positional; args.len()];
    let functions = binder.inputs.functions;
    if functions.resolve(single, &positional).is_ok() {
        return None;
    }
    if !functions.candidates(&single.to_lowercase()).is_empty() {
        return Some(Fault::Count(
            single.clone(),
            args.len(),
            expr.origin.clone(),
        ));
    }
    if binder.inputs.dialect.precedence().registered(single) {
        return spanned(expr).map(Fault::Unheld);
    }
    Some(Fault::Unknown(single.clone(), expr.origin.clone()))
}

fn unheld(statement: &Statement, binder: &Binder<'_>) -> Vec<Span> {
    faults(statement, binder)
        .into_iter()
        .filter_map(|fault| match fault {
            Fault::Unheld(span) => Some(span),
            Fault::Unknown(..) | Fault::Count(..) => None,
        })
        .collect()
}

fn faults(statement: &Statement, binder: &Binder<'_>) -> Vec<Fault> {
    let mut found = Vec::new();
    statement.walk(&mut |visit| {
        if let Visit::Expr(expr) = visit {
            found.extend(fault(binder, expr));
        }
    });
    found
}

pub(crate) fn called(statement: &Statement, inputs: &Inputs<'_>, error: Error) -> Error {
    if !inputs.dialect.precedence().calls_first() {
        return error;
    }
    let Ok(binder) = Binder::new(inputs, &statement.origin) else {
        return error;
    };
    let unknown = faults(statement, &binder)
        .into_iter()
        .find_map(|fault| match fault {
            Fault::Unknown(name, origin) => Some((name, origin)),
            Fault::Count(..) | Fault::Unheld(_) => None,
        });
    match unknown {
        Some((name, origin)) => {
            not_supported_yet(&Unsupported::UnknownFunction(name), &origin, inputs.text)
        }
        None => error,
    }
}

fn miscounted(statement: &Statement, inputs: &Inputs<'_>) -> Option<(Span, Error)> {
    if !inputs.dialect.precedence().calls_first() {
        return None;
    }
    let binder = Binder::new(inputs, &statement.origin).ok()?;
    let mut counted = None;
    for fault in faults(statement, &binder) {
        match fault {
            Fault::Unknown(..) => return None,
            Fault::Count(name, count, origin) => {
                counted.get_or_insert((name, count, origin));
            }
            Fault::Unheld(_) => {}
        }
    }
    let (name, count, origin) = counted?;
    let call = origin.span().map(|span| (span.start, span.stop))?;
    let what = Unsupported::ArgumentCount(name, count);
    Some((call, not_supported_yet(&what, &origin, inputs.text)))
}

pub(crate) fn winner(
    statement: &Statement,
    query: &Relation,
    inputs: &Inputs<'_>,
    error: Error,
) -> Error {
    let error = ranked(statement, query, inputs, error);
    let Some((call, fallback)) = miscounted(statement, inputs) else {
        return error;
    };
    let Ok(binder) = Binder::new(inputs, &statement.origin) else {
        return fallback;
    };
    let places = places(query, &binder);
    let unheld = unheld(statement, &binder);
    let precedence = inputs.dialect.precedence();
    let mut standing = vec![Standing::Call(seat(&places, call))];
    let beats = |next: &Error, at: Span, standing: &[Standing]| {
        let condition = next.condition();
        precedence.eager(condition)
            && !apart(statement, at, call)
            && !standing
                .iter()
                .any(|before| precedence.yields(condition, seat(&places, at), *before))
    };
    if let Some(at) = span_of(&error)
        && at != call
        && beats(&error, at, &standing)
    {
        return error;
    }
    let node = home(&places, call);
    let mut stand_ins = vec![call];
    for _ in 0..RETRIES {
        let Ok(mut binder) = Binder::new(inputs, &statement.origin) else {
            break;
        };
        binder.stand_ins.clone_from(&stand_ins);
        let Err(next) = binder.query(query, &[]) else {
            break;
        };
        let Some(at) = span_of(&next) else {
            break;
        };
        if stand_ins.contains(&at) || node.is_none() || home(&places, at) != node {
            break;
        }
        if unheld.contains(&at) {
            stand_ins.push(at);
            continue;
        }
        if beats(&next, at, &standing) {
            return next;
        }
        if !precedence.deferred(next.condition()) {
            break;
        }
        standing.push(Standing::Column(seat(&places, at)));
        stand_ins.push(at);
    }
    fallback
}

fn ranked(statement: &Statement, query: &Relation, inputs: &Inputs<'_>, error: Error) -> Error {
    let error = called(statement, inputs, error);
    let precedence = inputs.dialect.precedence();
    let late = precedence.late(error.condition());
    let Ok(binder) = Binder::new(inputs, &statement.origin) else {
        return error;
    };
    let unheld = unheld(statement, &binder);
    let Some(first) = span_of(&error) else {
        return error;
    };
    if !late && !unheld.contains(&first) && !precedence.deferred(error.condition()) {
        return error;
    }
    let places = places(query, &binder);
    let Some(node) = home(&places, first) else {
        return error;
    };
    let mut stand_ins = vec![first];
    for _ in 0..RETRIES {
        let Ok(mut binder) = Binder::new(inputs, &statement.origin) else {
            break;
        };
        binder.stand_ins.clone_from(&stand_ins);
        let Err(next) = binder.query(query, &[]) else {
            break;
        };
        let Some(at) = span_of(&next) else {
            break;
        };
        if stand_ins.contains(&at) || home(&places, at) != Some(node) {
            break;
        }
        if unheld.contains(&at) {
            stand_ins.push(at);
            continue;
        }
        let condition = next.condition();
        let yields = stand_ins
            .iter()
            .filter(|stood| !unheld.contains(stood))
            .any(|stood| {
                let before = Standing::Column(seat(&places, *stood));
                precedence.yields(condition, seat(&places, at), before)
            });
        let wins = if late {
            precedence.deferred(condition)
        } else {
            precedence.eager(condition) && !yields
        };
        if wins {
            return next;
        }
        let again = if late {
            precedence.late(condition)
        } else {
            precedence.deferred(condition)
        };
        if !again {
            break;
        }
        stand_ins.push(at);
    }
    error
}

pub(crate) fn changed(statement: &Statement, inputs: &Inputs<'_>, error: Error) -> Error {
    let error = merged(statement, inputs, error);
    let Some((call, fallback)) = miscounted(statement, inputs) else {
        return error;
    };
    let merge = matches!(statement.kind, StatementKind::Merge { .. });
    match span_of(&error) {
        Some(at)
            if !merge
                && at != call
                && inputs.dialect.precedence().eager(error.condition())
                && !apart(statement, at, call) =>
        {
            error
        }
        Some(_) | None => fallback,
    }
}

fn merged(statement: &Statement, inputs: &Inputs<'_>, error: Error) -> Error {
    let error = called(statement, inputs, error);
    let StatementKind::Merge {
        target,
        source,
        condition,
        clauses,
        ..
    } = &statement.kind
    else {
        return error;
    };
    let precedence = inputs.dialect.precedence();
    let conditions: Vec<Span> = std::iter::once(condition)
        .chain(
            clauses
                .iter()
                .filter_map(|clause| clause.condition.as_ref()),
        )
        .filter_map(|expr| expr.origin.span())
        .map(|span| (span.start, span.stop))
        .collect();
    let within = |at: Span| {
        conditions
            .iter()
            .any(|span| span.0 <= at.0 && at.1 <= span.1)
    };
    let Some(first) = span_of(&error) else {
        return error;
    };
    if !precedence.deferred(error.condition()) || !within(first) {
        return error;
    }
    let mut stand_ins = vec![first];
    for _ in 0..RETRIES {
        let Ok(mut binder) = Binder::new(inputs, &statement.origin) else {
            break;
        };
        binder.stand_ins.clone_from(&stand_ins);
        let Err(next) = binder.merge(target, source, condition, clauses, &statement.origin) else {
            break;
        };
        let Some(at) = span_of(&next) else {
            break;
        };
        if stand_ins.contains(&at) || !precedence.deferred(next.condition()) {
            break;
        }
        if !within(at) {
            return next;
        }
        stand_ins.push(at);
    }
    error
}
