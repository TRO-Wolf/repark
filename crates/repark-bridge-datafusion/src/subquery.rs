use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::Field;
use datafusion::common::Column;
use datafusion::logical_expr::{Expr as Built, LogicalPlanBuilder, Operator, scalar_subquery};
use repark_plan_logical::{
    Expr, Grouping, Node, OuterReference, Plan, PlanKind, Statement, Subquery, SubqueryKind, walk,
};

use crate::exprs::kind_name;
use crate::functions::{Functions, Handle, Shape};
use crate::translate::{Step, Stop, Translator};
use crate::types;

pub(crate) const LEVELS: &str = "Subquery correlated more than one level out";

pub(crate) const UNAGGREGATED: &str = "Subquery scalar correlated without an aggregate";

pub(crate) const GROUPED: &str = "Subquery scalar correlated with grouping keys";

pub(crate) const UNEQUAL: &str = "Subquery scalar correlated not by equality";

pub(crate) const OUTSIDE: &str = "Subquery scalar correlated outside a filter";

#[derive(Clone, Copy)]
struct Place {
    holder: PlanKind,
    negated: bool,
}

type Places = HashMap<*const Subquery, Place>;

pub(crate) fn held(statement: &Statement, functions: &Functions) -> Option<String> {
    let places = places(statement, functions);
    let mut found = None;
    walk(statement, &mut |node| {
        if found.is_none() {
            found = node_kind(node, &places, functions);
        }
    });
    found
}

fn node_kind(node: Node<'_>, places: &Places, functions: &Functions) -> Option<String> {
    match node {
        Node::Plan(plan) => match plan.kind() {
            PlanKind::DependentJoin => Some(plan.kind().name().to_string()),
            PlanKind::Generate
            | PlanKind::Window
            | PlanKind::Scan
            | PlanKind::Values
            | PlanKind::Project
            | PlanKind::Filter
            | PlanKind::Join
            | PlanKind::Aggregate
            | PlanKind::Sort
            | PlanKind::Limit
            | PlanKind::SetOperation => None,
        },
        Node::Expr(value) => match value {
            Expr::Subquery(subquery) => kind(
                subquery,
                places.get(&std::ptr::from_ref(subquery)).copied(),
                functions,
            ),
            Expr::Lambda(_) => Some(kind_name(value)),
            Expr::Outer(reference) => (reference.depth > 1).then(|| LEVELS.to_string()),
            Expr::Column(_)
            | Expr::Case(_)
            | Expr::Variable(_)
            | Expr::Literal(_)
            | Expr::Call(_)
            | Expr::Cast(_)
            | Expr::Field(_)
            | Expr::Element(_) => None,
        },
        Node::Scan(_) => None,
    }
}

fn places(statement: &Statement, functions: &Functions) -> Places {
    let mut places = HashMap::new();
    walk(statement, &mut |node| {
        let Node::Plan(plan) = node else {
            return;
        };
        let holder = plan.kind();
        let mut pending: Vec<(&Expr, bool)> = plan
            .expressions()
            .into_iter()
            .map(|value| (value, false))
            .collect();
        while let Some((value, negated)) = pending.pop() {
            if let Expr::Subquery(subquery) = value {
                places.insert(std::ptr::from_ref(subquery), Place { holder, negated });
            }
            let not = matches!(shape(value, functions), Some(Shape::Not));
            pending.extend(value.children().into_iter().map(|child| (child, not)));
        }
    });
    places
}

fn kind(subquery: &Subquery, place: Option<Place>, functions: &Functions) -> Option<String> {
    let negated = place.is_some_and(|place| place.negated);
    let named = match (&subquery.kind, negated) {
        (SubqueryKind::Exists, false) => "Subquery EXISTS",
        (SubqueryKind::Exists, true) => "Subquery NOT EXISTS",
        (SubqueryKind::In { .. }, false) => "Subquery IN",
        (SubqueryKind::In { .. }, true) => "Subquery NOT IN",
        (SubqueryKind::Quantified { .. }, _) => "Subquery quantified",
        (SubqueryKind::Scalar, _) if subquery.correlation.is_empty() => return None,
        (SubqueryKind::Scalar, _) => return correlated(subquery, place, functions),
    };
    Some(named.to_string())
}

fn correlated(subquery: &Subquery, place: Option<Place>, functions: &Functions) -> Option<String> {
    let holder = place.map(|place| place.holder);
    if !matches!(holder, Some(PlanKind::Project | PlanKind::Filter)) {
        let name = holder.map_or("an unknown place", PlanKind::name);
        return Some(format!("Subquery scalar correlated in {name}"));
    }
    aggregated(&subquery.plan)
        .or_else(|| equalities(&subquery.plan, functions))
        .map(str::to_string)
}

fn projected(plan: &Plan) -> &Plan {
    let mut top = plan;
    while let Plan::Project(node) = top {
        top = &node.input;
    }
    top
}

fn aggregated(plan: &Plan) -> Option<&'static str> {
    let mut top = projected(plan);
    if let Plan::Filter(node) = top {
        let under = projected(&node.input);
        if matches!(under, Plan::Aggregate(_)) {
            top = under;
        }
    }
    let Plan::Aggregate(node) = top else {
        return Some(UNAGGREGATED);
    };
    if node.aggregates.is_empty() {
        return Some(UNAGGREGATED);
    }
    if !node.keys.is_empty() || !matches!(node.grouping, Grouping::Plain) {
        return Some(GROUPED);
    }
    None
}

fn equalities(plan: &Plan, functions: &Functions) -> Option<&'static str> {
    let mut plans = vec![plan];
    while let Some(node) = plans.pop() {
        plans.extend(node.inputs());
        if let Plan::Filter(filter) = node {
            let unequal = conjuncts(&filter.condition, functions)
                .into_iter()
                .any(|conjunct| reads_outer(conjunct) && !equality(conjunct, functions));
            if unequal {
                return Some(UNEQUAL);
            }
            continue;
        }
        if node.expressions().into_iter().any(reads_outer) {
            return Some(OUTSIDE);
        }
    }
    None
}

fn conjuncts<'a>(condition: &'a Expr, functions: &Functions) -> Vec<&'a Expr> {
    let mut found = Vec::new();
    let mut pending = vec![condition];
    while let Some(value) = pending.pop() {
        if let Expr::Call(call) = value
            && matches!(shape(value, functions), Some(Shape::Binary(Operator::And)))
        {
            pending.extend(call.arguments.iter());
        } else {
            found.push(value);
        }
    }
    found
}

fn equality(value: &Expr, functions: &Functions) -> bool {
    let Expr::Call(call) = value else {
        return false;
    };
    if !matches!(shape(value, functions), Some(Shape::Binary(Operator::Eq))) {
        return false;
    }
    let [left, right] = call.arguments.as_slice() else {
        return false;
    };
    (inner(left) && !reads(right, is_column)) || (inner(right) && !reads(left, is_column))
}

fn inner(value: &Expr) -> bool {
    is_column(value) || matches!(value, Expr::Cast(cast) if is_column(&cast.input))
}

fn is_column(value: &Expr) -> bool {
    matches!(value, Expr::Column(_))
}

fn reads_outer(value: &Expr) -> bool {
    reads(value, |part| matches!(part, Expr::Outer(_)))
}

fn reads(value: &Expr, found: impl Fn(&Expr) -> bool) -> bool {
    let mut pending = vec![value];
    while let Some(part) = pending.pop() {
        if found(part) {
            return true;
        }
        pending.extend(part.children());
    }
    false
}

fn shape(value: &Expr, functions: &Functions) -> Option<Shape> {
    let Expr::Call(call) = value else {
        return None;
    };
    if let Some(Handle::Shape(shape)) = functions.scalar(call.signature.id()) {
        return Some(*shape);
    }
    None
}

impl Translator<'_> {
    pub(crate) fn subquery(&mut self, subquery: &Subquery, depth: usize) -> Step<Built> {
        if !matches!(subquery.kind, SubqueryKind::Scalar) {
            return Err(Stop::not("Subquery".to_string()));
        }
        let scope = Arc::clone(&self.scope);
        let translated = self.plan(&subquery.plan, depth);
        self.scope = scope;
        let (plan, shows) = translated?;
        if plan.schema().fields().len() == 1 {
            return Ok(scalar_subquery(Arc::new(plan)));
        }
        let first = shows
            .first()
            .ok_or_else(|| Stop::not("Subquery of no column".to_string()))?;
        let plan = LogicalPlanBuilder::from(plan)
            .project(vec![self.naming.column(first.id)])?
            .build()?;
        Ok(scalar_subquery(Arc::new(plan)))
    }

    pub(crate) fn outer(&self, reference: &OuterReference) -> Step<Built> {
        let data_type = types::arrow(&reference.data_type).ok_or_else(|| {
            Stop::not(format!("Outer of {}", reference.data_type.simple_string()))
        })?;
        let name = self.naming.id(reference.id);
        Ok(Built::OuterReferenceColumn(
            Arc::new(Field::new(name.clone(), data_type, reference.nullable)),
            Column::new_unqualified(name),
        ))
    }
}

#[cfg(test)]
mod tests;
