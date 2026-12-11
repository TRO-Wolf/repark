use repark_function_api::Output;
use repark_plan_logical::{Call, CastKind, Expr as Bound};
use repark_types::{DataType, Scalar};

use crate::rules::Canonical;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Form {
    Leaf(String),
    Node(String, Vec<Form>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    Same,
    Unsure,
    Different,
}

pub(crate) struct Side<'a> {
    pub value: &'a Bound,
    pub varies: bool,
}

pub(crate) fn form(expr: &Bound, canon: &Canonical) -> Form {
    match expr {
        Bound::Column(found) => Form::Leaf(format!("column {:?}", found.id)),
        Bound::Outer(found) => Form::Leaf(format!("outer {:?} {}", found.id, found.depth)),
        Bound::Variable(found) => Form::Leaf(format!("variable {:?}", found.id)),
        Bound::Literal(value) => Form::Leaf(format!("literal {value:?}")),
        Bound::Subquery(_) => Form::Leaf("subquery".to_string()),
        Bound::Call(call) => called(call, canon),
        Bound::Cast(cast) => Form::Node(
            format!(
                "cast {:?} {} {:?} {:?}",
                cast.data_type, cast.nullable, cast.kind, cast.mode
            ),
            vec![form(&cast.input, canon)],
        ),
        Bound::Case(case) => {
            let mut children = Vec::with_capacity(case.branches.len() * 2 + 1);
            for branch in &case.branches {
                children.push(form(&branch.condition, canon));
                children.push(form(&branch.value, canon));
            }
            if let Some(otherwise) = &case.otherwise {
                children.push(form(otherwise, canon));
            }
            Form::Node(
                format!(
                    "case {} {} {:?} {}",
                    case.branches.len(),
                    case.otherwise.is_some(),
                    case.data_type,
                    case.nullable
                ),
                children,
            )
        }
        Bound::Field(access) => Form::Node(
            format!(
                "field {} {:?} {}",
                access.ordinal, access.data_type, access.nullable
            ),
            vec![form(&access.input, canon)],
        ),
        Bound::Element(access) => Form::Node(
            format!(
                "element {:?} {:?} {}",
                access.mode, access.data_type, access.nullable
            ),
            vec![form(&access.input, canon), form(&access.key, canon)],
        ),
        Bound::Lambda(lambda) => {
            let ids: Vec<_> = lambda.parameters.iter().map(|column| column.id).collect();
            Form::Node(format!("lambda {ids:?}"), vec![form(&lambda.body, canon)])
        }
    }
}

fn rest_of(call: &Call) -> String {
    format!(
        "{:?} {:?} {}",
        call.signature.output(),
        call.signature.mode(),
        call.signature.can_fail()
    )
}

fn called(call: &Call, canon: &Canonical) -> Form {
    let name = call.signature.id().name();
    if name == canon.negation
        && let [Bound::Call(inner)] = call.arguments.as_slice()
        && let Some((_, flipped)) = canon
            .complements
            .iter()
            .find(|(from, _)| *from == inner.signature.id().name())
    {
        let children = inner.arguments.iter().map(|a| form(a, canon)).collect();
        let free = free(flipped, inner, canon);
        return shaped(flipped, &rest_of(inner), children, free, canon);
    }
    let children = call.arguments.iter().map(|a| form(a, canon)).collect();
    shaped(
        name,
        &rest_of(call),
        children,
        free(name, call, canon),
        canon,
    )
}

fn free(name: &str, call: &Call, canon: &Canonical) -> bool {
    let Some((_, domain)) = canon.domains.iter().find(|(chained, _)| *chained == name) else {
        return true;
    };
    matches!(call.signature.output(), Output::Value { data_type, .. } if domain.holds(data_type))
        && call
            .arguments
            .iter()
            .all(|argument| domain.holds(&argument.data_type()))
}

fn shaped(
    written: &str,
    rest: &str,
    mut children: Vec<Form>,
    free: bool,
    canon: &Canonical,
) -> Form {
    let mut name = written;
    if children.len() == 2
        && let Some((_, to)) = canon.mirrored.iter().find(|(from, _)| *from == written)
    {
        children.reverse();
        name = to;
    }
    let tag = if free {
        format!("{name} {rest}")
    } else {
        format!("{name} {rest} as written")
    };
    if canon.unordered.contains(&name) {
        children.sort();
    } else if free && canon.chained.contains(&name) {
        children = children
            .into_iter()
            .flat_map(|child| match child {
                Form::Node(inner, grand) if inner == tag => grand,
                other @ (Form::Leaf(_) | Form::Node(..)) => vec![other],
            })
            .collect();
        children.sort();
    } else if name == canon.listed
        && let Some((_, listed)) = children.split_first_mut()
    {
        listed.sort();
    }
    Form::Node(tag, children)
}

fn leaf_count(expr: &Bound) -> usize {
    let mut pending = vec![expr];
    let mut found = 0;
    while let Some(current) = pending.pop() {
        if current.children().is_empty() {
            found += 1;
        }
        pending.extend(current.children());
    }
    found
}

fn holds(expr: &Bound, test: &dyn Fn(&Bound) -> bool) -> bool {
    let mut pending = vec![expr];
    while let Some(current) = pending.pop() {
        if test(current) {
            return true;
        }
        pending.extend(current.children());
    }
    false
}

pub(crate) fn same(left: &Bound, right: &Bound, canon: &Canonical) -> bool {
    if left == right {
        return true;
    }
    let subquery = |expr: &Bound| matches!(expr, Bound::Subquery(_));
    if leaf_count(left) != leaf_count(right) || holds(left, &subquery) || holds(right, &subquery) {
        return false;
    }
    form(left, canon) == form(right, canon)
}

fn summed(expr: &Bound, canon: &Canonical) -> bool {
    let Bound::Call(call) = expr else {
        return false;
    };
    call.signature.id().name() == canon.summed
}

fn decimal_chain(call: &Call, canon: &Canonical) -> bool {
    let decimal = |data_type: &DataType| matches!(data_type, DataType::Decimal(_));
    let typed = call.arguments.iter().any(|a| decimal(&a.data_type()))
        || matches!(call.signature.output(), Output::Value { data_type, .. } if decimal(data_type));
    typed
        && call.arguments.iter().any(|argument| {
            let mut current = argument;
            while let Bound::Cast(cast) = current {
                current = &cast.input;
            }
            summed(current, canon)
        })
}

fn shape(expr: &Bound, canon: &Canonical) -> bool {
    holds(expr, &|current| match current {
        Bound::Call(call) => {
            let name = call.signature.id().name();
            canon.unsure.contains(&name)
                || canon
                    .unsure_prefixes
                    .iter()
                    .any(|prefix| name.starts_with(prefix))
                || (name == canon.summed && decimal_chain(call, canon))
        }
        Bound::Cast(cast) => cast.kind == CastKind::Try,
        Bound::Lambda(_) | Bound::Element(_) => true,
        Bound::Column(_)
        | Bound::Outer(_)
        | Bound::Variable(_)
        | Bound::Literal(_)
        | Bound::Case(_)
        | Bound::Field(_)
        | Bound::Subquery(_) => false,
    })
}

fn valued(value: &Scalar) -> String {
    let text = match value {
        Scalar::Byte(number) => i64::from(*number).to_string(),
        Scalar::Short(number) => i64::from(*number).to_string(),
        Scalar::Integer(number) => i64::from(*number).to_string(),
        Scalar::Long(number) => number.to_string(),
        Scalar::Float(number) => f64::from(*number).to_string(),
        Scalar::Double(number) => number.to_string(),
        Scalar::Decimal(decimal) => format!("{decimal:?}"),
        Scalar::Null(_) => return "null".to_string(),
        Scalar::Boolean(_)
        | Scalar::String(..)
        | Scalar::Char(_)
        | Scalar::Binary(_)
        | Scalar::Date(_)
        | Scalar::Timestamp(_)
        | Scalar::TimestampNtz(_)
        | Scalar::Time(_)
        | Scalar::CalendarInterval(_)
        | Scalar::YearMonthInterval(_)
        | Scalar::DayTimeInterval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Struct(_) => return format!("{value:?}"),
    };
    if text.contains('.') {
        text.trim_end_matches('0').trim_end_matches('.').to_string()
    } else {
        text
    }
}

fn leaves(expr: &Bound) -> Vec<String> {
    let mut found = Vec::new();
    let mut pending = vec![expr];
    while let Some(current) = pending.pop() {
        match current {
            Bound::Column(column) => found.push(format!("column {:?}", column.id)),
            Bound::Outer(column) => found.push(format!("outer {:?}", column.id)),
            Bound::Literal(value) => found.push(format!("literal {}", valued(value))),
            Bound::Variable(_)
            | Bound::Call(_)
            | Bound::Cast(_)
            | Bound::Case(_)
            | Bound::Field(_)
            | Bound::Element(_)
            | Bound::Lambda(_)
            | Bound::Subquery(_) => {}
        }
        pending.extend(current.children());
    }
    found.sort();
    found
}

pub(crate) fn verdict(written: &Side<'_>, key: &Side<'_>, canon: &Canonical) -> Verdict {
    let varies = written.varies || key.varies;
    if !varies && same(written.value, key.value, canon) {
        return Verdict::Same;
    }
    if varies || shape(written.value, canon) || shape(key.value, canon) {
        return Verdict::Unsure;
    }
    let wanted = leaves(key.value);
    let mut pending = vec![written.value];
    while let Some(current) = pending.pop() {
        if !same(current, key.value, canon) && leaves(current) == wanted {
            return Verdict::Unsure;
        }
        pending.extend(current.children());
    }
    Verdict::Different
}

pub(crate) fn unsure(written: &Side<'_>, keys: &[Side<'_>], canon: &Canonical) -> bool {
    keys.iter()
        .any(|key| verdict(written, key, canon) == Verdict::Unsure)
}

#[cfg(test)]
mod tests;
