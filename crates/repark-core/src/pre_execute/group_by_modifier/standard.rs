use std::collections::btree_map::{BTreeMap, Entry};
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator as Op, CastKind, CeilFloorKind, DateTimeField, Expr, FunctionArg,
    FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, SelectItem, UnaryOperator, Value,
};

use super::{Shape, hive_sets};

pub(super) const EQUAL_KEYS: &str = "GROUPING-SET-EQUAL-KEYS-1: grouping expressions may name the same Spark key. \
    Use one spelling throughout the query.";

pub(super) const ALIAS_KEY: &str = "GROUPING-SET-ALIAS-KEY-1: a grouping alias may duplicate another key. \
    Project the grouping columns in a subquery first.";

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Key {
    Column(String),
    Call(String, Vec<Key>),
    Other(Box<Expr>),
}

fn binary(mut op: Op, mut left: Key, mut right: Key, canonical: bool) -> Key {
    if canonical {
        match op {
            Op::Gt | Op::GtEq => {
                op = if op == Op::Gt { Op::Lt } else { Op::LtEq };
                std::mem::swap(&mut left, &mut right);
            }
            Op::Plus
            | Op::Multiply
            | Op::Eq
            | Op::NotEq
            | Op::Spaceship
            | Op::And
            | Op::Or
            | Op::BitwiseAnd
            | Op::BitwiseOr
            | Op::BitwiseXor
                if left > right =>
            {
                std::mem::swap(&mut left, &mut right);
            }
            _ => {}
        }
    }
    Key::Call(op.to_string(), vec![left, right])
}

pub(super) fn signature(expr: &Expr, canonical: bool) -> Key {
    let child = |e| signature(e, canonical);
    match expr {
        Expr::Identifier(id) => Key::Column(id.value.to_ascii_lowercase()),
        Expr::CompoundIdentifier(ids) if let Some(id) = ids.last() => {
            Key::Column(id.value.to_ascii_lowercase())
        }
        Expr::Nested(e)
        | Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: e,
        } => child(e),
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type,
            ..
        } => Key::Call(format!("cast {data_type}"), vec![child(expr)]),
        Expr::BinaryOp { left, op, right } => {
            binary(op.clone(), child(left), child(right), canonical)
        }
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => Key::Call("-".into(), vec![child(expr)]),
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => {
            let mut inner = expr.as_ref();
            while let Expr::Nested(e) = inner {
                inner = e;
            }
            if canonical && let Expr::BinaryOp { left, op, right } = inner {
                let negated = match op {
                    Op::Eq => Some(Op::NotEq),
                    Op::NotEq => Some(Op::Eq),
                    Op::Lt => Some(Op::GtEq),
                    Op::LtEq => Some(Op::Gt),
                    Op::Gt => Some(Op::LtEq),
                    Op::GtEq => Some(Op::Lt),
                    _ => None,
                };
                if let Some(op) = negated {
                    return binary(op, child(left), child(right), true);
                }
            }
            Key::Call("not".into(), vec![child(inner)])
        }
        Expr::Ceil {
            expr,
            field: CeilFloorKind::DateTimeField(DateTimeField::NoDateTime),
        } => Key::Call("ceil".into(), vec![child(expr)]),
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let mut keys: Vec<_> = list.iter().map(child).collect();
            if canonical {
                keys.sort_unstable();
                keys.dedup();
            }
            keys.insert(0, child(expr));
            Key::Call(if *negated { "not in" } else { "in" }.into(), keys)
        }
        Expr::Function(f)
            if hive_sets::bare_call(f)
                && let FunctionArguments::List(list) = &f.args =>
        {
            let mut args: Vec<_> = list
                .args
                .iter()
                .filter_map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(child(e)),
                    _ => None,
                })
                .collect();
            let name = f.name.to_string().to_ascii_lowercase();
            let name = match (canonical, name.as_str(), args.len()) {
                (true, "ifnull" | "nvl", 2) => "coalesce",
                (true, "negative", 1) => "-",
                (true, "ceiling", 1) => "ceil",
                (true, "pow", 2) => "power",
                (true, "mod", 2) => "%",
                (true, name @ ("greatest" | "least"), _) => {
                    args.sort_unstable();
                    name
                }
                (_, name, _) => name,
            };
            Key::Call(name.to_owned(), args)
        }
        _ => Key::Other(Box::new(expr.clone())),
    }
}

pub(super) fn alias_binding<'a>(
    key: &'a Expr,
    projection: &'a [SelectItem],
) -> Option<(&'a Ident, &'a Expr)> {
    let mut key = key;
    while let Expr::Nested(inner) = key {
        key = inner;
    }
    let Expr::Identifier(id) = key else {
        return None;
    };
    projection.iter().find_map(|item| match item {
        SelectItem::ExprWithAlias { expr, alias }
            if id.value.eq_ignore_ascii_case(&alias.value) =>
        {
            Some((id, expr))
        }
        _ => None,
    })
}

pub(super) fn check(group_by: &GroupByExpr, projection: &[SelectItem]) -> ControlFlow<Shape> {
    let GroupByExpr::Expressions(elements, _) = group_by else {
        return ControlFlow::Continue(());
    };
    if !elements
        .iter()
        .any(|e| matches!(e, Expr::GroupingSets(_) | Expr::Rollup(_) | Expr::Cube(_)))
    {
        return ControlFlow::Continue(());
    }
    let mut seen = BTreeMap::new();
    for element in elements {
        match element {
            Expr::GroupingSets(sets) | Expr::Rollup(sets) | Expr::Cube(sets) => {
                for key in sets.iter().flatten() {
                    record(key, projection, &mut seen)?;
                }
            }
            key => record(key, projection, &mut seen)?,
        }
    }
    ControlFlow::Continue(())
}

fn number(n: i32) -> Key {
    Key::Other(Box::new(Expr::Value(
        Value::Number(n.to_string(), false).into(),
    )))
}

fn potential(key: Key) -> Key {
    let (mut name, mut args) = match key {
        Key::Call(name, args) => (name, args),
        Key::Other(expr) => {
            let Expr::Substring {
                expr: source,
                substring_from: Some(start),
                substring_for,
                ..
            } = expr.as_ref()
            else {
                return Key::Other(expr);
            };
            let length = substring_for
                .as_deref()
                .map_or_else(|| number(i32::MAX), |e| signature(e, true));
            (
                "substring".to_owned(),
                vec![signature(source, true), signature(start, true), length],
            )
        }
        column @ Key::Column(_) => return column,
    };
    match (name.as_str(), args.len()) {
        ("len" | "char_length" | "character_length", 1) => "length".clone_into(&mut name),
        ("dateadd", 2) => "date_add".clone_into(&mut name),
        ("round", 1) => args.push(number(0)),
        ("left", 2) => {
            "substring".clone_into(&mut name);
            args.insert(1, number(1));
        }
        ("substring" | "substr", 2 | 3) => {
            "substring".clone_into(&mut name);
            if args.len() == 2 {
                args.push(number(i32::MAX));
            }
        }
        _ => {}
    }
    let chained = matches!(name.as_str(), "+" | "*" | "&" | "|" | "^" | "AND" | "OR");
    let mut normalized = Vec::with_capacity(args.len());
    for arg in args {
        match potential(arg) {
            Key::Call(inner, items) if chained && inner == name => normalized.extend(items),
            other => normalized.push(other),
        }
    }
    if chained || matches!(name.as_str(), "=" | "<>" | "<=>" | "greatest" | "least") {
        normalized.sort_unstable();
    }
    Key::Call(name, normalized)
}

fn record(
    key: &Expr,
    projection: &[SelectItem],
    seen: &mut BTreeMap<Key, (Key, bool)>,
) -> ControlFlow<Shape> {
    let written = signature(key, false);
    let bound = alias_binding(key, projection).map(|(_, expr)| expr);
    for possible in bound.into_iter().chain(std::iter::once(key)) {
        match seen.entry(potential(signature(possible, true))) {
            Entry::Vacant(entry) => {
                entry.insert((written.clone(), bound.is_some()));
            }
            Entry::Occupied(entry) => {
                let (other, alias) = entry.get();
                if *other != written {
                    return ControlFlow::Break(if *alias || bound.is_some() {
                        Shape::AliasKey
                    } else {
                        Shape::EqualKeys
                    });
                }
            }
        }
    }
    ControlFlow::Continue(())
}
