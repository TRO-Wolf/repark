use repark_plan_spec::{
    Expr, ExprKind, FrameBound, Name, SortItem, WhenThen, WindowFrame, WindowSpec,
};

fn boxed(expr: Expr) -> Box<Expr> {
    Box::new(variables(expr))
}

fn all(exprs: Vec<Expr>) -> Vec<Expr> {
    exprs.into_iter().map(variables).collect()
}

fn sorts(items: Vec<SortItem>) -> Vec<SortItem> {
    items
        .into_iter()
        .map(|item| SortItem {
            value: variables(item.value),
            ..item
        })
        .collect()
}

fn bound(bound: FrameBound) -> FrameBound {
    match bound {
        FrameBound::Value { offset } => FrameBound::Value {
            offset: boxed(*offset),
        },
        other @ (FrameBound::UnboundedPreceding
        | FrameBound::UnboundedFollowing
        | FrameBound::CurrentRow) => other,
    }
}

fn spec(spec: WindowSpec) -> WindowSpec {
    match spec {
        WindowSpec::Inline {
            partition_by,
            order_by,
            frame,
        } => WindowSpec::Inline {
            partition_by: all(partition_by),
            order_by: sorts(order_by),
            frame: frame.map(|frame| WindowFrame {
                kind: frame.kind,
                lower: bound(frame.lower),
                upper: bound(frame.upper),
            }),
        },
        named @ WindowSpec::Named { .. } => named,
    }
}

fn name(name: Name) -> Name {
    match name {
        Name::Computed(expr) => Name::Computed(boxed(*expr)),
        parts @ Name::Parts(_) => parts,
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "one arm per expression kind, so a new kind fails to compile"
)]
pub(crate) fn variables(expr: Expr) -> Expr {
    let Expr { origin, kind } = expr;
    let kind = match kind {
        ExprKind::Column {
            name: Name::Parts(parts),
            ..
        } => ExprKind::LambdaVariable { name: parts },
        ExprKind::Column {
            name: computed,
            plan_id,
            metadata,
        } => ExprKind::Column {
            name: name(computed),
            plan_id,
            metadata,
        },
        ExprKind::Unary { op, operand } => ExprKind::Unary {
            op,
            operand: boxed(*operand),
        },
        ExprKind::Binary { op, left, right } => ExprKind::Binary {
            op,
            left: boxed(*left),
            right: boxed(*right),
        },
        ExprKind::InList { value, list } => ExprKind::InList {
            value: boxed(*value),
            list: all(list),
        },
        ExprKind::InSubquery { values, query } => ExprKind::InSubquery {
            values: all(values),
            query,
        },
        ExprKind::Like {
            kind,
            value,
            pattern,
            escape,
        } => ExprKind::Like {
            kind,
            value: boxed(*value),
            pattern: boxed(*pattern),
            escape,
        },
        ExprKind::LikeMulti {
            kind,
            quantifier,
            negated,
            value,
            patterns,
        } => ExprKind::LikeMulti {
            kind,
            quantifier,
            negated,
            value: boxed(*value),
            patterns: all(patterns),
        },
        ExprKind::Cast { value, to, mode } => ExprKind::Cast {
            value: boxed(*value),
            to,
            mode,
        },
        ExprKind::Call {
            name: called,
            args,
            distinct,
            filter,
            nulls,
            within_group,
            scope,
        } => ExprKind::Call {
            name: name(called),
            args: all(args),
            distinct,
            filter: filter.map(|inner| boxed(*inner)),
            nulls,
            within_group: sorts(within_group),
            scope,
        },
        other @ (ExprKind::NamedArgument { .. }
        | ExprKind::Alias { .. }
        | ExprKind::Case { .. }
        | ExprKind::Lambda { .. }
        | ExprKind::Window { .. }
        | ExprKind::Extract { .. }
        | ExprKind::UpdateField { .. }
        | ExprKind::GroupingSet { .. }
        | ExprKind::Collate { .. }
        | ExprKind::SemiStructured { .. }) => later(other),
        other @ (ExprKind::Regex { .. }
        | ExprKind::Star { .. }
        | ExprKind::Literal { .. }
        | ExprKind::Parameter { .. }
        | ExprKind::Exists { .. }
        | ExprKind::ScalarSubquery { .. }
        | ExprKind::LambdaVariable { .. }
        | ExprKind::TableArgument { .. }
        | ExprKind::InlineFunction { .. }
        | ExprKind::PipeExpression { .. }
        | ExprKind::PipeOrdinal { .. }) => other,
    };
    Expr::new(origin, kind)
}

fn later(kind: ExprKind) -> ExprKind {
    match kind {
        ExprKind::NamedArgument { name, value } => ExprKind::NamedArgument {
            name,
            value: boxed(*value),
        },
        ExprKind::Alias {
            value,
            names,
            metadata,
        } => ExprKind::Alias {
            value: boxed(*value),
            names,
            metadata,
        },
        ExprKind::Case {
            branches,
            otherwise,
        } => ExprKind::Case {
            branches: branches
                .into_iter()
                .map(|branch| WhenThen {
                    condition: variables(branch.condition),
                    result: variables(branch.result),
                })
                .collect(),
            otherwise: otherwise.map(|inner| boxed(*inner)),
        },
        ExprKind::Lambda { params, body } => ExprKind::Lambda {
            params,
            body: boxed(*body),
        },
        ExprKind::Window { function, spec: s } => ExprKind::Window {
            function: boxed(*function),
            spec: spec(s),
        },
        ExprKind::Extract { value, key } => ExprKind::Extract {
            value: boxed(*value),
            key: boxed(*key),
        },
        ExprKind::UpdateField {
            value,
            field,
            new_value,
        } => ExprKind::UpdateField {
            value: boxed(*value),
            field,
            new_value: new_value.map(|inner| boxed(*inner)),
        },
        ExprKind::GroupingSet { kind, sets, given } => ExprKind::GroupingSet {
            kind,
            sets: sets.into_iter().map(all).collect(),
            given: all(given),
        },
        ExprKind::Collate { value, collation } => ExprKind::Collate {
            value: boxed(*value),
            collation,
        },
        ExprKind::SemiStructured { value, path } => ExprKind::SemiStructured {
            value: boxed(*value),
            path,
        },
        other @ (ExprKind::Column { .. }
        | ExprKind::Regex { .. }
        | ExprKind::Star { .. }
        | ExprKind::Literal { .. }
        | ExprKind::Parameter { .. }
        | ExprKind::Unary { .. }
        | ExprKind::Binary { .. }
        | ExprKind::InList { .. }
        | ExprKind::InSubquery { .. }
        | ExprKind::Exists { .. }
        | ExprKind::ScalarSubquery { .. }
        | ExprKind::Like { .. }
        | ExprKind::LikeMulti { .. }
        | ExprKind::Cast { .. }
        | ExprKind::Call { .. }
        | ExprKind::LambdaVariable { .. }
        | ExprKind::TableArgument { .. }
        | ExprKind::InlineFunction { .. }
        | ExprKind::PipeExpression { .. }
        | ExprKind::PipeOrdinal { .. }) => other,
    }
}
