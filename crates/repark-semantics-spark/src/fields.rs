use repark_analyzer::FieldName;
use repark_plan_spec::{Expr, ExprKind};
use repark_types::Scalar;

fn written(argument: &Expr) -> Option<String> {
    if let ExprKind::Alias { names, .. } = &argument.kind {
        return names.last().cloned();
    }
    if let ExprKind::Column { name, .. } = &argument.kind {
        return name.parts().and_then(|parts| parts.last().cloned());
    }
    if let ExprKind::LambdaVariable { name } = &argument.kind {
        return name.last().cloned();
    }
    if let ExprKind::Extract { key, .. } = &argument.kind
        && let ExprKind::Literal {
            value: Scalar::String(text, _),
        } = &key.kind
    {
        return Some(text.clone());
    }
    None
}

#[must_use]
pub fn field(argument: &Expr, place: usize, zipped: bool) -> FieldName {
    match written(argument) {
        Some(text) => FieldName::Written(text),
        None if zipped => FieldName::Placed(place.to_string()),
        None => FieldName::Placed(format!("col{}", place + 1)),
    }
}
