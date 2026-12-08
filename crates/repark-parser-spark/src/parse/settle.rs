use repark_plan_spec::{Expr, ExprKind, Origin};

use crate::parse::Parser;

impl Parser<'_> {
    pub(crate) fn inherits(&mut self, origin: &Origin) {
        if let Some(span) = origin.span() {
            self.inheriting.push((span.start, span.stop));
        }
    }

    pub(crate) fn inherits_value(&mut self, origin: &Origin) {
        if let Some(span) = origin.span() {
            self.inheriting_values.push((span.start, span.stop));
        }
    }

    fn listed(list: &[(usize, usize)], origin: &Origin) -> bool {
        origin
            .span()
            .is_some_and(|span| list.contains(&(span.start, span.stop)))
    }

    pub(crate) fn adopt(&self, parent: &Origin, child: &mut Expr) {
        if let ExprKind::Exists { .. } = child.kind
            && Self::listed(&self.inheriting, &child.origin)
        {
            child.origin = parent.clone();
        }
    }

    pub(crate) fn adopt_inside(&self, mut expr: Box<Expr>) -> Box<Expr> {
        let origin = expr.origin.clone();
        if let ExprKind::Case {
            branches,
            otherwise,
        } = &mut expr.kind
        {
            for branch in branches {
                self.adopt(&origin, &mut branch.condition);
                self.adopt(&origin, &mut branch.result);
            }
            if let Some(otherwise) = otherwise {
                self.adopt(&origin, otherwise);
            }
        }
        if let ExprKind::Cast { value, .. } = &mut expr.kind {
            self.adopt(&origin, value);
        }
        expr
    }

    pub(crate) fn adopt_option(&self, parent: &Origin, child: &mut Option<Box<Expr>>) {
        if let Some(child) = child {
            self.adopt(parent, child);
        }
    }

    pub(crate) fn adopt_value(&self, parent: &Origin, child: &mut Expr) {
        if let ExprKind::Literal { .. } = child.kind
            && Self::listed(&self.inheriting_values, &child.origin)
        {
            child.origin = parent.clone();
            return;
        }
        self.adopt(parent, child);
    }
}
