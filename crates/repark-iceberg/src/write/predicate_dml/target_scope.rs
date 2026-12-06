use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{Expr, Query, SetExpr, TableFactor, Visit, Visitor};

use super::{object_name_parts, rewrite_target_compound};

pub(super) fn rewrite_rebinds(expr: &Expr, target_parts: &[String], alias: &str) -> bool {
    let mut scopes = Scopes {
        target_parts,
        alias,
        aliased: target_parts.last().is_none_or(|table| table != alias),
        shadowed: Vec::new(),
    };
    expr.visit(&mut scopes).is_break()
}

struct Scopes<'a> {
    target_parts: &'a [String],
    alias: &'a str,
    aliased: bool,
    shadowed: Vec<bool>,
}

fn names_alias(factor: &TableFactor, alias: &str) -> bool {
    match factor {
        TableFactor::Table {
            alias: Some(named), ..
        }
        | TableFactor::Derived {
            alias: Some(named), ..
        } => named.name.value.eq_ignore_ascii_case(alias),
        TableFactor::Table {
            name, alias: None, ..
        } => object_name_parts(name)
            .last()
            .is_none_or(|last| last.eq_ignore_ascii_case(alias)),
        _ => true,
    }
}

fn query_shadows(query: &Query, alias: &str) -> bool {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return true;
    };
    select.from.iter().any(|from| {
        names_alias(&from.relation, alias)
            || from
                .joins
                .iter()
                .any(|join| names_alias(&join.relation, alias))
    })
}

impl Visitor for Scopes<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let shadowed = self.aliased || query_shadows(query, self.alias);
        self.shadowed.push(shadowed);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.shadowed.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::CompoundIdentifier(idents) = expr
            && self.shadowed.contains(&true)
            && rewrite_target_compound(idents, self.target_parts, self.alias).is_some()
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}
