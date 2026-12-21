use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;

use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::SessionContext;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident,
    Query, Select, SelectItem, SetExpr, Statement, TableFactor, UnaryOperator, Value, Visit,
    VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::{Dialect, dialect_from_str};
use datafusion::sql::sqlparser::parser::Parser;

use super::super::{Rules, Shape, hive_sets, regroup_group_by, standard};
use super::Candidate;

const PREFIX: &str = "__repark_grouping_key_";

struct Columns {
    names: Vec<String>,
    fold: bool,
    integers: BTreeSet<String>,
    aliases: bool,
}

impl Columns {
    fn matches(&self, name: &str, id: &Ident) -> bool {
        name == id.value || self.fold && name.eq_ignore_ascii_case(&id.value)
    }

    fn count(&self, id: &Ident) -> usize {
        self.names
            .iter()
            .filter(|name| self.matches(name, id))
            .count()
    }
}

struct Stable<'a>(&'a Columns);

impl Visitor for Stable<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(id) if self.0.integers.iter().any(|name| self.0.matches(name, id)) => {
            }
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => {
                let mut inner = expr.as_ref();
                while let Expr::Nested(nested) = inner {
                    inner = nested;
                }
                if matches!(
                    inner,
                    Expr::BinaryOp {
                        op: BinaryOperator::NotEq,
                        ..
                    }
                ) {
                    return ControlFlow::Break(());
                }
            }
            Expr::Nested(_)
            | Expr::UnaryOp { .. }
            | Expr::BinaryOp { .. }
            | Expr::Ceil { .. }
            | Expr::Cast { .. }
            | Expr::Value(_) => {}
            Expr::InList { list, .. } => {
                let mut seen = BTreeSet::new();
                if list
                    .iter()
                    .any(|item| !seen.insert(standard::signature(item, true)))
                {
                    return ControlFlow::Break(());
                }
            }
            Expr::Function(f)
                if hive_sets::bare_call(f)
                    && matches!(
                        f.name.to_string().to_ascii_lowercase().as_str(),
                        "nvl"
                            | "ifnull"
                            | "coalesce"
                            | "abs"
                            | "negative"
                            | "mod"
                            | "ceil"
                            | "ceiling"
                            | "power"
                            | "pow"
                            | "greatest"
                            | "least"
                    ) => {}
            _ => return ControlFlow::Break(()),
        }
        ControlFlow::Continue(())
    }
}

struct Rewrite<'a> {
    columns: &'a Columns,
    dialect: &'a dyn Dialect,
    rules: Rules<'a>,
    source: &'a Candidate,
    changed: bool,
    scalar_depth: usize,
}

impl VisitorMut for Rewrite<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if query.order_by.is_some() || query.limit_clause.is_some() {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if matches!(expr, Expr::Subquery(_)) {
            self.scalar_depth += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if matches!(expr, Expr::Subquery(_)) {
            self.scalar_depth -= 1;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        if Candidate::from_select(select).is_none() {
            return ControlFlow::Continue(());
        }
        if self.changed || self.scalar_depth > 0 || self.rewrite(select).is_none() {
            return ControlFlow::Break(());
        }
        self.changed = true;
        ControlFlow::Continue(())
    }
}

#[derive(Default)]
struct Slots {
    extras: Vec<(Expr, Ident)>,
    by_expr: BTreeMap<standard::Key, Ident>,
    by_alias: BTreeMap<Ident, Ident>,
}

impl Slots {
    fn add(&mut self, value: Expr) -> Ident {
        let name = Ident::new(format!("{PREFIX}{}", self.extras.len()));
        self.extras.push((value, name.clone()));
        name
    }

    fn projection(&self, item: &mut SelectItem, columns: &Columns) -> Option<()> {
        let (expr, alias) = match item {
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            SelectItem::UnnamedExpr(expr) => (expr, None),
            _ => return None,
        };
        if let Some(id) = alias
            .as_deref()
            .and_then(|name| self.by_alias.get(name))
            .or_else(|| self.by_expr.get(&standard::signature(expr, true)))
        {
            alias?;
            if Visit::visit(expr, &mut Stable(columns)).is_break() {
                return None;
            }
            *expr = Expr::Identifier(id.clone());
        } else if let Expr::Function(call) = expr
            && call.name.to_string().eq_ignore_ascii_case("grouping")
            && hive_sets::bare_call(call)
            && let FunctionArguments::List(args) = &mut call.args
            && let [FunctionArg::Unnamed(FunctionArgExpr::Expr(key))] = args.args.as_mut_slice()
        {
            if Visit::visit(key, &mut Stable(columns)).is_break() {
                return None;
            }
            if let Some(id) = self.by_expr.get(&standard::signature(key, true)) {
                alias?;
                *key = Expr::Identifier(id.clone());
            }
        } else if let Expr::Function(call) = expr {
            alias?;
            let name = call.name.to_string().to_ascii_lowercase();
            match name.as_str() {
                "grouping_id"
                    if hive_sets::bare_call(call)
                        && matches!(&call.args, FunctionArguments::List(list) if list.args.is_empty()) =>
                    {}
                "count" | "sum" | "min" | "max" | "avg" if aggregate(call, columns) => {}
                _ => return None,
            }
        } else if !matches!(expr, Expr::Identifier(id) if columns.count(id) == 1) {
            return None;
        }
        Some(())
    }
}

fn aggregate(call: &datafusion::sql::sqlparser::ast::Function, columns: &Columns) -> bool {
    let FunctionArguments::List(list) = &call.args else {
        return false;
    };
    if call.over.is_some()
        || call.filter.is_some()
        || call.null_treatment.is_some()
        || !call.within_group.is_empty()
        || !matches!(call.parameters, FunctionArguments::None)
        || !list.clauses.is_empty()
    {
        return false;
    }
    match list.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] => {
            list.duplicate_treatment.is_none()
                && call.name.to_string().eq_ignore_ascii_case("count")
        }
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id)))] => {
            columns.count(id) == 1
        }
        _ => false,
    }
}

impl Rewrite<'_> {
    fn slots(&self, projection: &[SelectItem], sets: &[Vec<Expr>]) -> Option<Slots> {
        let mut first = BTreeMap::new();
        let mut possible = BTreeMap::new();
        let mut slots = Slots::default();
        for key in sets.iter().flatten() {
            if let Expr::Identifier(id) = key
                && self.columns.count(id) == 0
            {
                if !self.columns.aliases {
                    return None;
                }
                let mut matches = projection.iter().filter_map(|item| match item {
                    SelectItem::ExprWithAlias { expr, alias }
                        if self.columns.matches(&alias.value, id) =>
                    {
                        Some((alias, expr))
                    }
                    _ => None,
                });
                let (alias, value) = matches.next()?;
                if matches.next().is_some() || value.visit(&mut Stable(self.columns)).is_break() {
                    return None;
                }
                if !slots.by_alias.contains_key(alias) {
                    let slot = slots.add(value.clone());
                    slots.by_alias.insert(alias.clone(), slot);
                }
                continue;
            }
            if key.visit(&mut Stable(self.columns)).is_break() {
                return None;
            }
            let identity = standard::signature(key, true);
            let collision = standard::potential(identity.clone());
            if possible
                .entry(collision)
                .or_insert_with(|| identity.clone())
                != &identity
            {
                return None;
            }
            let prior = *first.entry(identity.clone()).or_insert(key);
            if prior != key && !slots.by_expr.contains_key(&identity) {
                let slot = slots.add(prior.clone());
                slots.by_expr.insert(identity, slot);
            }
        }
        (!slots.extras.is_empty()).then_some(slots)
    }

    fn rewrite(&self, select: &mut Select) -> Option<()> {
        if select.selection.is_some() || select.having.is_some() || select.qualify.is_some() {
            return None;
        }
        let GroupByExpr::Expressions(original, _) = &select.group_by else {
            return None;
        };
        if original.iter().any(uses_position) {
            return None;
        }
        regroup_group_by(&mut select.group_by, &select.projection, self.rules).continue_value()?;
        if !matches!(
            standard::check(select, self.rules),
            ControlFlow::Break(Shape::AliasKey | Shape::EqualKeys)
        ) {
            return None;
        }
        let GroupByExpr::Expressions(elements, _) = &mut select.group_by else {
            return None;
        };
        let [element] = elements.as_mut_slice() else {
            return None;
        };
        let (sets, kind) = match element {
            Expr::GroupingSets(sets) => (sets, Kind::Sets),
            Expr::Rollup(sets) => (sets, Kind::Rollup),
            Expr::Cube(sets) => (sets, Kind::Cube),
            _ => return None,
        };
        if sets.iter().map(Vec::len).sum::<usize>() > 64 {
            return None;
        }
        if matches!(kind, Kind::Cube) && sets.len() > 10 {
            return None;
        }
        let slots = self.slots(&select.projection, sets)?;
        for key in sets.iter_mut().flatten() {
            if let Expr::Identifier(id) = key
                && self.columns.count(id) == 0
            {
                let (_, name) = slots
                    .by_alias
                    .iter()
                    .find(|(alias, _)| self.columns.matches(&alias.value, id))?;
                *key = Expr::Identifier(name.clone());
            } else if let Some(name) = slots.by_expr.get(&standard::signature(key, true)) {
                *key = Expr::Identifier(name.clone());
            }
        }
        if !slots.by_expr.is_empty() {
            *element = Expr::GroupingSets(expand(sets, kind)?);
        }
        for item in &mut select.projection {
            slots.projection(item, self.columns)?;
        }
        let Statement::Query(query) = single("SELECT * FROM (SELECT * FROM t) AS t", self.dialect)?
        else {
            return None;
        };
        let SetExpr::Select(mut outer) = *query.body else {
            return None;
        };
        let TableFactor::Derived {
            subquery,
            alias: Some(alias),
            ..
        } = &mut outer.from.first_mut()?.relation
        else {
            return None;
        };
        let SetExpr::Select(inner) = subquery.body.as_mut() else {
            return None;
        };
        alias.name = self.source.qualifier.clone();
        inner.from = std::mem::take(&mut select.from);
        inner.projection.extend(
            slots
                .extras
                .into_iter()
                .map(|(expr, alias)| SelectItem::ExprWithAlias { expr, alias }),
        );
        select.from = outer.from;
        Some(())
    }
}

fn uses_position(expr: &Expr) -> bool {
    match expr {
        Expr::GroupingSets(sets) | Expr::Cube(sets) | Expr::Rollup(sets) => {
            sets.iter().flatten().any(uses_position)
        }
        Expr::Nested(e) | Expr::UnaryOp { expr: e, .. } => uses_position(e),
        Expr::Value(value) => matches!(value.value, Value::Number(..)),
        _ => false,
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Sets,
    Rollup,
    Cube,
}

fn expand(sets: &[Vec<Expr>], kind: Kind) -> Option<Vec<Vec<Expr>>> {
    let mut output = match kind {
        Kind::Sets => sets.to_vec(),
        Kind::Cube if sets.len() <= 10 => (0..1usize << sets.len())
            .rev()
            .map(|mask| {
                sets.iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .flat_map(|(_, items)| items.iter().cloned())
                    .collect()
            })
            .collect(),
        Kind::Rollup if sets.len() <= 64 => (0..=sets.len())
            .rev()
            .map(|n| sets[..n].iter().flatten().cloned().collect())
            .collect(),
        _ => return None,
    };
    for set in &mut output {
        let mut seen = BTreeSet::new();
        set.retain(|key| seen.insert(key.clone()));
    }
    Some(output)
}

fn single(sql: &str, dialect: &dyn Dialect) -> Option<Statement> {
    let mut parsed = Parser::parse_sql(dialect, sql).ok()?;
    if parsed.len() != 1 {
        return None;
    }
    parsed.pop()
}

pub(super) async fn rewrite(
    ctx: &SessionContext,
    sql: &str,
    dialect_name: &str,
    fold: bool,
    candidates: &[Candidate],
) -> Option<String> {
    let [source] = candidates else {
        return None;
    };
    if sql.to_ascii_lowercase().contains(PREFIX) {
        return None;
    }
    let normalize = ctx
        .state_ref()
        .read()
        .config_options()
        .sql_parser
        .enable_ident_normalization;
    let reference = object_name_to_table_reference(source.table.clone(), normalize).ok()?;
    let schema = ctx.table_provider(reference).await.ok()?.schema();
    let names = schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect::<Vec<_>>();
    if names
        .iter()
        .any(|n| n.to_ascii_lowercase().starts_with(PREFIX))
    {
        return None;
    }
    let normalized: BTreeSet<_> = names.iter().map(|name| name.to_ascii_lowercase()).collect();
    if normalized.len() != names.len() {
        return None;
    }
    let integers = schema
        .fields()
        .iter()
        .filter(|field| matches!(field.data_type(), DataType::Int32 | DataType::Int64))
        .map(|field| field.name().clone())
        .collect();
    let dialect = dialect_from_str(dialect_name)?;
    let state = ctx.state_ref();
    let state = state.read();
    let columns = Columns {
        names,
        fold,
        integers,
        aliases: super::super::group_by_aliases(state.config_options()),
    };
    let mut statement = single(sql, dialect.as_ref())?;
    let mut visitor = Rewrite {
        columns: &columns,
        dialect: dialect.as_ref(),
        rules: Rules::of(&state),
        source,
        changed: false,
        scalar_depth: 0,
    };
    VisitMut::visit(&mut statement, &mut visitor).continue_value()?;
    let rewritten = statement.to_string();
    (visitor.changed && single(&rewritten, dialect.as_ref())? == statement).then_some(rewritten)
}
