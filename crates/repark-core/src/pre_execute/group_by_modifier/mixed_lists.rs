use std::collections::BTreeSet;
use std::ops::{ControlFlow, Range};

use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, OrderBy, Query, Select, SetExpr, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::Dialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Token;

use super::hive_sets::{self, Key, Listed};
use super::{
    Edit, Position, Rules, Scope, Shape, Span, Tok, closes, closing, elements, is, item_source,
    offset, opens, source, span_position, starts_sets, substitute, token_at,
};

const MOST_SETS: usize = 4096;
const WIDEST_CUBE: usize = 12;
const CALLED: &str = "grouping_id";
const READ: &str = "grouping__id";
const SET_OPERATIONS: [Keyword; 4] = [
    Keyword::UNION,
    Keyword::INTERSECT,
    Keyword::EXCEPT,
    Keyword::MINUS,
];
const LIST_ENDS: [Keyword; 15] = [
    Keyword::HAVING,
    Keyword::WINDOW,
    Keyword::QUALIFY,
    Keyword::ORDER,
    Keyword::LIMIT,
    Keyword::OFFSET,
    Keyword::FETCH,
    Keyword::SORT,
    Keyword::CLUSTER,
    Keyword::DISTRIBUTE,
    Keyword::WITH,
    Keyword::UNION,
    Keyword::INTERSECT,
    Keyword::EXCEPT,
    Keyword::MINUS,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mixed {
    Unread,
    Alike,
    Alias,
    Unordered,
}

impl Mixed {
    pub(super) fn shape(self) -> &'static str {
        match self {
            Mixed::Unread => {
                "GROUP BY that mixes ROLLUP, CUBE or GROUPING SETS with other items, in a query \
                 block that calls grouping_id, with an item RePark does not read: a nested \
                 ROLLUP, CUBE or GROUPING SETS, a tuple, an empty set inside ROLLUP or CUBE, or \
                 more than 4096 grouping sets"
            }
            Mixed::Alike => {
                "GROUP BY that mixes ROLLUP, CUBE or GROUPING SETS with other items, in a query \
                 block that calls grouping_id, with two keys written differently over the same \
                 columns, or a key whose columns RePark cannot list, which Spark may match as one \
                 key"
            }
            Mixed::Alias => {
                "GROUP BY that mixes ROLLUP, CUBE or GROUPING SETS with other items, in a query \
                 block that calls grouping_id, with a key that names a select-list alias, which \
                 Spark may count as a key of its own"
            }
            Mixed::Unordered => {
                "GROUP BY that mixes ROLLUP, CUBE or GROUPING SETS with other items, in a query \
                 block that calls grouping_id, where no order of its grouping sets numbers \
                 grouping_id by the keys as written"
            }
        }
    }
}

fn mixed(shape: Shape) -> Shape {
    match shape {
        Shape::Listed(Listed::Alike) => Shape::Mixed(Mixed::Alike),
        Shape::Listed(Listed::Alias) => Shape::Mixed(Mixed::Alias),
        Shape::Listed(Listed::Unordered) => Shape::Mixed(Mixed::Unordered),
        other => other,
    }
}

enum Item<T> {
    Plain(T),
    Rollup(Vec<Vec<T>>),
    Cube(Vec<Vec<T>>),
    Sets(Vec<Vec<T>>),
}

impl<T: Clone> Item<T> {
    fn keys(&self) -> Vec<T> {
        match self {
            Item::Plain(key) => vec![key.clone()],
            Item::Rollup(units) | Item::Cube(units) | Item::Sets(units) => {
                units.iter().flatten().cloned().collect()
            }
        }
    }

    fn options(&self) -> Result<Vec<Vec<T>>, Shape> {
        match self {
            Item::Plain(key) => Ok(vec![vec![key.clone()]]),
            Item::Rollup(units) => Ok((0..=units.len())
                .map(|end| units.iter().take(end).flatten().cloned().collect())
                .collect()),
            Item::Cube(units) if units.len() <= WIDEST_CUBE => Ok((0..1usize << units.len())
                .map(|mask| {
                    units
                        .iter()
                        .enumerate()
                        .filter(|(at, _)| (mask >> at) & 1 == 1)
                        .flat_map(|(_, unit)| unit.iter().cloned())
                        .collect()
                })
                .collect()),
            Item::Cube(_) => Err(Shape::Mixed(Mixed::Unread)),
            Item::Sets(sets) => Ok(sets.clone()),
        }
    }
}

fn regrouped<T: Clone>(
    items: &[Item<T>],
    same: impl Fn(&T, &T) -> bool,
    scan: impl Fn(&T) -> Result<Key, Shape>,
    named: &BTreeSet<String>,
) -> Result<Vec<Vec<T>>, Shape> {
    let mut list = Vec::new();
    let mut sets: Vec<Vec<T>> = vec![Vec::new()];
    for item in items {
        list.extend(item.keys());
        let options = item.options()?;
        let size = sets.len().saturating_mul(options.len());
        if size > MOST_SETS {
            return Err(Shape::Mixed(Mixed::Unread));
        }
        let mut crossed = Vec::with_capacity(size);
        for set in &sets {
            for option in &options {
                let mut joined = set.clone();
                for key in option {
                    if !joined.iter().any(|seen| same(seen, key)) {
                        joined.push(key.clone());
                    }
                }
                crossed.push(joined);
            }
        }
        sets = crossed;
    }
    let placed = hive_sets::arrange(&list, &sets, &same, scan, named, true).map_err(mixed)?;
    Ok(placed
        .into_iter()
        .map(|set| set.into_iter().cloned().collect())
        .collect())
}

struct Calls(usize);

impl Visitor for Calls {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.0 += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.0 = self.0.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if self.0 == 0 && calls(expr) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

fn calls(expr: &Expr) -> bool {
    match expr {
        Expr::Function(function) => {
            let written = function.name.to_string();
            let name = written.rsplit('.').next().unwrap_or_default();
            name.trim_matches(['"', '`']).eq_ignore_ascii_case(CALLED)
        }
        Expr::Identifier(ident) => ident.value.eq_ignore_ascii_case(READ),
        _ => false,
    }
}

fn called(select: &Select, order: Option<&OrderBy>) -> bool {
    let mut found = Calls(0);
    Visit::visit(select, &mut found).is_break()
        || order.is_some_and(|order| order.visit(&mut found).is_break())
}

struct Blocks<'a> {
    sql: &'a str,
    lines: Vec<usize>,
    called: Vec<usize>,
}

impl Blocks<'_> {
    fn note(&mut self, select: &Select, order: Option<&OrderBy>) {
        if called(select, order)
            && let Some(at) = offset(self.sql, &self.lines, select.select_token.0.span.start)
        {
            self.called.push(at);
        }
    }

    fn sides(&mut self, body: &SetExpr) {
        match body {
            SetExpr::Select(select) => self.note(select, None),
            SetExpr::SetOperation { left, right, .. } => {
                self.sides(left);
                self.sides(right);
            }
            _ => {}
        }
    }
}

impl Visitor for Blocks<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        match query.body.as_ref() {
            SetExpr::Select(select) => self.note(select, query.order_by.as_ref()),
            other => self.sides(other),
        }
        ControlFlow::Continue(())
    }
}

fn called_blocks(sql: &str, dialect: &dyn Dialect) -> Option<Vec<usize>> {
    let statements = Parser::parse_sql(dialect, sql).ok()?;
    let lines = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(at, _)| at + 1))
        .collect();
    let mut blocks = Blocks {
        sql,
        lines,
        called: Vec::new(),
    };
    let read = statements
        .iter()
        .all(|statement| statement.visit(&mut blocks).is_continue());
    read.then_some(blocks.called)
}

fn construct(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)
    )
}

pub(super) fn regroup(query: &mut Query, rules: Rules<'_>) -> ControlFlow<Shape> {
    let Query { body, order_by, .. } = query;
    match body.as_mut() {
        SetExpr::Select(select) => block(select, order_by.as_ref(), rules),
        other => sides(other, rules),
    }
}

fn sides(body: &mut SetExpr, rules: Rules<'_>) -> ControlFlow<Shape> {
    match body {
        SetExpr::Select(select) => block(select, None, rules),
        SetExpr::SetOperation { left, right, .. } => {
            sides(left, rules)?;
            sides(right, rules)
        }
        _ => ControlFlow::Continue(()),
    }
}

fn block(select: &mut Select, order: Option<&OrderBy>, rules: Rules<'_>) -> ControlFlow<Shape> {
    let GroupByExpr::Expressions(exprs, modifiers) = &select.group_by else {
        return ControlFlow::Continue(());
    };
    if !modifiers.is_empty() || exprs.len() < 2 || !exprs.iter().any(construct) {
        return ControlFlow::Continue(());
    }
    if !called(select, order) {
        return ControlFlow::Continue(());
    }
    match regroup_keys(select, rules) {
        Ok(()) => ControlFlow::Continue(()),
        Err(shape) => ControlFlow::Break(shape),
    }
}

fn regroup_keys(select: &mut Select, rules: Rules<'_>) -> Result<(), Shape> {
    let Select {
        group_by,
        projection,
        ..
    } = select;
    let GroupByExpr::Expressions(exprs, _) = group_by else {
        return Ok(());
    };
    let mut items = Vec::with_capacity(exprs.len());
    for expr in exprs.iter_mut() {
        if !construct(expr)
            && let ControlFlow::Break(shape) = substitute(expr, projection.as_slice(), rules, true)
        {
            return Err(shape);
        }
        items.push(expr_item(expr)?);
    }
    let named = hive_sets::aliases(projection).map_err(mixed)?;
    let same = |left: &Expr, right: &Expr| left == right;
    let sets = regrouped(&items, same, hive_sets::key_of, &named)?;
    *exprs = vec![Expr::GroupingSets(sets)];
    Ok(())
}

fn expr_item(expr: &Expr) -> Result<Item<Expr>, Shape> {
    let unread = Shape::Mixed(Mixed::Unread);
    let (Expr::Rollup(units) | Expr::Cube(units) | Expr::GroupingSets(units)) = expr else {
        return if hive_sets::plain(expr) {
            Ok(Item::Plain(expr.clone()))
        } else {
            Err(unread)
        };
    };
    let empty_unit = !matches!(expr, Expr::GroupingSets(_)) && units.iter().any(Vec::is_empty);
    if units.is_empty() || empty_unit || !units.iter().flatten().all(hive_sets::plain) {
        return Err(unread);
    }
    let units = units.clone();
    Ok(match expr {
        Expr::Rollup(_) => Item::Rollup(units),
        Expr::Cube(_) => Item::Cube(units),
        _ => Item::Sets(units),
    })
}

pub(super) fn construct_open(toks: &[Tok], at: usize) -> Option<usize> {
    let open = if starts_sets(toks, at) {
        at + 2
    } else if is(toks, at, Keyword::ROLLUP) || is(toks, at, Keyword::CUBE) {
        at + 1
    } else {
        return None;
    };
    matches!(token_at(toks, open), Some(Token::LParen)).then_some(open)
}

pub(super) fn edit(
    sql: &str,
    toks: &[Tok],
    scope: Scope<'_>,
    earlier: Option<Edit>,
) -> Result<Option<Edit>, Shape> {
    if earlier.is_some() {
        return Ok(earlier);
    }
    let mut parsed = None;
    for at in 0..toks.len() {
        if !is(toks, at, Keyword::GROUP) || !is(toks, at + 1, Keyword::BY) {
            continue;
        }
        let first = at + 2;
        let end = reach(toks, first, &LIST_ENDS);
        let Ok(list) = elements(toks, first, end) else {
            continue;
        };
        let held = list
            .iter()
            .any(|(start, _)| construct_open(toks, *start).is_some());
        if list.len() < 2 || !held {
            continue;
        }
        let blocks = parsed.get_or_insert_with(|| called_blocks(sql, scope.dialect));
        if block_calls(toks, at, end, blocks.as_deref()) {
            return list_edit(sql, toks, first, &list, scope).map(Some);
        }
    }
    Ok(None)
}

fn reach(toks: &[Tok], from: usize, ends: &[Keyword]) -> usize {
    let mut depth = 0usize;
    for (at, tok) in toks.iter().enumerate().skip(from) {
        if opens(&tok.token) {
            depth += 1;
        } else if closes(&tok.token) {
            let Some(inner) = depth.checked_sub(1) else {
                return at;
            };
            depth = inner;
        } else if depth == 0
            && (matches!(tok.token, Token::SemiColon) || ends.iter().any(|end| is(toks, at, *end)))
        {
            return at;
        }
    }
    toks.len()
}

fn block_start(toks: &[Tok], group: usize) -> Option<usize> {
    let mut depth = 0usize;
    for at in (0..group).rev() {
        let token = token_at(toks, at)?;
        if closes(token) {
            depth += 1;
        } else if opens(token) {
            depth = depth.checked_sub(1)?;
        } else if depth == 0 && is(toks, at, Keyword::SELECT) {
            return Some(at);
        }
    }
    None
}

fn block_calls(toks: &[Tok], group: usize, end: usize, called: Option<&[usize]>) -> bool {
    let Some(start) = block_start(toks, group) else {
        return false;
    };
    if let Some(called) = called {
        return toks
            .get(start)
            .is_some_and(|tok| called.contains(&tok.start));
    }
    let mut nested: Vec<bool> = Vec::new();
    for at in start..reach(toks, end, &SET_OPERATIONS) {
        let Some(token) = token_at(toks, at) else {
            break;
        };
        let inside = nested.last().copied().unwrap_or(false);
        if opens(token) {
            let query = is(toks, at + 1, Keyword::SELECT) || is(toks, at + 1, Keyword::WITH);
            nested.push(inside || query);
        } else if closes(token) {
            nested.pop();
        } else if !inside && matches!(token, Token::Word(word) if hive_sets::counts(&word.value)) {
            return true;
        }
    }
    false
}

fn range(toks: &[Tok], (first, last): Span) -> Result<Range<usize>, Shape> {
    let start = toks.get(first).ok_or(Shape::Unplaced)?.start;
    let end = toks.get(last).ok_or(Shape::Unplaced)?.end;
    Ok(start..end)
}

fn list_edit(
    sql: &str,
    toks: &[Tok],
    first: usize,
    list: &[Span],
    scope: Scope<'_>,
) -> Result<Edit, Shape> {
    let mut items = Vec::with_capacity(list.len());
    for &element in list {
        if construct_open(toks, element.0).is_some() {
            items.push(span_item(toks, element)?);
            continue;
        }
        match span_position(toks, element, true) {
            Position::None => {}
            Position::Unusable => return Err(Shape::Position),
            Position::At(position) => {
                return Ok(Edit {
                    range: range(toks, element)?,
                    text: item_source(sql, toks, first, position, scope)?,
                    substituted: true,
                });
            }
        }
        hive_sets::plain_span(toks, element).map_err(|_| Shape::Mixed(Mixed::Unread))?;
        items.push(Item::Plain(element));
    }
    let named = hive_sets::span_aliases(sql, toks, first, scope.dialect).map_err(mixed)?;
    let same = |left: &Span, right: &Span| {
        hive_sets::spelled(toks, *left).eq(hive_sets::spelled(toks, *right))
    };
    let scan = |span: &Span| hive_sets::span_key(sql, toks, *span, scope.dialect);
    let mut rendered = Vec::with_capacity(items.len());
    for set in regrouped(&items, same, scan, &named)? {
        let mut parts = Vec::with_capacity(set.len());
        for key in set {
            parts.push(source(sql, toks, key)?);
        }
        rendered.push(format!("({})", parts.join(", ")));
    }
    let tail = list.last().map_or(first, |(_, end)| *end);
    Ok(Edit {
        range: range(toks, (first, tail))?,
        text: format!("GROUPING SETS ({})", rendered.join(", ")),
        substituted: false,
    })
}

fn span_item(toks: &[Tok], (first, last): Span) -> Result<Item<Span>, Shape> {
    let unread = Shape::Mixed(Mixed::Unread);
    let open = construct_open(toks, first).ok_or(unread)?;
    if closing(toks, open) != Some(last) || last == open + 1 {
        return Err(unread);
    }
    let sets = starts_sets(toks, first);
    let mut units = Vec::new();
    for unit in elements(toks, open + 1, last)? {
        units.push(unit_members(toks, unit, sets)?);
    }
    Ok(if sets {
        Item::Sets(units)
    } else if is(toks, first, Keyword::ROLLUP) {
        Item::Rollup(units)
    } else {
        Item::Cube(units)
    })
}

fn unit_members(toks: &[Tok], (first, last): Span, sets: bool) -> Result<Vec<Span>, Shape> {
    let unread = Shape::Mixed(Mixed::Unread);
    let members = if !matches!(token_at(toks, first), Some(Token::LParen)) {
        vec![(first, last)]
    } else if closing(toks, first) != Some(last) {
        return Err(unread);
    } else if last == first + 1 {
        if !sets {
            return Err(unread);
        }
        Vec::new()
    } else {
        elements(toks, first + 1, last)?
    };
    for member in &members {
        hive_sets::plain_span(toks, *member).map_err(|_| unread)?;
    }
    Ok(members)
}

#[cfg(test)]
mod tests;
