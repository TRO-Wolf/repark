use std::collections::BTreeSet;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByWithModifier, Query,
    SelectItem, UnaryOperator, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::Dialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::Token;

use super::{
    Edit, Position, Rules, Shape, Span, Tok, check_element, closing, elements, is, list_start,
    modifier_kind, position, select_items, source, span_position, starts_sets, token_at,
};

const GROUPING_ID: [&str; 2] = ["grouping_id", "grouping__id"];
const NESTED: [&str; 2] = ["rollup", "cube"];
const WRAPPERS: [&str; 15] = [
    "positive",
    "boolean",
    "tinyint",
    "smallint",
    "int",
    "bigint",
    "float",
    "double",
    "decimal",
    "date",
    "timestamp",
    "timestamp_ntz",
    "timestamp_ltz",
    "binary",
    "string",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Listed {
    Unset,
    SetOnly,
    Alike,
    Alias,
    Unordered,
}

impl Listed {
    pub(super) fn shape(self) -> &'static str {
        match self {
            Listed::Unset => {
                "GROUP BY a, b GROUPING SETS (...) with a GROUP BY key that no grouping set names \
                 as written"
            }
            Listed::SetOnly => {
                "GROUP BY a, b GROUPING SETS (...) with two or more grouping set keys outside the \
                 GROUP BY list"
            }
            Listed::Alike => {
                "GROUP BY a, b GROUPING SETS (...) with two keys written differently over the \
                 same columns, or a key whose columns RePark cannot list, which Spark may match \
                 as one key"
            }
            Listed::Alias => {
                "GROUP BY a, b GROUPING SETS (...) with a key that names a select-list alias, \
                 which Spark may count as a key of its own"
            }
            Listed::Unordered => {
                "GROUP BY a, b GROUPING SETS (...) with grouping_id where no order of the grouping \
                 sets numbers it by the GROUP BY list"
            }
        }
    }
}

struct GroupingId;

impl Visitor for GroupingId {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if calls(expr) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

pub(super) fn calls(expr: &Expr) -> bool {
    match expr {
        Expr::Function(function) => named(function, &GROUPING_ID),
        Expr::Identifier(ident) => counts(&ident.value),
        Expr::CompoundIdentifier(idents) => idents.iter().any(|ident| counts(&ident.value)),
        _ => false,
    }
}

impl Rules<'_> {
    pub(super) fn scanned<V: Visit>(self, node: &V) -> Self {
        Self {
            grouping_id: node.visit(&mut GroupingId).is_break(),
            ..self
        }
    }
}

pub(super) fn counts(word: &str) -> bool {
    GROUPING_ID
        .iter()
        .any(|name| word.eq_ignore_ascii_case(name))
}

fn named(function: &Function, names: &[&str]) -> bool {
    let written = function.name.to_string();
    let last = written
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .trim_matches(['"', '`']);
    names.iter().any(|name| last.eq_ignore_ascii_case(name))
}

pub(super) fn plain(expr: &Expr) -> bool {
    let grouping = match expr {
        Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_) | Expr::Tuple(_) => true,
        Expr::Function(function) => named(function, &NESTED),
        _ => false,
    };
    !grouping && position(expr, true) == Position::None
}

pub(super) struct Key {
    plain: bool,
    reduced: Option<String>,
    names: BTreeSet<String>,
    bare: BTreeSet<String>,
}

#[derive(Default)]
struct Columns {
    names: BTreeSet<String>,
    bare: BTreeSet<String>,
}

impl Visitor for Columns {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        ControlFlow::Break(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(ident) => {
                let name = ident.value.to_ascii_lowercase();
                self.names.insert(name.clone());
                self.bare.insert(name);
            }
            Expr::CompoundIdentifier(idents) => {
                let Some(last) = idents.last() else {
                    return ControlFlow::Break(());
                };
                self.names.insert(last.value.to_ascii_lowercase());
            }
            Expr::Function(function) if bare_call(function) => {}
            Expr::Value(_)
            | Expr::TypedString(_)
            | Expr::Interval(_)
            | Expr::BinaryOp { .. }
            | Expr::UnaryOp { .. }
            | Expr::Nested(_)
            | Expr::Cast { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_)
            | Expr::IsDistinctFrom(..)
            | Expr::IsNotDistinctFrom(..)
            | Expr::InList { .. }
            | Expr::Between { .. }
            | Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::RLike { .. }
            | Expr::SimilarTo { .. }
            | Expr::Case { .. }
            | Expr::Extract { .. }
            | Expr::Ceil { .. }
            | Expr::Floor { .. }
            | Expr::Position { .. }
            | Expr::Substring { .. }
            | Expr::Trim { .. }
            | Expr::Overlay { .. }
            | Expr::AtTimeZone { .. } => {}
            _ => return ControlFlow::Break(()),
        }
        ControlFlow::Continue(())
    }
}

pub(super) fn bare_call(function: &Function) -> bool {
    let bare = function.over.is_none()
        && function.filter.is_none()
        && function.null_treatment.is_none()
        && function.within_group.is_empty()
        && matches!(function.parameters, FunctionArguments::None);
    bare && match &function.args {
        FunctionArguments::None => true,
        FunctionArguments::Subquery(_) => false,
        FunctionArguments::List(list) => {
            list.duplicate_treatment.is_none()
                && list.clauses.is_empty()
                && list
                    .args
                    .iter()
                    .all(|arg| matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(_))))
        }
    }
}

fn wrapped(function: &Function) -> Option<&Expr> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    match list.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))]
            if bare_call(function) && named(function, &WRAPPERS) =>
        {
            Some(inner)
        }
        _ => None,
    }
}

fn reduced(mut expr: &Expr) -> Option<String> {
    loop {
        expr = match expr {
            Expr::Nested(inner)
            | Expr::Cast { expr: inner, .. }
            | Expr::UnaryOp {
                op: UnaryOperator::Plus,
                expr: inner,
            } => inner,
            Expr::Function(function) => wrapped(function)?,
            Expr::Identifier(ident) => return Some(ident.value.to_ascii_lowercase()),
            Expr::CompoundIdentifier(idents) => {
                return idents.last().map(|ident| ident.value.to_ascii_lowercase());
            }
            _ => return None,
        };
    }
}

pub(super) fn key_of(expr: &Expr) -> Result<Key, Shape> {
    let mut columns = Columns::default();
    if expr.visit(&mut columns).is_break() {
        return Err(Shape::Listed(Listed::Alike));
    }
    Ok(Key {
        plain: matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)),
        reduced: reduced(expr),
        names: columns.names,
        bare: columns.bare,
    })
}

fn alike(left: &Key, right: &Key) -> bool {
    match (left.plain, right.plain) {
        (true, true) => false,
        (false, false) => left.names == right.names,
        _ => left.reduced.is_some() && left.reduced == right.reduced,
    }
}

pub(super) fn aliases(projection: &[SelectItem]) -> Result<BTreeSet<String>, Shape> {
    let mut found = BTreeSet::new();
    for item in projection {
        match item {
            SelectItem::UnnamedExpr(_) => {}
            SelectItem::ExprWithAlias { alias, .. } => {
                found.insert(alias.value.to_ascii_lowercase());
            }
            SelectItem::ExprWithAliases { aliases, .. } => {
                found.extend(aliases.iter().map(|alias| alias.value.to_ascii_lowercase()));
            }
            SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
                if options.opt_replace.is_some()
                    || options.opt_rename.is_some()
                    || options.opt_alias.is_some()
                {
                    return Err(Shape::Listed(Listed::Alias));
                }
            }
        }
    }
    Ok(found)
}

fn read_all<'d, T>(
    text: &str,
    dialect: &'d dyn Dialect,
    unread: Shape,
    read: impl FnOnce(&mut Parser<'d>) -> Result<T, ParserError>,
) -> Result<T, Shape> {
    let mut parser = Parser::new(dialect)
        .try_with_sql(text)
        .map_err(|_| unread)?;
    let found = read(&mut parser).map_err(|_| unread)?;
    if parser.peek_token().token == Token::EOF {
        Ok(found)
    } else {
        Err(unread)
    }
}

pub(super) fn span_aliases(
    sql: &str,
    toks: &[Tok],
    first: usize,
    dialect: &dyn Dialect,
) -> Result<BTreeSet<String>, Shape> {
    let unread = Shape::Listed(Listed::Alias);
    let mut items = Vec::new();
    for item in select_items(toks, first).ok_or(unread)? {
        let text = source(sql, toks, item)?;
        items.push(read_all(&text, dialect, unread, Parser::parse_select_item)?);
    }
    aliases(&items)
}

pub(super) fn span_key(
    sql: &str,
    toks: &[Tok],
    span: Span,
    dialect: &dyn Dialect,
) -> Result<Key, Shape> {
    let text = source(sql, toks, span)?;
    key_of(&read_all(
        &text,
        dialect,
        Shape::Listed(Listed::Alike),
        Parser::parse_expr,
    )?)
}

fn adds(set: &[usize], seen: usize) -> Option<usize> {
    let mut fresh: Vec<usize> = set.iter().copied().filter(|key| *key >= seen).collect();
    fresh.sort_unstable();
    fresh.dedup();
    fresh
        .iter()
        .zip(seen..)
        .all(|(key, next)| *key == next)
        .then_some(fresh.len())
}

fn placement(indexed: &[Vec<usize>]) -> Option<Vec<usize>> {
    let mut left: Vec<usize> = (0..indexed.len()).collect();
    let mut placed = Vec::with_capacity(indexed.len());
    let mut seen = 0;
    while !left.is_empty() {
        let (at, added) = left
            .iter()
            .enumerate()
            .find_map(|(at, set)| Some((at, adds(indexed.get(*set)?, seen)?)))?;
        placed.push(left.remove(at));
        seen += added;
    }
    Some(placed)
}

pub(super) fn arrange<'s, T>(
    list: &'s [T],
    sets: &'s [Vec<T>],
    same: impl Fn(&T, &T) -> bool,
    scan: impl Fn(&T) -> Result<Key, Shape>,
    aliases: &BTreeSet<String>,
    grouping_id: bool,
) -> Result<Vec<Vec<&'s T>>, Shape> {
    let mut keys: Vec<&T> = Vec::with_capacity(list.len() + 1);
    for key in list {
        if !keys.iter().any(|seen| same(seen, key)) {
            keys.push(key);
        }
    }
    let listed = keys.len();
    let mut indexed = Vec::with_capacity(sets.len());
    for set in sets {
        let mut at = Vec::with_capacity(set.len());
        for element in set {
            let index = if let Some(index) = keys.iter().position(|key| same(key, element)) {
                index
            } else {
                keys.push(element);
                keys.len() - 1
            };
            at.push(index);
        }
        indexed.push(at);
    }
    if (0..listed).any(|key| !indexed.iter().flatten().any(|index| *index == key)) {
        return Err(Shape::Listed(Listed::Unset));
    }
    if keys.len() > listed + 1 {
        return Err(Shape::Listed(Listed::SetOnly));
    }
    let mut scanned: Vec<Key> = Vec::with_capacity(keys.len());
    for key in &keys {
        let found = scan(key)?;
        if found.bare.iter().any(|name| aliases.contains(name)) {
            return Err(Shape::Listed(Listed::Alias));
        }
        if scanned.iter().any(|seen| alike(seen, &found)) {
            return Err(Shape::Listed(Listed::Alike));
        }
        scanned.push(found);
    }
    let order = match placement(&indexed) {
        Some(order) => order,
        None if grouping_id => return Err(Shape::Listed(Listed::Unordered)),
        None => (0..sets.len()).collect(),
    };
    let mut placed = Vec::with_capacity(order.len());
    for set in order {
        let (Some(elements), Some(at)) = (sets.get(set), indexed.get(set)) else {
            return Err(Shape::Unplaced);
        };
        let mut pairs: Vec<(usize, &T)> = at.iter().copied().zip(elements).collect();
        pairs.sort_by_key(|(key, _)| *key);
        placed.push(pairs.into_iter().map(|(_, element)| element).collect());
    }
    Ok(placed)
}

pub(super) fn regroup(
    exprs: &mut Vec<Expr>,
    modifiers: &mut Vec<GroupByWithModifier>,
    projection: &[SelectItem],
    rules: Rules<'_>,
) -> ControlFlow<Shape> {
    let [GroupByWithModifier::GroupingSets(Expr::GroupingSets(sets))] = modifiers.as_slice() else {
        return ControlFlow::Break(Shape::ListedSets);
    };
    if !exprs.iter().chain(sets.iter().flatten()).all(plain) {
        return ControlFlow::Break(Shape::ListedSets);
    }
    let named = match aliases(projection) {
        Ok(named) => named,
        Err(shape) => return ControlFlow::Break(shape),
    };
    let same = |left: &Expr, right: &Expr| left == right;
    let regrouped = match arrange(exprs, sets, same, key_of, &named, rules.grouping_id) {
        Ok(placed) => placed
            .into_iter()
            .map(|set| set.into_iter().cloned().collect())
            .collect(),
        Err(shape) => return ControlFlow::Break(shape),
    };
    *exprs = vec![Expr::GroupingSets(regrouped)];
    modifiers.clear();
    ControlFlow::Continue(())
}

fn members(toks: &[Tok], (first, last): Span) -> Result<Vec<Span>, Shape> {
    if !matches!(token_at(toks, first), Some(Token::LParen)) {
        return Ok(vec![(first, last)]);
    }
    if closing(toks, first) != Some(last) {
        return Err(Shape::ListedSets);
    }
    if last == first + 1 {
        return Ok(Vec::new());
    }
    elements(toks, first + 1, last)
}

pub(super) fn plain_span(toks: &[Tok], (first, last): Span) -> Result<(), Shape> {
    let all = first == last && is(toks, first, Keyword::ALL);
    if all
        || check_element(toks, (first, last)).is_err()
        || span_position(toks, (first, last), true) != Position::None
    {
        return Err(Shape::ListedSets);
    }
    Ok(())
}

pub(super) fn spelled(toks: &[Tok], (first, last): Span) -> impl Iterator<Item = &Token> {
    toks.get(first..=last)
        .unwrap_or_default()
        .iter()
        .map(|tok| &tok.token)
}

pub(super) fn edit(
    sql: &str,
    toks: &[Tok],
    at: usize,
    dialect: &dyn Dialect,
) -> Result<Edit, Shape> {
    let first = list_start(toks, at).ok_or(Shape::Unplaced)?;
    let open = at + 2;
    if !matches!(token_at(toks, open), Some(Token::LParen)) {
        return Err(Shape::ListedSets);
    }
    let close = closing(toks, open).ok_or(Shape::Unplaced)?;
    if modifier_kind(toks, close + 1).is_some() || starts_sets(toks, close + 1) {
        return Err(Shape::Twice);
    }
    let list = elements(toks, first, at)?;
    let mut sets = Vec::new();
    for set in elements(toks, open + 1, close)? {
        sets.push(members(toks, set)?);
    }
    for element in list.iter().chain(sets.iter().flatten()) {
        plain_span(toks, *element)?;
    }
    let grouping_id = toks
        .iter()
        .any(|tok| matches!(&tok.token, Token::Word(word) if counts(&word.value)));
    let named = span_aliases(sql, toks, first, dialect)?;
    let same = |left: &Span, right: &Span| spelled(toks, *left).eq(spelled(toks, *right));
    let mut rendered = Vec::with_capacity(sets.len());
    let scan = |span: &Span| span_key(sql, toks, *span, dialect);
    for set in arrange(&list, &sets, same, scan, &named, grouping_id)? {
        let mut parts = Vec::with_capacity(set.len());
        for element in set {
            parts.push(source(sql, toks, *element)?);
        }
        rendered.push(format!("({})", parts.join(", ")));
    }
    let start = toks.get(first).ok_or(Shape::Unplaced)?.start;
    let end = toks.get(close).ok_or(Shape::Unplaced)?.end;
    Ok(Edit {
        range: start..end,
        text: format!("GROUPING SETS ({})", rendered.join(", ")),
        substituted: false,
    })
}
