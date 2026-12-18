use std::any::Any;
use std::collections::HashMap;
use std::ops::{ControlFlow, Range};
use std::sync::Arc;

use datafusion::common::config::{ConfigEntry, ConfigExtension, ConfigOptions, ExtensionOptions};
use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::logical_expr::AggregateUDF;
use datafusion::sql::parser::{CopyToSource, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, GroupByWithModifier, Query, SelectItem, SetExpr, Statement, UnaryOperator,
    Value, Visit, VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::{Dialect, dialect_from_str};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, Tokenizer};

pub(crate) const REFUSAL_TAIL: &str = "RePark plans only one WITH ROLLUP or WITH CUBE over \
     plain grouping expressions, as GROUP BY ROLLUP (...) or CUBE (...), plans GROUP BY a, b \
     GROUPING SETS (...) as GROUP BY GROUPING SETS (...) when its grouping_id can follow the GROUP \
     BY list, and refuses every other GROUP BY modifier before anything is planned or written";

const MENTIONS: [&[u8]; 4] = [b"rollup", b"cube", b"totals", b"grouping"];
const MAX_REWRITES: usize = 64;
const STOPS: [Keyword; 19] = [
    Keyword::SELECT,
    Keyword::FROM,
    Keyword::WHERE,
    Keyword::HAVING,
    Keyword::WINDOW,
    Keyword::QUALIFY,
    Keyword::ORDER,
    Keyword::LIMIT,
    Keyword::UNION,
    Keyword::INTERSECT,
    Keyword::EXCEPT,
    Keyword::MINUS,
    Keyword::VALUES,
    Keyword::ON,
    Keyword::JOIN,
    Keyword::USING,
    Keyword::SET,
    Keyword::INTO,
    Keyword::WITH,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Shape {
    Totals,
    Twice,
    All,
    OverSets,
    Tuple,
    ListedSets,
    Listed(hive_sets::Listed),
    Position,
    Unplaced,
}

impl Shape {
    pub(crate) fn refusal(self) -> DataFusionError {
        let shape = match self {
            Shape::Totals => "GROUP BY ... WITH TOTALS",
            Shape::Twice => "GROUP BY ... with two modifiers",
            Shape::All => "GROUP BY ALL with a modifier",
            Shape::OverSets => "GROUP BY ROLLUP, CUBE, GROUPING SETS or () with a modifier",
            Shape::Tuple => "GROUP BY (a, b) with a modifier",
            Shape::ListedSets => "GROUP BY a, b GROUPING SETS (...)",
            Shape::Listed(listed) => listed.shape(),
            Shape::Position => {
                "GROUP BY with a position (an integer literal key) under a modifier or inside \
                 ROLLUP, CUBE or GROUPING SETS that does not name one plain select item (zero, \
                 negative, out of range, at or after a star, an integer literal or aggregate \
                 item, or spark.sql.groupByOrdinal=false)"
            }
            Shape::Unplaced => "GROUP BY with a modifier RePark could not rewrite",
        };
        DataFusionError::Plan(format!("{shape} is refused: {REFUSAL_TAIL}"))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Rollup,
    Cube,
}

#[derive(Clone, Copy)]
enum Modifier {
    Grouping(Kind),
    Totals,
}

impl Kind {
    fn word(self) -> &'static str {
        match self {
            Kind::Rollup => "ROLLUP",
            Kind::Cube => "CUBE",
        }
    }
}

pub(crate) const GROUP_BY_ORDINAL_KEY: &str = "spark.sql.groupByOrdinal";

#[derive(Clone, Copy, Debug)]
struct GroupByOrdinal {
    enabled: bool,
}

impl ConfigExtension for GroupByOrdinal {
    const PREFIX: &'static str = "repark.group_by_ordinal";
}

impl ExtensionOptions for GroupByOrdinal {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(*self)
    }

    fn set(&mut self, key: &str, _value: &str) -> datafusion::common::Result<()> {
        Err(DataFusionError::Configuration(format!(
            "`{}.{key}` is not a settable option; use `{GROUP_BY_ORDINAL_KEY}`",
            Self::PREFIX
        )))
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        Vec::new()
    }
}

pub(crate) fn group_by_ordinal(options: &ConfigOptions) -> bool {
    options
        .extensions
        .get::<GroupByOrdinal>()
        .is_none_or(|held| held.enabled)
}

pub(crate) fn set_group_by_ordinal(options: &mut ConfigOptions, enabled: bool) {
    options.extensions.insert(GroupByOrdinal { enabled });
}

pub(crate) fn parse_group_by_ordinal(raw: &str) -> Option<bool> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("true") {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Rules<'a> {
    ordinal: bool,
    grouping_id: bool,
    aggregates: &'a HashMap<String, Arc<AggregateUDF>>,
}

impl<'a> Rules<'a> {
    pub(crate) fn of(state: &'a SessionState) -> Self {
        Self {
            ordinal: group_by_ordinal(state.config_options()),
            grouping_id: true,
            aggregates: state.aggregate_functions(),
        }
    }

    fn holds_aggregate(self, expr: &Expr) -> bool {
        let mut found = Aggregates {
            names: self.aggregates,
            depth: 0,
        };
        Visit::visit(expr, &mut found).is_break()
    }
}

struct Aggregates<'a> {
    names: &'a HashMap<String, Arc<AggregateUDF>>,
    depth: usize,
}

impl Visitor for Aggregates<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.depth = self.depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let Expr::Function(function) = expr else {
            return ControlFlow::Continue(());
        };
        let written = function.name.to_string();
        let name = written
            .rsplit('.')
            .next()
            .unwrap_or_default()
            .trim_matches(['"', '`'])
            .to_ascii_lowercase();
        if self.depth == 0 && (function.over.is_some() || self.names.contains_key(&name)) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

struct Regroup<'a> {
    rules: Rules<'a>,
}

impl VisitorMut for Regroup<'_> {
    type Break = Shape;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Shape> {
        regroup_body(query.body.as_mut(), self.rules)
    }
}

fn regroup_body(body: &mut SetExpr, rules: Rules<'_>) -> ControlFlow<Shape> {
    match body {
        SetExpr::Select(select) => {
            regroup_group_by(&mut select.group_by, &select.projection, rules)
        }
        SetExpr::SetOperation { left, right, .. } => {
            regroup_body(left, rules)?;
            regroup_body(right, rules)
        }
        _ => ControlFlow::Continue(()),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    None,
    Unusable,
    At(usize),
}

fn number_position(text: &str, long: bool, signed: bool, long_counts: bool) -> Position {
    if long {
        return if long_counts {
            Position::Unusable
        } else {
            Position::None
        };
    }
    if signed {
        return Position::Unusable;
    }
    text.parse().map_or(Position::Unusable, Position::At)
}

fn position(mut expr: &Expr, long_counts: bool) -> Position {
    let mut signed = false;
    loop {
        match expr {
            Expr::Nested(inner) => expr = inner.as_ref(),
            Expr::UnaryOp {
                op: UnaryOperator::Minus | UnaryOperator::Plus,
                expr: inner,
            } => {
                signed = true;
                expr = inner.as_ref();
            }
            Expr::Value(value) => {
                return match &value.value {
                    Value::Number(text, long) if is_digits(text) => {
                        number_position(text, *long, signed, long_counts)
                    }
                    _ => Position::None,
                };
            }
            _ => return Position::None,
        }
    }
}

fn chosen_item<'p>(projection: &'p [SelectItem], at: usize, rules: Rules<'_>) -> Option<&'p Expr> {
    if !rules.ordinal {
        return None;
    }
    let mut found = None;
    for item in projection.get(..at)? {
        found = match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
            _ => return None,
        };
    }
    found.filter(|expr| position(expr, true) == Position::None && !rules.holds_aggregate(expr))
}

fn substitute(
    key: &mut Expr,
    projection: &[SelectItem],
    rules: Rules<'_>,
    long_counts: bool,
) -> ControlFlow<Shape> {
    let at = match position(key, long_counts) {
        Position::None => return ControlFlow::Continue(()),
        Position::Unusable => return ControlFlow::Break(Shape::Position),
        Position::At(at) => at,
    };
    match chosen_item(projection, at, rules) {
        Some(item) => {
            *key = item.clone();
            ControlFlow::Continue(())
        }
        None => ControlFlow::Break(Shape::Position),
    }
}

fn positions_in_sets(
    exprs: &mut [Expr],
    projection: &[SelectItem],
    rules: Rules<'_>,
) -> ControlFlow<Shape> {
    for expr in exprs {
        let (Expr::Rollup(sets) | Expr::Cube(sets) | Expr::GroupingSets(sets)) = expr else {
            continue;
        };
        for key in sets.iter_mut().flatten() {
            substitute(key, projection, rules, false)?;
        }
    }
    ControlFlow::Continue(())
}

fn regroup_group_by(
    group_by: &mut GroupByExpr,
    projection: &[SelectItem],
    rules: Rules<'_>,
) -> ControlFlow<Shape> {
    let (exprs, modifiers) = match group_by {
        GroupByExpr::All(modifiers) if modifiers.is_empty() => return ControlFlow::Continue(()),
        GroupByExpr::All(_) => return ControlFlow::Break(Shape::All),
        GroupByExpr::Expressions(exprs, modifiers) => (exprs, modifiers),
    };
    let kind = match modifiers.as_slice() {
        [] => return positions_in_sets(exprs, projection, rules),
        [GroupByWithModifier::Rollup] => Kind::Rollup,
        [GroupByWithModifier::Cube] => Kind::Cube,
        [GroupByWithModifier::Totals] => return ControlFlow::Break(Shape::Totals),
        [GroupByWithModifier::GroupingSets(_)] => {
            return hive_sets::regroup(exprs, modifiers, projection, rules);
        }
        _ => return ControlFlow::Break(Shape::Twice),
    };
    let mut sets = Vec::with_capacity(exprs.len());
    for expr in &*exprs {
        match expr {
            Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_) => {
                return ControlFlow::Break(Shape::OverSets);
            }
            Expr::Tuple(items) if items.is_empty() => return ControlFlow::Break(Shape::OverSets),
            Expr::Tuple(_) => return ControlFlow::Break(Shape::Tuple),
            other => {
                let mut key = other.clone();
                substitute(&mut key, projection, rules, true)?;
                sets.push(vec![key]);
            }
        }
    }
    let element = match kind {
        Kind::Rollup => Expr::Rollup(sets),
        Kind::Cube => Expr::Cube(sets),
    };
    *exprs = vec![element];
    modifiers.clear();
    ControlFlow::Continue(())
}

fn is_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

pub(crate) fn regroup_parsed(
    statement: &mut DfStatement,
    rules: Rules<'_>,
) -> Option<DataFusionError> {
    let mut current = statement;
    loop {
        match current {
            DfStatement::Statement(inner) => {
                return regroup_statement(inner, rules).err().map(Shape::refusal);
            }
            DfStatement::Explain(explain) => current = explain.statement.as_mut(),
            DfStatement::CopyTo(copy) => {
                let CopyToSource::Query(query) = &mut copy.source else {
                    return None;
                };
                let rules = rules.scanned(&**query);
                return match query.visit(&mut Regroup { rules }) {
                    ControlFlow::Break(shape) => Some(shape.refusal()),
                    ControlFlow::Continue(()) => None,
                };
            }
            DfStatement::CreateExternalTable(_) | DfStatement::Reset(_) => return None,
        }
    }
}

pub(crate) fn regroup_statement(statement: &mut Statement, rules: Rules<'_>) -> Result<(), Shape> {
    let rules = rules.scanned(&*statement);
    match statement.visit(&mut Regroup { rules }) {
        ControlFlow::Break(shape) => Err(shape),
        ControlFlow::Continue(()) => Ok(()),
    }
}

pub(crate) fn regroup_expr(expr: &mut Expr, rules: Rules<'_>) -> Option<DataFusionError> {
    let rules = rules.scanned(&*expr);
    match expr.visit(&mut Regroup { rules }) {
        ControlFlow::Break(shape) => Some(shape.refusal()),
        ControlFlow::Continue(()) => None,
    }
}

pub(crate) fn regroup_session_sql(
    state: &SessionState,
    sql: &str,
) -> Option<Result<String, DataFusionError>> {
    let options = state.config_options();
    let dialect = dialect_from_str(options.sql_parser.dialect)?;
    regroup_sql(sql, dialect.as_ref(), Rules::of(state))
}

pub(crate) fn regroup_sql(
    sql: &str,
    dialect: &dyn Dialect,
    rules: Rules<'_>,
) -> Option<Result<String, DataFusionError>> {
    let bytes = sql.as_bytes();
    let mentioned = MENTIONS.iter().any(|word| {
        bytes
            .windows(word.len())
            .any(|window| window.eq_ignore_ascii_case(word))
    });
    if !mentioned {
        return None;
    }
    match rewrite(sql, Scope { dialect, rules }) {
        Ok(None) => None,
        Ok(Some(text)) => Some(Ok(text)),
        Err(shape) => Some(Err(shape.refusal())),
    }
}

#[derive(Clone, Copy)]
struct Scope<'a> {
    dialect: &'a dyn Dialect,
    rules: Rules<'a>,
}

struct Edit {
    range: Range<usize>,
    text: String,
    substituted: bool,
}

fn rewrite(sql: &str, scope: Scope<'_>) -> Result<Option<String>, Shape> {
    let mut text: Option<String> = None;
    let mut substituted = false;
    for _ in 0..=MAX_REWRITES {
        let current = text.as_deref().unwrap_or(sql);
        let Some(toks) = significant(current, scope.dialect)? else {
            return if text.is_none() {
                Ok(None)
            } else {
                Err(Shape::Unplaced)
            };
        };
        match next_edit(current, &toks, scope)? {
            None => {
                verify(sql, current, scope, substituted)?;
                return Ok(text);
            }
            Some(edit) => {
                substituted |= edit.substituted;
                let mut next = current.to_string();
                next.replace_range(edit.range, &edit.text);
                text = Some(next);
            }
        }
    }
    Err(Shape::Unplaced)
}

fn verify(
    original: &str,
    rewritten: &str,
    scope: Scope<'_>,
    substituted: bool,
) -> Result<(), Shape> {
    let dialect = scope.dialect;
    let Ok(mut expected) = Parser::parse_sql(dialect, original) else {
        return if substituted {
            Err(Shape::Position)
        } else {
            Ok(())
        };
    };
    for statement in &mut expected {
        regroup_statement(statement, scope.rules)?;
    }
    let found = Parser::parse_sql(dialect, rewritten).map_err(|_| Shape::Unplaced)?;
    let expected: Vec<String> = expected.iter().map(ToString::to_string).collect();
    let found: Vec<String> = found.iter().map(ToString::to_string).collect();
    if expected == found {
        Ok(())
    } else {
        Err(Shape::Unplaced)
    }
}

type Span = (usize, usize);

struct Tok {
    token: Token,
    start: usize,
    end: usize,
}

fn significant(sql: &str, dialect: &dyn Dialect) -> Result<Option<Vec<Tok>>, Shape> {
    let Ok(spanned) = Tokenizer::new(dialect, sql)
        .with_unescape(false)
        .tokenize_with_location()
    else {
        return Ok(None);
    };
    let lines: Vec<usize> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(at, _)| at + 1))
        .collect();
    let mut toks = Vec::with_capacity(spanned.len());
    for item in spanned {
        if matches!(item.token, Token::Whitespace(_) | Token::EOF) {
            continue;
        }
        let start = offset(sql, &lines, item.span.start).ok_or(Shape::Unplaced)?;
        let end = offset(sql, &lines, item.span.end).ok_or(Shape::Unplaced)?;
        if start >= end {
            return Err(Shape::Unplaced);
        }
        toks.push(Tok {
            token: item.token,
            start,
            end,
        });
    }
    Ok(Some(toks))
}

fn offset(sql: &str, lines: &[usize], at: Location) -> Option<usize> {
    let line = usize::try_from(at.line).ok()?.checked_sub(1)?;
    let column = usize::try_from(at.column).ok()?.checked_sub(1)?;
    let start = *lines.get(line)?;
    let rest = sql.get(start..)?;
    rest.char_indices()
        .map(|(at, _)| at)
        .chain(std::iter::once(rest.len()))
        .nth(column)
        .map(|at| start + at)
}

fn is(toks: &[Tok], at: usize, keyword: Keyword) -> bool {
    matches!(
        toks.get(at).map(|tok| &tok.token),
        Some(Token::Word(word)) if word.keyword == keyword && word.quote_style.is_none()
    )
}

fn token_at(toks: &[Tok], at: usize) -> Option<&Token> {
    toks.get(at).map(|tok| &tok.token)
}

fn opens(token: &Token) -> bool {
    matches!(token, Token::LParen | Token::LBracket | Token::LBrace)
}

fn closes(token: &Token) -> bool {
    matches!(token, Token::RParen | Token::RBracket | Token::RBrace)
}

fn list_start(toks: &[Tok], at: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut index = at;
    while index > 0 {
        index -= 1;
        let token = token_at(toks, index)?;
        if closes(token) {
            depth += 1;
            continue;
        }
        if opens(token) {
            depth = depth.checked_sub(1)?;
            continue;
        }
        if depth > 0 {
            continue;
        }
        if is(toks, index, Keyword::BY) && index > 0 && is(toks, index - 1, Keyword::GROUP) {
            return Some(index + 1);
        }
        let distinct_from =
            is(toks, index, Keyword::FROM) && index > 0 && is(toks, index - 1, Keyword::DISTINCT);
        if !distinct_from && STOPS.iter().any(|stop| is(toks, index, *stop)) {
            return None;
        }
    }
    None
}

fn modifier_kind(toks: &[Tok], at: usize) -> Option<Modifier> {
    if !is(toks, at, Keyword::WITH) {
        return None;
    }
    let kind = if is(toks, at + 1, Keyword::ROLLUP) {
        Modifier::Grouping(Kind::Rollup)
    } else if is(toks, at + 1, Keyword::CUBE) {
        Modifier::Grouping(Kind::Cube)
    } else if is(toks, at + 1, Keyword::TOTALS) {
        Modifier::Totals
    } else {
        return None;
    };
    let names_a_cte =
        is(toks, at + 2, Keyword::AS) || matches!(token_at(toks, at + 2), Some(Token::LParen));
    if names_a_cte { None } else { Some(kind) }
}

fn starts_sets(toks: &[Tok], at: usize) -> bool {
    is(toks, at, Keyword::GROUPING) && is(toks, at + 1, Keyword::SETS)
}

fn elements(toks: &[Tok], first: usize, end: usize) -> Result<Vec<(usize, usize)>, Shape> {
    let mut found = Vec::new();
    let mut depth = 0usize;
    let mut start = first;
    for index in first..end {
        let token = token_at(toks, index).ok_or(Shape::Unplaced)?;
        if opens(token) {
            depth += 1;
        } else if closes(token) {
            depth = depth.checked_sub(1).ok_or(Shape::Unplaced)?;
        } else if depth == 0 && matches!(token, Token::Comma) {
            if index == start {
                return Err(Shape::Unplaced);
            }
            found.push((start, index - 1));
            start = index + 1;
        }
    }
    if start >= end || depth != 0 {
        return Err(Shape::Unplaced);
    }
    found.push((start, end - 1));
    Ok(found)
}

fn check_element(toks: &[Tok], (first, last): (usize, usize)) -> Result<(), Shape> {
    let grouping_element = ((is(toks, first, Keyword::ROLLUP) || is(toks, first, Keyword::CUBE))
        && matches!(token_at(toks, first + 1), Some(Token::LParen)))
        || starts_sets(toks, first);
    if grouping_element {
        return Err(Shape::OverSets);
    }
    if !matches!(token_at(toks, first), Some(Token::LParen))
        || !matches!(token_at(toks, last), Some(Token::RParen))
    {
        return Ok(());
    }
    if last == first + 1 {
        return Err(Shape::OverSets);
    }
    let mut depth = 0usize;
    for index in first..=last {
        let token = token_at(toks, index).ok_or(Shape::Unplaced)?;
        if opens(token) {
            depth += 1;
        } else if closes(token) {
            depth = depth.checked_sub(1).ok_or(Shape::Unplaced)?;
            if depth == 0 && index != last {
                return Ok(());
            }
        } else if depth == 1 && matches!(token, Token::Comma) {
            return Err(Shape::Tuple);
        }
    }
    Ok(())
}

fn span_position(
    toks: &[Tok],
    (mut first, mut last): (usize, usize),
    long_counts: bool,
) -> Position {
    let mut signed = false;
    loop {
        if last > first
            && matches!(token_at(toks, first), Some(Token::LParen))
            && matches!(token_at(toks, last), Some(Token::RParen))
        {
            first += 1;
            last -= 1;
        } else if first < last && matches!(token_at(toks, first), Some(Token::Minus | Token::Plus))
        {
            signed = true;
            first += 1;
        } else {
            break;
        }
    }
    match token_at(toks, first) {
        Some(Token::Number(text, long)) if first == last && is_digits(text) => {
            number_position(text, *long, signed, long_counts)
        }
        _ => Position::None,
    }
}

fn source(sql: &str, toks: &[Tok], (first, last): (usize, usize)) -> Result<String, Shape> {
    let start = toks.get(first).ok_or(Shape::Unplaced)?.start;
    let end = toks.get(last).ok_or(Shape::Unplaced)?.end;
    sql.get(start..end)
        .map(str::to_string)
        .ok_or(Shape::Unplaced)
}

fn select_items(toks: &[Tok], list_first: usize) -> Option<Vec<(usize, usize)>> {
    let group = list_first.checked_sub(2)?;
    let mut depth = 0usize;
    let mut index = group;
    let select = loop {
        index = index.checked_sub(1)?;
        let token = token_at(toks, index)?;
        if closes(token) {
            depth += 1;
        } else if opens(token) {
            depth = depth.checked_sub(1)?;
        } else if depth == 0 && is(toks, index, Keyword::SELECT) {
            break index;
        }
    };
    let mut start = select + 1;
    if is(toks, start, Keyword::DISTINCT) || is(toks, start, Keyword::ALL) {
        start += 1;
    }
    let mut end = group;
    for at in start..group {
        let token = token_at(toks, at)?;
        if opens(token) {
            depth += 1;
        } else if closes(token) {
            depth = depth.checked_sub(1)?;
        } else if depth == 0
            && (is(toks, at, Keyword::FROM) && !is(toks, at - 1, Keyword::DISTINCT)
                || is(toks, at, Keyword::WHERE))
        {
            end = at;
            break;
        }
    }
    elements(toks, start, end).ok()
}

fn item_expression(
    sql: &str,
    toks: &[Tok],
    (first, last): (usize, usize),
    dialect: &dyn Dialect,
) -> Result<Option<(usize, usize)>, Shape> {
    let text = source(sql, toks, (first, last))?;
    let mut parser = Parser::new(dialect)
        .try_with_sql(&text)
        .map_err(|_| Shape::Unplaced)?;
    let item = parser.parse_select_item().map_err(|_| Shape::Unplaced)?;
    if parser.peek_token().token != Token::EOF {
        return Err(Shape::Unplaced);
    }
    match item {
        SelectItem::UnnamedExpr(_) => Ok(Some((first, last))),
        SelectItem::ExprWithAlias { .. } => {
            if !matches!(token_at(toks, last), Some(Token::Word(_))) {
                return Err(Shape::Unplaced);
            }
            let named = if is(toks, last.saturating_sub(1), Keyword::AS) {
                last.checked_sub(2)
            } else {
                last.checked_sub(1)
            };
            named
                .filter(|named| *named >= first)
                .map(|named| Some((first, named)))
                .ok_or(Shape::Unplaced)
        }
        _ => Ok(None),
    }
}

fn item_source(
    sql: &str,
    toks: &[Tok],
    list_first: usize,
    at: usize,
    scope: Scope<'_>,
) -> Result<String, Shape> {
    if !scope.rules.ordinal {
        return Err(Shape::Position);
    }
    let items = select_items(toks, list_first).ok_or(Shape::Position)?;
    let mut found = None;
    for item in items.get(..at).ok_or(Shape::Position)? {
        found = Some(item_expression(sql, toks, *item, scope.dialect)?.ok_or(Shape::Position)?);
    }
    let found = found.ok_or(Shape::Position)?;
    if span_position(toks, found, true) != Position::None {
        return Err(Shape::Position);
    }
    source(sql, toks, found)
}

fn edit_at(
    sql: &str,
    toks: &[Tok],
    at: usize,
    modifier: Modifier,
    scope: Scope<'_>,
) -> Result<Edit, Shape> {
    let first = list_start(toks, at).ok_or(Shape::Unplaced)?;
    let Modifier::Grouping(kind) = modifier else {
        return Err(Shape::Totals);
    };
    let followed = modifier_kind(toks, at + 2).is_some() || starts_sets(toks, at + 2);
    if followed {
        return Err(Shape::Twice);
    }
    let listed = elements(toks, first, at)?;
    if let [(only, last)] = listed.as_slice()
        && only == last
        && is(toks, *only, Keyword::ALL)
    {
        return Err(Shape::All);
    }
    let mut parts = Vec::with_capacity(listed.len());
    let mut substituted = false;
    for element in &listed {
        check_element(toks, *element)?;
        let part = match span_position(toks, *element, true) {
            Position::None => source(sql, toks, *element)?,
            Position::Unusable => return Err(Shape::Position),
            Position::At(position) => {
                substituted = true;
                item_source(sql, toks, first, position, scope)?
            }
        };
        parts.push(format!("({part})"));
    }
    let start = toks.get(first).ok_or(Shape::Unplaced)?.start;
    let end = toks.get(at + 1).ok_or(Shape::Unplaced)?.end;
    Ok(Edit {
        range: start..end,
        text: format!("{} ({})", kind.word(), parts.join(", ")),
        substituted,
    })
}

fn construct_open(toks: &[Tok], at: usize) -> Option<usize> {
    let open = if starts_sets(toks, at) {
        at + 2
    } else if is(toks, at, Keyword::ROLLUP) || is(toks, at, Keyword::CUBE) {
        at + 1
    } else {
        return None;
    };
    matches!(token_at(toks, open), Some(Token::LParen)).then_some(open)
}

fn closing(toks: &[Tok], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (index, tok) in toks.iter().enumerate().skip(open) {
        if opens(&tok.token) {
            depth += 1;
        } else if closes(&tok.token) {
            depth = depth.checked_sub(1)?;
            if depth == 0 {
                return Some(index);
            }
        }
    }
    None
}

fn position_in(
    toks: &[Tok],
    (first, last): (usize, usize),
) -> Result<Option<(Span, usize)>, Shape> {
    match span_position(toks, (first, last), false) {
        Position::At(position) => return Ok(Some(((first, last), position))),
        Position::Unusable => return Err(Shape::Position),
        Position::None => {}
    }
    let tuple = matches!(token_at(toks, first), Some(Token::LParen))
        && closing(toks, first) == Some(last)
        && last > first + 1;
    if !tuple {
        return Ok(None);
    }
    for inner in elements(toks, first + 1, last)? {
        match span_position(toks, inner, false) {
            Position::At(position) => return Ok(Some((inner, position))),
            Position::Unusable => return Err(Shape::Position),
            Position::None => {}
        }
    }
    Ok(None)
}

fn position_edit(
    sql: &str,
    toks: &[Tok],
    at: usize,
    open: usize,
    scope: Scope<'_>,
) -> Result<Option<Edit>, Shape> {
    let Some(list_first) = list_start(toks, at) else {
        return Ok(None);
    };
    let close = closing(toks, open).ok_or(Shape::Unplaced)?;
    if close == open + 1 {
        return Ok(None);
    }
    for element in elements(toks, open + 1, close)? {
        let Some(((first, last), position)) = position_in(toks, element)? else {
            continue;
        };
        let text = item_source(sql, toks, list_first, position, scope)?;
        let start = toks.get(first).ok_or(Shape::Unplaced)?.start;
        let end = toks.get(last).ok_or(Shape::Unplaced)?.end;
        return Ok(Some(Edit {
            range: start..end,
            text,
            substituted: true,
        }));
    }
    Ok(None)
}

fn next_edit(sql: &str, toks: &[Tok], scope: Scope<'_>) -> Result<Option<Edit>, Shape> {
    let mut last = None;
    let mut inside = None;
    for at in 0..toks.len() {
        if let Some(kind) = modifier_kind(toks, at) {
            last = Some(edit_at(sql, toks, at, kind, scope)?);
        } else if starts_sets(toks, at) && listed_sets(toks, at) {
            return hive_sets::edit(sql, toks, at, scope.dialect).map(Some);
        } else if inside.is_none()
            && let Some(open) = construct_open(toks, at)
        {
            inside = position_edit(sql, toks, at, open, scope)?;
        }
    }
    Ok(last.or(inside))
}

fn listed_sets(toks: &[Tok], at: usize) -> bool {
    let Some(previous) = at.checked_sub(1) else {
        return false;
    };
    let after_by =
        is(toks, previous, Keyword::BY) && previous > 0 && is(toks, previous - 1, Keyword::GROUP);
    if after_by || matches!(token_at(toks, previous), Some(Token::Comma | Token::LParen)) {
        return false;
    }
    list_start(toks, at).is_some()
}

mod hive_sets;

#[cfg(test)]
mod tests;
