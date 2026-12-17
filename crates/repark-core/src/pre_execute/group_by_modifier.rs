use std::ops::{ControlFlow, Range};

use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::sql::parser::{CopyToSource, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, GroupByWithModifier, Query, SetExpr, Statement, UnaryOperator, Value,
    VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::{Dialect, dialect_from_str};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, Tokenizer};

pub(crate) const REFUSAL_TAIL: &str = "RePark plans only one WITH ROLLUP or WITH CUBE over \
     plain grouping expressions, as GROUP BY ROLLUP (...) or CUBE (...), and refuses every other \
     GROUP BY modifier before anything is planned or written";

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
            Shape::Position => "GROUP BY with a position (an integer literal key) under a modifier",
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

struct Regroup;

impl VisitorMut for Regroup {
    type Break = Shape;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Shape> {
        regroup_body(query.body.as_mut())
    }
}

fn regroup_body(body: &mut SetExpr) -> ControlFlow<Shape> {
    match body {
        SetExpr::Select(select) => regroup_group_by(&mut select.group_by),
        SetExpr::SetOperation { left, right, .. } => {
            regroup_body(left)?;
            regroup_body(right)
        }
        _ => ControlFlow::Continue(()),
    }
}

fn regroup_group_by(group_by: &mut GroupByExpr) -> ControlFlow<Shape> {
    let (exprs, modifiers) = match group_by {
        GroupByExpr::All(modifiers) if modifiers.is_empty() => return ControlFlow::Continue(()),
        GroupByExpr::All(_) => return ControlFlow::Break(Shape::All),
        GroupByExpr::Expressions(exprs, modifiers) => (exprs, modifiers),
    };
    let kind = match modifiers.as_slice() {
        [] => return ControlFlow::Continue(()),
        [GroupByWithModifier::Rollup] => Kind::Rollup,
        [GroupByWithModifier::Cube] => Kind::Cube,
        [GroupByWithModifier::Totals] => return ControlFlow::Break(Shape::Totals),
        [GroupByWithModifier::GroupingSets(_)] => return ControlFlow::Break(Shape::ListedSets),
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
            other if is_position(other) => return ControlFlow::Break(Shape::Position),
            other => sets.push(vec![other.clone()]),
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

fn is_position(mut expr: &Expr) -> bool {
    loop {
        match expr {
            Expr::Nested(inner)
            | Expr::UnaryOp {
                op: UnaryOperator::Minus | UnaryOperator::Plus,
                expr: inner,
            } => expr = inner.as_ref(),
            Expr::Value(value) => {
                return matches!(&value.value, Value::Number(text, _) if is_digits(text));
            }
            _ => return false,
        }
    }
}

fn is_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

pub(crate) fn regroup_parsed(statement: &mut DfStatement) -> Option<DataFusionError> {
    let mut current = statement;
    loop {
        match current {
            DfStatement::Statement(inner) => {
                return regroup_statement(inner).err().map(Shape::refusal);
            }
            DfStatement::Explain(explain) => current = explain.statement.as_mut(),
            DfStatement::CopyTo(copy) => {
                let CopyToSource::Query(query) = &mut copy.source else {
                    return None;
                };
                return match query.visit(&mut Regroup) {
                    ControlFlow::Break(shape) => Some(shape.refusal()),
                    ControlFlow::Continue(()) => None,
                };
            }
            DfStatement::CreateExternalTable(_) | DfStatement::Reset(_) => return None,
        }
    }
}

pub(crate) fn regroup_statement(statement: &mut Statement) -> Result<(), Shape> {
    match statement.visit(&mut Regroup) {
        ControlFlow::Break(shape) => Err(shape),
        ControlFlow::Continue(()) => Ok(()),
    }
}

pub(crate) fn regroup_expr(expr: &mut Expr) -> Option<DataFusionError> {
    match expr.visit(&mut Regroup) {
        ControlFlow::Break(shape) => Some(shape.refusal()),
        ControlFlow::Continue(()) => None,
    }
}

pub(crate) fn regroup_session_sql(
    state: &SessionState,
    sql: &str,
) -> Option<Result<String, DataFusionError>> {
    let dialect = dialect_from_str(state.config_options().sql_parser.dialect)?;
    regroup_sql(sql, dialect.as_ref())
}

pub(crate) fn regroup_sql(
    sql: &str,
    dialect: &dyn Dialect,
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
    match rewrite(sql, dialect) {
        Ok(None) => None,
        Ok(Some(text)) => Some(Ok(text)),
        Err(shape) => Some(Err(shape.refusal())),
    }
}

fn rewrite(sql: &str, dialect: &dyn Dialect) -> Result<Option<String>, Shape> {
    let mut text: Option<String> = None;
    for _ in 0..=MAX_REWRITES {
        let current = text.as_deref().unwrap_or(sql);
        let Some(toks) = significant(current, dialect)? else {
            return if text.is_none() {
                Ok(None)
            } else {
                Err(Shape::Unplaced)
            };
        };
        match next_edit(current, &toks)? {
            None => {
                verify(sql, current, dialect)?;
                return Ok(text);
            }
            Some((range, replacement)) => {
                let mut next = current.to_string();
                next.replace_range(range, &replacement);
                text = Some(next);
            }
        }
    }
    Err(Shape::Unplaced)
}

fn verify(original: &str, rewritten: &str, dialect: &dyn Dialect) -> Result<(), Shape> {
    let Ok(mut expected) = Parser::parse_sql(dialect, original) else {
        return Ok(());
    };
    for statement in &mut expected {
        regroup_statement(statement)?;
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
    if is_position_span(toks, (first, last)) {
        return Err(Shape::Position);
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

fn is_position_span(toks: &[Tok], (mut first, mut last): (usize, usize)) -> bool {
    while last > first
        && matches!(token_at(toks, first), Some(Token::LParen))
        && matches!(token_at(toks, last), Some(Token::RParen))
    {
        first += 1;
        last -= 1;
    }
    while first < last && matches!(token_at(toks, first), Some(Token::Minus | Token::Plus)) {
        first += 1;
    }
    first == last
        && matches!(token_at(toks, first), Some(Token::Number(text, _)) if is_digits(text))
}

fn edit_at(
    sql: &str,
    toks: &[Tok],
    at: usize,
    modifier: Modifier,
) -> Result<(Range<usize>, String), Shape> {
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
    for element in &listed {
        check_element(toks, *element)?;
        let (from, to) = *element;
        let start = toks.get(from).ok_or(Shape::Unplaced)?.start;
        let end = toks.get(to).ok_or(Shape::Unplaced)?.end;
        parts.push(format!("({})", sql.get(start..end).ok_or(Shape::Unplaced)?));
    }
    let start = toks.get(first).ok_or(Shape::Unplaced)?.start;
    let end = toks.get(at + 1).ok_or(Shape::Unplaced)?.end;
    Ok((
        start..end,
        format!("{} ({})", kind.word(), parts.join(", ")),
    ))
}

fn next_edit(sql: &str, toks: &[Tok]) -> Result<Option<(Range<usize>, String)>, Shape> {
    let mut last = None;
    for at in 0..toks.len() {
        if let Some(kind) = modifier_kind(toks, at) {
            last = Some(edit_at(sql, toks, at, kind)?);
        } else if starts_sets(toks, at) && listed_sets(toks, at) {
            return Err(Shape::ListedSets);
        }
    }
    Ok(last)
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

#[cfg(test)]
mod tests;
