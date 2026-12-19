use std::ops::{ControlFlow, Range};

use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::sql::parser::{CopyToSource, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, JoinOperator, Query, Select, SelectItem, SetExpr, Statement, TableFactor,
    Visit, VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::{Dialect, dialect_from_str};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, Tokenizer};

pub(crate) const CARD: &str = "IN-LIST-SCALAR-SUBQUERY-ROWS-1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    Correlated,
    Unnamed,
    OuterJoin,
    Fragment,
    Merge,
    AnsiOff,
    Unplaced,
}

impl Refusal {
    pub(crate) fn error(self) -> DataFusionError {
        if self == Self::Merge {
            return DataFusionError::Plan(format!(
                "[UNSUPPORTED_MERGE_CONDITION.SUBQUERY] MERGE operation contains unsupported \
                 condition. Subqueries are not allowed: a MERGE condition or action holds \
                 `e IN ((SELECT ...))`, which Spark reads as a scalar subquery. RePark refuses it \
                 before any write ({CARD})"
            ));
        }
        let reason = match self {
            Self::Correlated => {
                "its subquery reads a column of an outer query, so Spark reads it as a correlated \
                 scalar subquery, which RePark does not plan with Spark's answer"
            }
            Self::Unnamed => {
                "it sits in a select item without an alias, and RePark cannot give that column \
                 Spark's name; add an alias"
            }
            Self::OuterJoin => {
                "it sits in the condition of an outer join, where RePark cannot plan a scalar \
                 subquery"
            }
            Self::Fragment => {
                "it sits in a DataFrame expression (F.expr, selectExpr, withColumn and the like), \
                 whose column RePark cannot give Spark's name"
            }
            Self::AnsiOff => {
                "the session sets spark.sql.ansi.enabled to false, where Spark types the list by \
                 its own rule (a string side and a side of another type meet as strings), which \
                 RePark does not plan with Spark's answer; set spark.sql.ansi.enabled to true"
            }
            Self::Unplaced | Self::Merge => {
                "RePark could not rewrite this text to the scalar subquery Spark reads in it"
            }
        };
        DataFusionError::Plan(format!(
            "[{CARD}] `e IN ((SELECT ...))` is refused: Spark reads a list whose only element is a \
             parenthesised query as a scalar subquery, and {reason}. The statement is refused \
             before it is planned or writes anything"
        ))
    }
}

fn scalar_element(subquery: &Query) -> Option<&Query> {
    let SetExpr::Query(inner) = subquery.body.as_ref() else {
        return None;
    };
    (subquery.to_string() == format!("({inner})")).then_some(inner.as_ref())
}

fn scalar_operand(element: &Query) -> Expr {
    let mut depth = 0usize;
    let mut query = element;
    while let Some(inner) = scalar_element(query) {
        depth += 1;
        query = inner;
    }
    let mut operand = Expr::Subquery(Box::new(query.clone()));
    for _ in 0..depth {
        operand = Expr::Nested(Box::new(operand));
    }
    operand
}

fn table_provides(factor: &TableFactor, out: &mut Vec<Vec<String>>) {
    match factor {
        TableFactor::Table {
            alias: Some(alias), ..
        }
        | TableFactor::Derived {
            alias: Some(alias), ..
        }
        | TableFactor::Function {
            alias: Some(alias), ..
        }
        | TableFactor::UNNEST {
            alias: Some(alias), ..
        } => out.push(vec![alias.name.value.to_ascii_lowercase()]),
        TableFactor::Table {
            name, alias: None, ..
        } => {
            let parts: Vec<String> = name
                .0
                .iter()
                .filter_map(|part| part.as_ident())
                .map(|ident| ident.value.to_ascii_lowercase())
                .collect();
            for start in 0..parts.len() {
                out.push(parts.iter().skip(start).cloned().collect());
            }
        }
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            if let Some(alias) = alias {
                out.push(vec![alias.name.value.to_ascii_lowercase()]);
            }
            table_provides(&table_with_joins.relation, out);
            for join in &table_with_joins.joins {
                table_provides(&join.relation, out);
            }
        }
        _ => {}
    }
}

fn body_provides(body: &SetExpr, out: &mut Vec<Vec<String>>) {
    match body {
        SetExpr::Select(select) => {
            for from in &select.from {
                table_provides(&from.relation, out);
                for join in &from.joins {
                    table_provides(&join.relation, out);
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            body_provides(left, out);
            body_provides(right, out);
        }
        _ => {}
    }
}

#[derive(Default)]
struct Outer {
    provided: Vec<Vec<Vec<String>>>,
    bare: Vec<bool>,
}

impl Outer {
    fn local(&self, parts: &[String]) -> bool {
        (1..parts.len()).any(|len| {
            self.provided
                .iter()
                .flatten()
                .any(|qualifier| qualifier.as_slice() == parts.get(..len).unwrap_or_default())
        })
    }
}

impl Visitor for Outer {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        let mut provided = Vec::new();
        body_provides(&query.body, &mut provided);
        self.provided.push(provided);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.provided.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        self.bare.push(select.from.is_empty());
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _select: &Select) -> ControlFlow<()> {
        self.bare.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(_) if self.bare.last() == Some(&true) => ControlFlow::Break(()),
            Expr::CompoundIdentifier(idents) => {
                let parts: Vec<String> = idents
                    .iter()
                    .map(|ident| ident.value.to_ascii_lowercase())
                    .collect();
                if self.bare.last() == Some(&true) || !self.local(&parts) {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            }
            _ => ControlFlow::Continue(()),
        }
    }
}

fn correlated(query: &Query) -> bool {
    query.visit(&mut Outer::default()).is_break()
}

struct Shaped;

impl Visitor for Shaped {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        match expr {
            Expr::InSubquery { subquery, .. } if scalar_element(subquery).is_some() => {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        }
    }
}

fn shaped<V: Visit>(node: &V) -> bool {
    node.visit(&mut Shaped).is_break()
}

struct Placement {
    depth: usize,
    positional: bool,
}

impl Visitor for Placement {
    type Break = Refusal;

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Refusal> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Refusal> {
        self.depth = self.depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Refusal> {
        let outer = select.from.iter().flat_map(|from| &from.joins).any(|join| {
            !matches!(
                join.join_operator,
                JoinOperator::Join(_) | JoinOperator::Inner(_)
            ) && shaped(&join.join_operator)
        });
        if outer {
            return ControlFlow::Break(Refusal::OuterJoin);
        }
        if self.positional && self.depth == 1 {
            return ControlFlow::Continue(());
        }
        let unnamed = select
            .projection
            .iter()
            .any(|item| matches!(item, SelectItem::UnnamedExpr(expr) if shaped(expr)));
        if unnamed {
            ControlFlow::Break(Refusal::Unnamed)
        } else {
            ControlFlow::Continue(())
        }
    }
}

struct Rewrite {
    ansi: bool,
}

impl VisitorMut for Rewrite {
    type Break = Refusal;

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Refusal> {
        let Expr::InSubquery {
            expr: left,
            subquery,
            negated,
        } = expr
        else {
            return ControlFlow::Continue(());
        };
        let Some(element) = scalar_element(subquery) else {
            return ControlFlow::Continue(());
        };
        if correlated(element) {
            return ControlFlow::Break(Refusal::Correlated);
        }
        if !self.ansi {
            return ControlFlow::Break(Refusal::AnsiOff);
        }
        let op = if *negated {
            BinaryOperator::NotEq
        } else {
            BinaryOperator::Eq
        };
        let rewritten = Expr::BinaryOp {
            left: left.clone(),
            op,
            right: Box::new(scalar_operand(element)),
        };
        *expr = rewritten;
        ControlFlow::Continue(())
    }
}

fn rewrite_node<V: Visit + VisitMut>(
    node: &mut V,
    positional: bool,
    ansi: bool,
) -> Result<(), Refusal> {
    let mut placement = Placement {
        depth: 0,
        positional,
    };
    if let ControlFlow::Break(refusal) = Visit::visit(&*node, &mut placement) {
        return Err(refusal);
    }
    match VisitMut::visit(node, &mut Rewrite { ansi }) {
        ControlFlow::Break(refusal) => Err(refusal),
        ControlFlow::Continue(()) => Ok(()),
    }
}

pub(crate) fn ansi(state: &SessionState) -> bool {
    crate::spark_nullable::partition_pruning_ansi_from_options(state.config_options())
}

pub(crate) fn rewrite_statement(statement: &mut Statement, ansi: bool) -> Result<(), Refusal> {
    if let Statement::Merge(merge) = &*statement
        && (shaped(merge.on.as_ref()) || merge.clauses.iter().any(shaped))
    {
        return Err(Refusal::Merge);
    }
    let positional = matches!(statement, Statement::Insert(_));
    rewrite_node(statement, positional, ansi)
}

pub(crate) fn rewrite_expr(expr: &mut Expr, ansi: bool) -> Option<DataFusionError> {
    rewrite_node(expr, false, ansi).err().map(Refusal::error)
}

pub(crate) fn refuse_fragment(statement: &DfStatement) -> Option<DataFusionError> {
    match statement {
        DfStatement::Statement(inner) if shaped(inner.as_ref()) => Some(Refusal::Fragment.error()),
        _ => None,
    }
}

pub(crate) fn rewrite_parsed(statement: &mut DfStatement, ansi: bool) -> Option<DataFusionError> {
    let mut current = statement;
    loop {
        match current {
            DfStatement::Statement(inner) => {
                return rewrite_statement(inner, ansi).err().map(Refusal::error);
            }
            DfStatement::Explain(explain) => current = explain.statement.as_mut(),
            DfStatement::CopyTo(copy) => {
                let CopyToSource::Query(query) = &mut copy.source else {
                    return None;
                };
                return rewrite_node(query.as_mut(), false, ansi)
                    .err()
                    .map(Refusal::error);
            }
            DfStatement::CreateExternalTable(_) | DfStatement::Reset(_) => return None,
        }
    }
}

pub(crate) fn rewrite_session_sql(
    state: &SessionState,
    sql: &str,
) -> Option<Result<String, DataFusionError>> {
    let dialect = dialect_from_str(state.config_options().sql_parser.dialect)?;
    rewrite_sql(sql, dialect.as_ref(), ansi(state))
}

pub(crate) fn rewrite_sql(
    sql: &str,
    dialect: &dyn Dialect,
    ansi: bool,
) -> Option<Result<String, DataFusionError>> {
    if !mentions(sql) {
        return None;
    }
    let toks = significant(sql, dialect)?;
    let opens: Vec<usize> = (0..toks.len())
        .filter(|&at| opens_list(&toks, at))
        .collect();
    if opens.is_empty() {
        return None;
    }
    match edit(sql, &toks, &opens, dialect, ansi) {
        Ok(None) => None,
        Ok(Some(text)) => Some(Ok(text)),
        Err(refusal) => Some(Err(refusal.error())),
    }
}

fn mentions(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    bytes
        .windows(2)
        .any(|pair| pair.eq_ignore_ascii_case(b"in"))
        && sql.match_indices('(').nth(1).is_some()
}

struct Tok {
    token: Token,
    start: usize,
    end: usize,
}

fn significant(sql: &str, dialect: &dyn Dialect) -> Option<Vec<Tok>> {
    let spanned = Tokenizer::new(dialect, sql)
        .with_unescape(false)
        .tokenize_with_location()
        .ok()?;
    let lines: Vec<usize> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(at, _)| at + 1))
        .collect();
    let mut toks = Vec::with_capacity(spanned.len());
    for item in spanned {
        if matches!(item.token, Token::Whitespace(_) | Token::EOF) {
            continue;
        }
        let start = offset(sql, &lines, item.span.start)?;
        let end = offset(sql, &lines, item.span.end)?;
        toks.push(Tok {
            token: item.token,
            start,
            end,
        });
    }
    Some(toks)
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

fn keyword_at(toks: &[Tok], at: usize, keyword: Keyword) -> bool {
    matches!(
        toks.get(at).map(|tok| &tok.token),
        Some(Token::Word(word)) if word.keyword == keyword && word.quote_style.is_none()
    )
}

fn token_is(toks: &[Tok], at: usize, token: &Token) -> bool {
    toks.get(at).is_some_and(|tok| tok.token == *token)
}

fn opens_list(toks: &[Tok], at: usize) -> bool {
    keyword_at(toks, at, Keyword::IN)
        && token_is(toks, at + 1, &Token::LParen)
        && token_is(toks, at + 2, &Token::LParen)
}

struct Candidate {
    head: Range<usize>,
    close: Range<usize>,
    element: Range<usize>,
    negated: bool,
}

fn closing(toks: &[Tok], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (at, tok) in toks.iter().enumerate().skip(open) {
        match tok.token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(at);
                }
            }
            _ => {}
        }
    }
    None
}

fn starts_query(toks: &[Tok], open: usize) -> bool {
    let first = toks
        .iter()
        .skip(open)
        .position(|tok| tok.token != Token::LParen)
        .map(|skipped| open + skipped);
    first.is_some_and(|at| {
        [
            Keyword::SELECT,
            Keyword::WITH,
            Keyword::VALUES,
            Keyword::TABLE,
            Keyword::FROM,
        ]
        .into_iter()
        .any(|keyword| keyword_at(toks, at, keyword))
    })
}

fn candidate(toks: &[Tok], at: usize) -> Option<Candidate> {
    let element_open = at + 2;
    if !starts_query(toks, element_open) {
        return None;
    }
    let element_close = closing(toks, element_open)?;
    let list_close = toks.get(element_close + 1)?;
    if list_close.token != Token::RParen {
        return None;
    }
    let before = at
        .checked_sub(1)
        .filter(|&before| keyword_at(toks, before, Keyword::NOT));
    let negated = before.is_some();
    let head_start = toks.get(before.unwrap_or(at))?.start;
    Some(Candidate {
        head: head_start..toks.get(at + 1)?.end,
        close: list_close.start..list_close.end,
        element: toks.get(element_open)?.start..toks.get(element_close)?.end,
        negated,
    })
}

fn edited(sql: &str, candidates: &[Candidate]) -> String {
    let mut edits: Vec<(Range<usize>, &str)> = Vec::with_capacity(candidates.len() * 2);
    for candidate in candidates {
        let op = if candidate.negated { "<> " } else { "= " };
        edits.push((candidate.head.clone(), op));
        edits.push((candidate.close.clone(), ""));
    }
    edits.sort_by_key(|(range, _)| std::cmp::Reverse(range.start));
    let mut text = sql.to_string();
    for (range, replacement) in edits {
        text.replace_range(range, replacement);
    }
    text
}

fn edit(
    sql: &str,
    toks: &[Tok],
    opens: &[usize],
    dialect: &dyn Dialect,
    ansi: bool,
) -> Result<Option<String>, Refusal> {
    let candidates: Vec<Candidate> = opens.iter().filter_map(|&at| candidate(toks, at)).collect();
    let Ok(mut expected) = Parser::parse_sql(dialect, sql) else {
        return unverified(sql, toks, &candidates, dialect, ansi);
    };
    for statement in &mut expected {
        rewrite_statement(statement, ansi)?;
    }
    let text = edited(sql, &candidates);
    let found = Parser::parse_sql(dialect, &text).map_err(|_| Refusal::Unplaced)?;
    if expected != found {
        return Err(Refusal::Unplaced);
    }
    Ok((!candidates.is_empty()).then_some(text))
}

fn merge_condition_start(toks: &[Tok]) -> Option<usize> {
    if !keyword_at(toks, 0, Keyword::MERGE) {
        return None;
    }
    let mut depth = 0usize;
    for (at, tok) in toks.iter().enumerate() {
        match tok.token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            _ if depth == 0 && keyword_at(toks, at, Keyword::ON) => return Some(tok.start),
            _ => {}
        }
    }
    Some(0)
}

fn unverified(
    sql: &str,
    toks: &[Tok],
    candidates: &[Candidate],
    dialect: &dyn Dialect,
    ansi: bool,
) -> Result<Option<String>, Refusal> {
    if candidates.is_empty() {
        return Ok(None);
    }
    if let Some(start) = merge_condition_start(toks)
        && candidates
            .iter()
            .any(|candidate| candidate.head.start >= start)
    {
        return Err(Refusal::Merge);
    }
    for candidate in candidates {
        let fragment = sql
            .get(candidate.element.clone())
            .ok_or(Refusal::Unplaced)?;
        let query = Parser::new(dialect)
            .try_with_sql(fragment)
            .and_then(|mut parser| parser.parse_query())
            .map_err(|_| Refusal::Unplaced)?;
        if correlated(&query) {
            return Err(Refusal::Correlated);
        }
    }
    if !ansi {
        return Err(Refusal::AnsiOff);
    }
    Ok(Some(edited(sql, candidates)))
}

#[cfg(test)]
mod tests;
