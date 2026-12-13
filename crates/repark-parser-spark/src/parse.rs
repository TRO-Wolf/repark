use std::sync::Arc;

use repark_error::{Condition, Error, Position, QueryContext, Span};
use repark_plan_spec::{Expr, Origin, Relation, Statement, WrittenField, WrittenType};

use crate::keyword::Keyword;
use crate::lexer::tokenize;
use crate::options::ParseOptions;
use crate::token::{Token, TokenKind};

mod call;
mod change;
mod command;
mod datatype;
mod datetime;
mod expression;
mod interval;
mod lambda;
mod literal;
mod name;
mod pipe;
mod postfix;
mod query;
mod refuse;
mod relation;
mod select;
mod settle;
mod special;
mod syntax;
mod window;
mod zoned;

pub use refuse::OUTSIDE_GRAMMAR;

pub(crate) type Node = Box<Expr>;

pub const DEPTH_LIMIT: usize = 1900;

pub(crate) struct Parser<'a> {
    text: &'a str,
    tokens: Vec<Token>,
    at: usize,
    depth: usize,
    options: ParseOptions,
    positional: u32,
    deferred: Option<Error>,
    operator_words_are_columns: bool,
    call_name: (usize, usize),
    query_depth: usize,
    inheriting: Vec<(usize, usize)>,
    inheriting_values: Vec<(usize, usize)>,
    closes: Vec<usize>,
    column_watch: usize,
    columns_seen: usize,
    pipes: usize,
    named_depth: usize,
    speculating: bool,
    clock_reads: i64,
    type_entry: datatype::TypeEntry,
    last_type: Option<(usize, datatype::TypeEnd)>,
    dashed: Option<datatype::Dashed>,
    struct_depth: usize,
    type_levels: usize,
    deepest_type: usize,
    expected: Option<syntax::Expected>,
    name_ends_at_dot: bool,
    reached: usize,
    deepest: usize,
}

pub struct Measured {
    pub statement: Statement,
    pub depth: usize,
}

pub fn parse_expression(text: &str, options: &ParseOptions) -> Result<Expr, Error> {
    retrying(text, options, single_expression)
}

fn single_expression(parser: &mut Parser<'_>) -> Result<Expr, Error> {
    parser.single_expression()
}

pub fn parse_statement(text: &str, options: &ParseOptions) -> Result<Statement, Error> {
    retrying(text, options, query::statement)
}

pub fn parse_measured(text: &str, options: &ParseOptions) -> Result<Measured, Error> {
    retrying(text, options, |parser| {
        query::statement(parser).map(|statement| Measured {
            statement,
            depth: parser.deepest,
        })
    })
}

pub fn parse_query(text: &str, options: &ParseOptions) -> Result<Relation, Error> {
    retrying(text, options, query::whole_query)
}

fn retrying<T>(
    text: &str,
    options: &ParseOptions,
    body: impl Fn(&mut Parser<'_>) -> Result<T, Error>,
) -> Result<T, Error> {
    let first = Parser::attempt(text, options, &body, None);
    let result = match first.result {
        Err(error) if error.condition() == Condition::ParseSyntaxError => {
            match Parser::run(text, options, |parser| {
                parser.operator_words_are_columns = true;
                body(parser)
            }) {
                Ok(parsed) => return Ok(parsed),
                Err(_) => syntax::recovered(
                    syntax::Attempt {
                        result: Err(error),
                        ..first
                    },
                    |expected| Parser::attempt(text, options, &body, Some(expected)),
                ),
            }
        }
        other => other,
    };
    result.map_err(|error| syntax::with_command(error, text))
}

pub fn parse_data_type(text: &str, options: &ParseOptions) -> Result<WrittenType, Error> {
    Parser::run(text, options, |parser| {
        parser.type_entry = datatype::TypeEntry::Reading;
        let parsed = parser.data_type()?;
        parser.finish()?;
        Ok(parsed)
    })
    .map_err(syntax::positioned)
}

pub fn parse_table_schema(text: &str, options: &ParseOptions) -> Result<Vec<WrittenField>, Error> {
    Parser::run(text, options, |parser| {
        parser.type_entry = datatype::TypeEntry::Reading;
        let fields = parser.column_list()?;
        parser.finish()?;
        Ok(fields)
    })
    .map_err(syntax::positioned)
}

pub fn parse_ddl(text: &str, options: &ParseOptions) -> Result<WrittenType, Error> {
    let first = match parse_data_type(text, options) {
        Ok(written) => return Ok(written),
        Err(error) => error,
    };
    match parse_table_schema(text, options) {
        Ok(fields) => WrittenType::structure(fields),
        Err(_) if first.condition() != Condition::InternalError => Err(first),
        Err(_) => Err(refuse::schema_parse_error(text, &first)),
    }
}

pub fn parse_multipart_identifier(
    text: &str,
    options: &ParseOptions,
) -> Result<Vec<String>, Error> {
    Parser::run(text, options, |parser| {
        let parts = parser.multipart_identifier()?;
        parser.finish()?;
        Ok(parts)
    })
}

pub fn parse_table_identifier(text: &str, options: &ParseOptions) -> Result<Vec<String>, Error> {
    Parser::run(text, options, |parser| {
        let parts = parser.two_part_identifier()?;
        parser.finish()?;
        Ok(parts)
    })
}

pub fn parse_function_identifier(text: &str, options: &ParseOptions) -> Result<Vec<String>, Error> {
    parse_table_identifier(text, options)
}

impl<'a> Parser<'a> {
    fn run<T>(
        text: &'a str,
        options: &ParseOptions,
        body: impl FnOnce(&mut Parser<'a>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        Parser::attempt(text, options, body, None)
            .result
            .map_err(|error| syntax::with_command(error, text))
    }

    fn attempt<T>(
        text: &'a str,
        options: &ParseOptions,
        body: impl FnOnce(&mut Parser<'a>) -> Result<T, Error>,
        inserted: Option<syntax::Expected>,
    ) -> syntax::Attempt<T> {
        let lexed = tokenize(text);
        let mut tokens: Vec<Token> = lexed.visible().copied().collect();
        if let Some(expected) = inserted
            && let Some(at) = tokens.get(expected.index).copied()
        {
            tokens.insert(
                expected.index,
                Token {
                    kind: expected.kind,
                    byte_end: at.byte_start,
                    ..at
                },
            );
        }
        let mut parser = Parser {
            text,
            tokens,
            at: 0,
            depth: 0,
            options: options.clone(),
            positional: 0,
            deferred: None,
            operator_words_are_columns: false,
            call_name: (0, 0),
            query_depth: 0,
            inheriting: Vec::new(),
            inheriting_values: Vec::new(),
            closes: Vec::new(),
            column_watch: usize::MAX,
            columns_seen: 0,
            pipes: 0,
            named_depth: 0,
            speculating: false,
            clock_reads: 0,
            type_entry: datatype::TypeEntry::Off,
            last_type: None,
            dashed: None,
            struct_depth: 0,
            type_levels: 0,
            deepest_type: 0,
            expected: None,
            name_ends_at_dot: false,
            reached: 0,
            deepest: 0,
        };
        parser.closes = closes(&parser.tokens);
        let result = if parser.tokens.len() <= 1 && lexed.unclosed_comment().is_none() {
            let end = parser.token();
            Err(parser.empty_or_syntax(end))
        } else {
            let outcome = body(&mut parser);
            parser.settle(outcome, &lexed)
        };
        let result = result.map_err(|error| parser.too_complex(error));
        let failed = match &result {
            Err(error) => parser.failed_index(error),
            Ok(_) => usize::MAX,
        };
        syntax::Attempt {
            result,
            expected: parser.expected,
            failed,
            next: parser.kind_at_index(failed.saturating_add(1)),
            reached: parser.reached,
        }
    }

    fn settle<T>(
        &mut self,
        result: Result<T, Error>,
        lexed: &crate::lexer::Lexed,
    ) -> Result<T, Error> {
        let parser = self;
        let text = parser.text;
        let end = parser.token_at(parser.tokens.len().saturating_sub(1));
        let empty = parser.error_at(end, Condition::ParseEmptyStatement, &[]);
        let peeked = parser.type_entry == datatype::TypeEntry::Peeked;
        if let Some(dashed) = parser.dashed.take() {
            let wins = match &result {
                Ok(_) => true,
                Err(error) => {
                    error.condition() == Condition::ParseSyntaxError
                        && dashed.wins(parser.failed_index(error))
                }
            };
            if wins {
                return Err(dashed.error);
            }
        }
        match (result, lexed.unclosed_comment(), parser.deferred.take()) {
            (Ok(_), Some(error), _) => Err(error.clone()),
            (Ok(_), None, Some(error)) => Err(error),
            (Err(error), Some(unclosed), _) if failed_at(&error, end) || peeked => {
                Err(unclosed.clone())
            }
            (Err(error), _, _)
                if error.condition() == Condition::ParseSyntaxError
                    && self::datetime::java_trim(text).is_empty() =>
            {
                Err(empty)
            }
            (result, _, _) => result,
        }
    }

    fn too_complex(&self, error: Error) -> Error {
        if error.condition() != Condition::FailedToParseTooComplex || error.context().is_some() {
            return error;
        }
        let first = self.token_at(0);
        let last = self.text.chars().count().saturating_sub(1);
        error.with_context(self.fragment(Span {
            start: first.span.start,
            stop: last.max(first.span.start),
            line: first.span.line,
            column: first.span.column,
        }))
    }

    fn kind_at_index(&self, index: usize) -> TokenKind {
        self.tokens
            .get(index)
            .map_or(TokenKind::End, |token| token.kind)
    }

    fn failed_index(&self, error: &Error) -> usize {
        let Some(QueryContext::Position(position)) = error.context() else {
            return usize::MAX;
        };
        self.tokens
            .iter()
            .position(|token| {
                token.span.line == position.line && token.span.column == position.column
            })
            .unwrap_or(usize::MAX)
    }

    fn empty_or_syntax(&self, end: Token) -> Error {
        if self::datetime::java_trim(self.text).is_empty() {
            self.error_at(end, Condition::ParseEmptyStatement, &[])
        } else {
            self.syntax_error_at(end)
        }
    }

    pub(crate) fn matching(&self, ahead: usize) -> usize {
        let index = self.at + ahead;
        self.closes
            .get(index)
            .map_or(ahead, |close| close.saturating_sub(self.at))
    }

    pub(crate) fn defer(&mut self, error: Error) {
        if self.deferred.is_none() {
            self.deferred = Some(error);
        }
    }

    fn single_expression(&mut self) -> Result<Expr, Error> {
        let expr = self.named_expression()?;
        self.finish()?;
        Ok(*expr)
    }

    pub(crate) fn operator_words_are_columns(&self) -> bool {
        self.operator_words_are_columns
    }

    fn finish(&mut self) -> Result<(), Error> {
        if self.kind() == TokenKind::End {
            return Ok(());
        }
        let token = self.token();
        if self.kind_at(1) != TokenKind::End {
            return Err(self.syntax_error());
        }
        if let Some((at, end)) = self.last_type
            && at == self.at
            && datatype::peeks_past(end, token.kind, self.text_of(token))
        {
            self.peek_end();
        }
        let shown = format!("'{}'", self.text_of(token));
        let hint = format!(": extra input {shown}");
        Err(self.error_at(
            token,
            Condition::ParseSyntaxError,
            &[("error", shown), ("hint", hint)],
        ))
    }

    pub(crate) fn kind(&self) -> TokenKind {
        self.kind_at(0)
    }

    pub(crate) fn kind_at(&self, ahead: usize) -> TokenKind {
        self.tokens
            .get(self.at + ahead)
            .or_else(|| self.tokens.last())
            .map_or(TokenKind::End, |token| token.kind)
    }

    pub(crate) fn token(&self) -> Token {
        self.token_at(self.at)
    }

    pub(crate) fn token_at(&self, index: usize) -> Token {
        self.tokens
            .get(index)
            .or_else(|| self.tokens.last())
            .copied()
            .unwrap_or(Token {
                kind: TokenKind::End,
                span: Span {
                    start: 0,
                    stop: 0,
                    line: 1,
                    column: 0,
                },
                byte_start: 0,
                byte_end: 0,
            })
    }

    pub(crate) fn text_of(&self, token: Token) -> &'a str {
        token.text(self.text)
    }

    pub(crate) fn is(&self, keyword: Keyword) -> bool {
        self.kind() == TokenKind::Keyword(keyword)
    }

    pub(crate) fn is_at(&self, ahead: usize, keyword: Keyword) -> bool {
        self.kind_at(ahead) == TokenKind::Keyword(keyword)
    }

    pub(crate) fn bump(&mut self) -> Token {
        let token = self.token();
        if self.at < self.tokens.len().saturating_sub(1) {
            self.at += 1;
            self.reached = self.reached.max(self.at);
        }
        token
    }

    pub(crate) fn eat(&mut self, kind: TokenKind) -> bool {
        if self.kind() == kind {
            self.bump();
            true
        } else {
            false
        }
    }

    pub(crate) fn eat_keyword(&mut self, keyword: Keyword) -> bool {
        self.eat(TokenKind::Keyword(keyword))
    }

    pub(crate) fn expect(&mut self, kind: TokenKind) -> Result<Token, Error> {
        if self.kind() == kind {
            Ok(self.bump())
        } else {
            Err(self.syntax_error())
        }
    }

    pub(crate) fn require(&mut self, kind: TokenKind) -> Result<Token, Error> {
        if self.kind() == kind {
            Ok(self.bump())
        } else {
            self.expected = Some(syntax::Expected {
                index: self.at,
                kind,
            });
            Err(self.syntax_error())
        }
    }

    pub(crate) fn block_sync(&self, starts: &[TokenKind]) -> Error {
        let error = self.syntax_error();
        if self.kind() != TokenKind::End && starts.contains(&self.kind_at(1)) {
            syntax::extra_input(&error)
        } else {
            error
        }
    }

    pub(crate) fn close_list(
        &mut self,
        items: usize,
        kind: TokenKind,
        also: &[TokenKind],
    ) -> Result<Token, Error> {
        if self.kind() == kind {
            return Ok(self.bump());
        }
        let error = self.syntax_error();
        let next = self.kind_at(1);
        if items > 1
            || (self.kind() != TokenKind::End
                && (next == kind || next == TokenKind::Comma || also.contains(&next)))
        {
            Err(syntax::extra_input(&error))
        } else {
            Err(error)
        }
    }

    pub(crate) fn require_keyword(&mut self, keyword: Keyword) -> Result<Token, Error> {
        self.require(TokenKind::Keyword(keyword))
    }

    pub(crate) fn expect_keyword(&mut self, keyword: Keyword) -> Result<Token, Error> {
        self.expect(TokenKind::Keyword(keyword))
    }

    pub(crate) fn span_from(&self, start: usize) -> Span {
        let first = self.token_at(start);
        let last = self.token_at(self.at.saturating_sub(1).max(start));
        Span {
            start: first.span.start,
            stop: last.span.stop.max(first.span.start),
            line: first.span.line,
            column: first.span.column,
        }
    }

    pub(crate) fn origin_range(&self, first: usize, after: usize) -> Origin {
        let start = self.token_at(first);
        let last = self.token_at(after.saturating_sub(1).max(first));
        Origin::Text(Span {
            start: start.span.start,
            stop: last.span.stop.max(start.span.start),
            line: start.span.line,
            column: start.span.column,
        })
    }

    pub(crate) fn origin_from(&self, start: usize) -> Origin {
        Origin::Text(self.span_from(start))
    }

    pub(crate) fn source_from(&self, start: usize) -> &'a str {
        let first = self.token_at(start);
        let last = self.token_at(self.at.saturating_sub(1).max(start));
        self.text
            .get(first.byte_start..last.byte_end.max(first.byte_start))
            .unwrap_or_default()
    }

    pub(crate) fn enter(&mut self, weight: usize) -> bool {
        self.depth += weight;
        self.deepest = self.deepest.max(self.depth);
        self.depth <= DEPTH_LIMIT
    }

    pub(crate) fn leave(&mut self, weight: usize) {
        self.depth = self.depth.saturating_sub(weight);
    }

    pub(crate) fn options(&self) -> &ParseOptions {
        &self.options
    }

    pub(crate) fn context_at(&self, token: Token) -> QueryContext {
        QueryContext::Position(Position {
            text: Arc::from(self.text),
            line: token.span.line,
            column: token.span.column,
        })
    }

    pub(crate) fn error_at(
        &self,
        token: Token,
        condition: Condition,
        parameters: &[(&str, String)],
    ) -> Error {
        match Error::new(condition, parameters.iter().map(|(k, v)| (*k, v.clone()))) {
            Ok(error) => error.with_context(self.context_at(token)),
            Err(problem) => Error::from(problem),
        }
    }

    pub(crate) fn error_from(
        &self,
        start: usize,
        condition: Condition,
        parameters: &[(&str, String)],
    ) -> Error {
        self.error_at(self.token_at(start), condition, parameters)
    }

    pub(crate) fn syntax_error(&self) -> Error {
        self.syntax_error_at(self.token())
    }

    pub(crate) fn cannot_be_name(&self, token: Token) -> bool {
        let TokenKind::Keyword(word) = token.kind else {
            return false;
        };
        let reservation = word.reservation();
        if self.options.words.reserved_keywords {
            reservation.reserved_under_ansi && !reservation.strict_non_reserved
        } else {
            reservation.strict_non_reserved && !reservation.reserved_under_ansi
        }
    }

    pub(crate) fn leftover(&self) -> Error {
        let mut at = self.at;
        while self.kind_at_index(at) == TokenKind::Semicolon {
            at += 1;
        }
        let token = self.token_at(at);
        let error = self.syntax_error_at(token);
        let next = self.kind_at_index(at + 1);
        let predicated = self.cannot_be_name(token);
        if token.kind != TokenKind::End
            && (at > self.at
                || ((next == TokenKind::Semicolon || next == TokenKind::End) && !predicated))
        {
            syntax::extra_input(&error)
        } else {
            error
        }
    }

    pub(crate) fn syntax_error_at(&self, token: Token) -> Error {
        let shown = if token.kind == TokenKind::End {
            "end of input".to_string()
        } else {
            format!("'{}'", self.text_of(token))
        };
        self.error_at(
            token,
            Condition::ParseSyntaxError,
            &[("error", shown), ("hint", String::new())],
        )
    }
}

fn failed_at(error: &Error, end: Token) -> bool {
    error.condition() == Condition::ParseSyntaxError
        && matches!(
            error.context(),
            Some(QueryContext::Position(position))
                if position.line == end.span.line && position.column == end.span.column
        )
}

fn closes(tokens: &[Token]) -> Vec<usize> {
    let last = tokens.len().saturating_sub(1);
    let mut found = vec![last; tokens.len()];
    let mut open = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        if token.kind == TokenKind::LeftParen {
            open.push(index);
        } else if token.kind == TokenKind::RightParen
            && let Some(start) = open.pop()
            && let Some(slot) = found.get_mut(start)
        {
            *slot = index;
        }
    }
    found
}

#[cfg(test)]
mod tests;
