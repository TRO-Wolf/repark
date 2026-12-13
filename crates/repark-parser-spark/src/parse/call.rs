use repark_error::{Condition, Error};
use repark_plan_spec::{CallScope, Expr, ExprKind, Name, NullTreatment, Origin};
use repark_types::{DataType, Scalar};

use crate::keyword::Keyword;
use crate::parse::expression::{PRIMARY_WEIGHT, call, node};
use crate::parse::refuse;
use crate::parse::{Node, Parser};
use crate::token::TokenKind;

enum CalledName {
    Identifier(String),
    Parts(Vec<String>),
    Computed(Node),
}

struct Arguments {
    quantifier: Option<bool>,
    args: Vec<Node>,
}

const CALL_WEIGHT: usize = 1;

pub(crate) fn literal(origin: Origin, value: Scalar) -> Node {
    node(origin, ExprKind::Literal { value })
}

impl Parser<'_> {
    pub(crate) fn primary(&mut self) -> Result<Node, Error> {
        let start = self.at;
        let result = if self.enter(PRIMARY_WEIGHT) {
            let kind = self.kind();
            let head = if kind == TokenKind::LeftParen {
                self.parenthesized(start)
            } else {
                self.primary_other(start, kind)
            };
            match head {
                Ok(head) if self.postfix_follows() => self.postfix(start, head),
                other => other,
            }
        } else {
            Err(refuse::too_deep())
        };
        self.leave(PRIMARY_WEIGHT);
        result
    }

    pub(crate) fn primary_other(&mut self, start: usize, kind: TokenKind) -> Result<Node, Error> {
        if let TokenKind::Keyword(keyword) = kind
            && let Some(expr) = self.keyword_primary(start, keyword)?
        {
            return Ok(expr);
        }
        if let Some(expr) = self.deferring_constant(start)? {
            return Ok(expr);
        }
        if kind == TokenKind::Asterisk {
            self.bump();
            return self.star(start, Vec::new());
        }
        let named = [Keyword::Filter, Keyword::Left, Keyword::Right]
            .iter()
            .any(|keyword| self.is(*keyword))
            && self.kind_at(1) == TokenKind::LeftParen;
        if self.is_word_at(0) || named {
            return self.word_primary(start);
        }
        Err(self.syntax_error())
    }

    pub(crate) fn deferring_constant(&mut self, start: usize) -> Result<Option<Node>, Error> {
        match self.constant() {
            Err(error)
                if error.condition() != Condition::ParseSyntaxError
                    && error.condition() != Condition::FailedToParseTooComplex
                    && error.condition() != Condition::InternalError =>
            {
                self.defer(error);
                Ok(Some(literal(
                    self.origin_from(start),
                    Scalar::Null(DataType::Null),
                )))
            }
            other => other,
        }
    }

    pub(crate) fn star(&mut self, start: usize, qualifier: Vec<String>) -> Result<Node, Error> {
        let mut except = Vec::new();
        if self.is(Keyword::Except) && self.kind_at(1) == TokenKind::LeftParen {
            self.bump();
            self.bump();
            except.push(self.multipart_identifier()?);
            while self.eat(TokenKind::Comma) {
                except.push(self.multipart_identifier()?);
            }
            self.expect(TokenKind::RightParen)?;
        }
        Ok(node(
            self.origin_from(start),
            ExprKind::Star {
                qualifier,
                plan_id: None,
                except,
                replace: Vec::new(),
            },
        ))
    }

    pub(crate) fn parenthesized(&mut self, start: usize) -> Result<Node, Error> {
        if self.starts_query(1) && !self.typed_row_at(0, false) {
            return self.scalar_subquery(start);
        }
        if let Some(params) = self.lambda_parameters() {
            self.at += params * 2 + 1;
            return self.lambda(start, params);
        }
        self.bump();
        let first_start = self.at;
        let value = self.expression()?;
        let first = self.alias_suffix(first_start, value)?;
        self.paren_rest(start, first)
    }

    pub(crate) fn paren_rest(&mut self, start: usize, first: Node) -> Result<Node, Error> {
        if self.kind() != TokenKind::Comma {
            self.expect(TokenKind::RightParen)?;
            if let ExprKind::Alias { .. } = first.kind {
                return Err(self.syntax_error_at(self.token_at(self.at - 1)));
            }
            let mut first = first;
            let origin = self.origin_from(start);
            self.adopt(&origin, &mut first);
            return Ok(first);
        }
        let mut items = vec![first];
        while self.eat(TokenKind::Comma) {
            items.push(self.named_expression_in_call()?);
        }
        self.close_list(items.len(), TokenKind::RightParen, &[])?;
        Ok(call(
            self.origin_from(start),
            CallScope::Internal,
            "struct",
            items,
        ))
    }

    pub(crate) fn named_expression_in_call(&mut self) -> Result<Node, Error> {
        self.named_expression()
    }

    pub(crate) fn lambda_parameters(&self) -> Option<usize> {
        let mut count = 0;
        let mut ahead = 1;
        loop {
            if !self.is_word_at(ahead) {
                return None;
            }
            count += 1;
            ahead += 1;
            if self.kind_at(ahead) == TokenKind::Comma {
                ahead += 1;
                continue;
            }
            return (self.kind_at(ahead) == TokenKind::RightParen
                && self.kind_at(ahead + 1) == TokenKind::Arrow
                && count >= 2)
                .then_some(count);
        }
    }

    pub(crate) fn lambda(&mut self, start: usize, params: usize) -> Result<Node, Error> {
        let mut names = Vec::new();
        let saved = self.at;
        let mut index = if self.token_at(start).kind == TokenKind::LeftParen {
            start + 1
        } else {
            start
        };
        for _ in 0..params.max(1) {
            self.at = index;
            names.push(self.identifier()?);
            index = self.at + 1;
        }
        self.at = saved;
        self.expect(TokenKind::Arrow)?;
        let body = self.expression()?;
        Ok(node(
            self.origin_from(start),
            ExprKind::Lambda {
                params: names,
                body: Box::new(crate::parse::lambda::variables(*body)),
            },
        ))
    }

    pub(crate) fn word_primary(&mut self, start: usize) -> Result<Node, Error> {
        if self.kind_at(1) == TokenKind::Arrow {
            self.bump();
            return self.lambda(start, 1);
        }
        if let Some(name_end) = self.function_name_end() {
            return self.function_call(start, name_end);
        }
        self.column_or_star(start)
    }

    pub(crate) fn column_or_star(&mut self, start: usize) -> Result<Node, Error> {
        if self.column_watch == self.query_depth {
            self.columns_seen += 1;
        }
        if self.is_identifier_literal_at(0) {
            let parts = self.identifier_parts()?;
            return Ok(node(
                self.origin_from(start),
                ExprKind::Column {
                    name: Name::Parts(parts),
                    plan_id: None,
                    metadata: false,
                },
            ));
        }
        let mut qualifier = Vec::new();
        let mut ahead = 0;
        while self.is_word_at(ahead) && self.kind_at(ahead + 1) == TokenKind::Dot {
            ahead += 2;
            if self.kind_at(ahead) == TokenKind::Asterisk {
                for _ in 0..ahead / 2 {
                    qualifier.push(self.identifier()?);
                    self.bump();
                }
                self.bump();
                return self.star(start, qualifier);
            }
        }
        let current = self.token();
        let raw = self.text_of(current);
        if let Some(regex) = self.regex_column(raw) {
            self.bump();
            return Ok(node(
                self.origin_from(start),
                ExprKind::Regex {
                    pattern: regex,
                    table: None,
                    plan_id: None,
                },
            ));
        }
        let parts = self.identifier_parts()?;
        Ok(node(
            self.origin_from(start),
            ExprKind::Column {
                name: Name::Parts(parts),
                plan_id: None,
                metadata: false,
            },
        ))
    }

    pub(crate) fn function_name_end(&self) -> Option<usize> {
        if self.is(Keyword::Identifier) && self.kind_at(1) == TokenKind::LeftParen {
            return Some(0);
        }
        let mut ahead = 0;
        loop {
            if !(self.is_word_at(ahead)
                || (ahead == 0
                    && [Keyword::Filter, Keyword::Left, Keyword::Right]
                        .iter()
                        .any(|keyword| self.is_at(0, *keyword))))
            {
                return None;
            }
            if self.is_identifier_literal_at(ahead) {
                ahead += 3;
                let mut depth = 1;
                while depth > 0 && self.kind_at(ahead) != TokenKind::End {
                    if self.kind_at(ahead) == TokenKind::LeftParen {
                        depth += 1;
                    } else if self.kind_at(ahead) == TokenKind::RightParen {
                        depth -= 1;
                    }
                    ahead += 1;
                }
            } else {
                ahead += 1;
            }
            let next = self.kind_at(ahead);
            if next == TokenKind::LeftParen {
                return Some(ahead);
            }
            if next != TokenKind::Dot {
                return None;
            }
            ahead += 1;
        }
    }

    pub(crate) fn function_call(&mut self, start: usize, name_end: usize) -> Result<Node, Error> {
        let name = self.function_name(start, name_end)?;
        let outer = self.call_name;
        self.call_name = (start, start + name_end.max(1));
        let arguments = if self.enter(CALL_WEIGHT) {
            self.call_arguments()
        } else {
            Err(refuse::too_deep())
        };
        self.call_name = outer;
        self.leave(CALL_WEIGHT);
        self.call_clauses(start, name, arguments?)
    }

    fn function_name(&mut self, start: usize, name_end: usize) -> Result<CalledName, Error> {
        if name_end == 0 {
            if self.is_identifier_clause_call() {
                self.bump();
                self.bump();
                let target = self.expression()?;
                self.expect(TokenKind::RightParen)?;
                return Ok(CalledName::Computed(target));
            }
            let taken = self.bump();
            return Ok(CalledName::Identifier(self.text_of(taken).to_string()));
        }
        let mut name = Vec::new();
        while self.at < start + name_end {
            if self.kind() == TokenKind::Dot {
                self.bump();
                continue;
            }
            if [Keyword::Filter, Keyword::Left, Keyword::Right]
                .iter()
                .any(|keyword| self.is(*keyword))
                && !self.is_word_at(0)
            {
                let taken = self.bump();
                name.push(self.text_of(taken).to_string());
                continue;
            }
            name.extend(self.identifier_parts()?);
        }
        Ok(CalledName::Parts(name))
    }

    fn call_arguments(&mut self) -> Result<Arguments, Error> {
        self.expect(TokenKind::LeftParen)?;
        let quantifier = if self.is(Keyword::Distinct) || self.is(Keyword::All) {
            Some(self.bump().kind == TokenKind::Keyword(Keyword::Distinct))
        } else {
            None
        };
        let mut args = Vec::new();
        if self.kind() != TokenKind::RightParen {
            loop {
                args.push(self.function_argument()?);
                if !self.eat(TokenKind::Comma) {
                    break;
                }
            }
        }
        self.close_list(args.len(), TokenKind::RightParen, &[])?;
        Ok(Arguments { quantifier, args })
    }

    fn call_clauses(
        &mut self,
        start: usize,
        name: CalledName,
        arguments: Arguments,
    ) -> Result<Node, Error> {
        let mut within_group = Vec::new();
        if self.is(Keyword::Within) && self.is_at(1, Keyword::Group) {
            self.bump();
            self.bump();
            self.expect(TokenKind::LeftParen)?;
            self.expect_keyword(Keyword::Order)?;
            self.expect_keyword(Keyword::By)?;
            within_group = self.sort_items()?;
            self.expect(TokenKind::RightParen)?;
        }
        let mut filter = None;
        if self.is(Keyword::Filter) && self.kind_at(1) == TokenKind::LeftParen {
            self.bump();
            self.bump();
            self.expect_keyword(Keyword::Where)?;
            filter = Some(self.expression()?);
            self.expect(TokenKind::RightParen)?;
        }
        let mut nulls = NullTreatment::Unspecified;
        if (self.is(Keyword::Ignore) || self.is(Keyword::Respect)) && self.is_at(1, Keyword::Nulls)
        {
            nulls = if self.bump().kind == TokenKind::Keyword(Keyword::Ignore) {
                NullTreatment::Ignore
            } else {
                NullTreatment::Respect
            };
            self.bump();
        }
        let window = self.over_clause()?;
        let origin = self.origin_from(start);
        self.adopt_option(&origin, &mut filter);
        let Arguments { quantifier, args } = arguments;
        let mut args: Vec<Expr> = args
            .into_iter()
            .map(|arg| {
                let mut arg = *arg;
                self.adopt(&origin, &mut arg);
                if let ExprKind::NamedArgument { .. } = arg.kind {
                    arg.origin = origin.clone();
                }
                arg
            })
            .collect();
        let distinct = quantifier == Some(true);
        let plain = quantifier.is_none()
            && filter.is_none()
            && window.is_none()
            && nulls == NullTreatment::Unspecified;
        let name = match name {
            CalledName::Identifier(_) if args.len() == 1 && plain => {
                let target = args
                    .pop()
                    .unwrap_or_else(|| *literal(origin.clone(), Scalar::Null(DataType::Null)));
                return Ok(node(
                    origin,
                    ExprKind::Column {
                        name: Name::Computed(Box::new(target)),
                        plan_id: None,
                        metadata: false,
                    },
                ));
            }
            CalledName::Identifier(word) => Name::Parts(vec![word]),
            CalledName::Parts(parts) => Name::Parts(parts),
            CalledName::Computed(target) => Name::Computed(target),
        };
        if !distinct
            && let Name::Parts(parts) = &name
            && parts.len() == 1
            && parts
                .first()
                .is_some_and(|part| part.eq_ignore_ascii_case("count"))
            && let [only] = args.as_slice()
            && let ExprKind::Star {
                qualifier, except, ..
            } = &only.kind
            && qualifier.is_empty()
            && except.is_empty()
        {
            let one = literal(origin.clone(), Scalar::Integer(1));
            args = vec![*one];
        }
        let function = node(
            origin.clone(),
            ExprKind::Call {
                name,
                args,
                distinct,
                filter,
                nulls,
                within_group,
                scope: CallScope::Any,
            },
        );
        Ok(match window {
            Some(spec) => node(origin, ExprKind::Window { function, spec }),
            None => function,
        })
    }

    pub(crate) fn is_identifier_clause_call(&self) -> bool {
        let mut depth = 0usize;
        let mut ahead = 1;
        loop {
            let kind = self.kind_at(ahead);
            if kind == TokenKind::End {
                return false;
            }
            if kind == TokenKind::LeftParen {
                depth += 1;
            } else if kind == TokenKind::RightParen {
                depth -= 1;
                if depth == 0 {
                    return self.kind_at(ahead + 1) == TokenKind::LeftParen;
                }
            }
            ahead += 1;
        }
    }

    pub(crate) fn function_argument(&mut self) -> Result<Node, Error> {
        if self.is_word_at(0) && self.kind_at(1) == TokenKind::FatArrow {
            return self.named_argument();
        }
        self.expression()
    }

    pub(crate) fn named_argument(&mut self) -> Result<Node, Error> {
        let start = self.at;
        let key = self.identifier()?;
        self.bump();
        let value = self.expression()?;
        if !self.options().named_arguments {
            let (first, end) = self.call_name;
            let function: String = (first..end)
                .map(|index| self.text_of(self.token_at(index)))
                .collect();
            let error = refuse::named_arguments(&function, &key);
            self.defer(error);
        }
        Ok(node(
            self.origin_from(start),
            ExprKind::NamedArgument { name: key, value },
        ))
    }
}
