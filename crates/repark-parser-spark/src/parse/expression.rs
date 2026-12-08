use repark_error::{Condition, Error};
use repark_plan_spec::{
    BinaryOp, CallScope, Expr, ExprKind, LikeKind, Name, NullTreatment, Origin, Quantifier, UnaryOp,
};
use repark_types::Scalar;

use crate::keyword::Keyword;
use crate::parse::refuse;
use crate::parse::{Node, Parser};
use crate::token::TokenKind;

#[derive(Clone, PartialEq, Debug)]
pub(crate) enum Infix {
    Op(BinaryOp),
    NotEqual,
    Concat,
}

pub(crate) const UNARY_LEVEL: u8 = 8;
const PREFIXES: [(TokenKind, UnaryOp); 3] = [
    (TokenKind::Minus, UnaryOp::Negate),
    (TokenKind::Plus, UnaryOp::Plus),
    (TokenKind::Tilde, UnaryOp::BitwiseNot),
];
pub(crate) const EXPRESSION_WEIGHT: usize = 2;
pub(crate) const PRIMARY_WEIGHT: usize = 1;
const NOT_WEIGHT: usize = 1;
const PREFIX_WEIGHT: usize = 1;
const LINK_WEIGHT: usize = 1;

pub(crate) const INFIX: [(TokenKind, Infix, u8); 21] = [
    (TokenKind::Asterisk, Infix::Op(BinaryOp::Multiply), 7),
    (TokenKind::Slash, Infix::Op(BinaryOp::Divide), 7),
    (TokenKind::Percent, Infix::Op(BinaryOp::Remainder), 7),
    (
        TokenKind::Keyword(Keyword::Div),
        Infix::Op(BinaryOp::IntegralDivide),
        7,
    ),
    (TokenKind::Plus, Infix::Op(BinaryOp::Add), 6),
    (TokenKind::Minus, Infix::Op(BinaryOp::Subtract), 6),
    (TokenKind::Concat, Infix::Concat, 6),
    (TokenKind::ShiftLeft, Infix::Op(BinaryOp::ShiftLeft), 5),
    (TokenKind::ShiftRight, Infix::Op(BinaryOp::ShiftRight), 5),
    (
        TokenKind::ShiftRightUnsigned,
        Infix::Op(BinaryOp::ShiftRightUnsigned),
        5,
    ),
    (TokenKind::Ampersand, Infix::Op(BinaryOp::BitwiseAnd), 4),
    (TokenKind::Caret, Infix::Op(BinaryOp::BitwiseXor), 3),
    (TokenKind::Pipe, Infix::Op(BinaryOp::BitwiseOr), 2),
    (TokenKind::Equal, Infix::Op(BinaryOp::Eq), 1),
    (TokenKind::NullSafeEqual, Infix::Op(BinaryOp::NullSafeEq), 1),
    (TokenKind::AngleNotEqual, Infix::NotEqual, 1),
    (TokenKind::BangNotEqual, Infix::NotEqual, 1),
    (TokenKind::Less, Infix::Op(BinaryOp::Lt), 1),
    (TokenKind::LessEqual, Infix::Op(BinaryOp::LtEq), 1),
    (TokenKind::Greater, Infix::Op(BinaryOp::Gt), 1),
    (TokenKind::GreaterEqual, Infix::Op(BinaryOp::GtEq), 1),
];

pub(crate) fn node(origin: Origin, kind: ExprKind) -> Node {
    Box::new(Expr::new(origin, kind))
}

pub(crate) fn unary(origin: Origin, op: UnaryOp, operand: Node) -> Node {
    Box::new(Expr::new(origin, ExprKind::Unary { op, operand }))
}

pub(crate) fn binary(origin: Origin, op: BinaryOp, left: Node, right: Node) -> Node {
    Box::new(Expr::new(origin, ExprKind::Binary { op, left, right }))
}

pub(crate) fn call(origin: Origin, scope: CallScope, name: &str, args: Vec<Node>) -> Node {
    Box::new(Expr::new(
        origin,
        ExprKind::Call {
            name: Name::Parts(vec![name.to_string()]),
            args: args.into_iter().map(|arg| *arg).collect(),
            distinct: false,
            filter: None,
            nulls: NullTreatment::Unspecified,
            within_group: Vec::new(),
            scope,
        },
    ))
}

fn balanced(origin: &Origin, op: BinaryOp, mut items: Vec<Node>) -> Option<Node> {
    if items.len() <= 1 {
        return items.pop();
    }
    let right = items.split_off(items.len().div_ceil(2));
    let left = balanced(origin, op.clone(), items)?;
    let right = balanced(origin, op.clone(), right)?;
    Some(binary(origin.clone(), op, left, right))
}

impl Parser<'_> {
    pub(crate) fn named_expression(&mut self) -> Result<Node, Error> {
        let start = self.at;
        self.named_depth += 1;
        let value = self.expression();
        self.named_depth -= 1;
        self.alias_suffix(start, value?)
    }

    pub(crate) fn alias_suffix(&mut self, start: usize, value: Node) -> Result<Node, Error> {
        if self.as_is_name(false) {
            let name = self.single_name()?;
            return Ok(self.alias(start, value, vec![name]));
        }
        let explicit = self.eat_keyword(Keyword::As);
        if self.kind() == TokenKind::LeftParen && (explicit || self.is_word_at(1)) {
            self.bump();
            let mut names = vec![self.single_name()?];
            while self.eat(TokenKind::Comma) {
                names.push(self.single_name()?);
            }
            self.expect(TokenKind::RightParen)?;
            return Ok(self.alias(start, value, names));
        }
        if explicit || self.alias_follows() {
            let name = match self.single_name() {
                Ok(name) => name,
                Err(error) if error.condition() == Condition::IdentifierTooManyNameParts => {
                    return Err(error.with_context(self.fragment(self.span_from(start))));
                }
                Err(error) => return Err(error),
            };
            return Ok(self.alias(start, value, vec![name]));
        }
        Ok(value)
    }

    fn alias(&self, start: usize, mut value: Node, names: Vec<String>) -> Node {
        let origin = self.origin_from(start);
        self.adopt(&origin, &mut value);
        Box::new(Expr::new(
            origin,
            ExprKind::Alias {
                value,
                names,
                metadata: repark_types::Metadata::new(),
            },
        ))
    }

    pub(crate) fn expression(&mut self) -> Result<Node, Error> {
        let start = self.at;
        let result = if self.enter(EXPRESSION_WEIGHT) {
            match self.boolean_operand() {
                Ok(left)
                    if (self.is(Keyword::And) || self.is(Keyword::Or))
                        && self.word_operator_at(0) =>
                {
                    self.logical(start, 0, left)
                }
                other => other,
            }
        } else {
            Err(refuse::too_deep())
        };
        self.leave(EXPRESSION_WEIGHT);
        result
    }

    fn boolean(&mut self, level: u8) -> Result<Node, Error> {
        let start = self.at;
        let left = self.boolean_operand()?;
        if ((level <= 2 && self.is(Keyword::And)) || (level <= 1 && self.is(Keyword::Or)))
            && self.word_operator_at(0)
        {
            return self.logical(start, level, left);
        }
        Ok(left)
    }

    fn logical(&mut self, start: usize, level: u8, first: Node) -> Result<Node, Error> {
        let mut left = first;
        for (keyword, op, own) in [
            (Keyword::And, BinaryOp::And, 2),
            (Keyword::Or, BinaryOp::Or, 1),
        ] {
            if own < level || !self.is(keyword) || !self.word_operator_at(0) {
                continue;
            }
            let mut items = vec![left];
            while self.is(keyword) && self.word_operator_at(0) {
                self.bump();
                items.push(self.boolean(own + 1)?);
            }
            let origin = self.origin_from(start);
            for item in &mut items {
                self.adopt(&origin, item);
            }
            left = balanced(&origin, op.clone(), items).ok_or_else(|| self.syntax_error())?;
        }
        Ok(left)
    }

    fn boolean_operand(&mut self) -> Result<Node, Error> {
        let start = self.at;
        if (self.is(Keyword::Not) || self.kind() == TokenKind::Bang)
            && self.starts_expression(1)
            && !(self.operator_words_are_columns() && self.operator_word_at(1))
        {
            return self.negation(start);
        }
        if self.is(Keyword::Exists)
            && self.kind_at(1) == TokenKind::LeftParen
            && self.starts_query(2)
        {
            return self.exists(start);
        }
        let value = self.value_expression(0)?;
        self.predicate(value)
    }

    fn negation(&mut self, start: usize) -> Result<Node, Error> {
        let mut marks = vec![start];
        self.bump();
        while (self.is(Keyword::Not) || self.kind() == TokenKind::Bang)
            && self.starts_expression(1)
            && !(self.operator_words_are_columns() && self.operator_word_at(1))
        {
            marks.push(self.at);
            self.bump();
        }
        let weight = marks.len() * NOT_WEIGHT;
        let operand = if self.enter(weight) {
            self.boolean(3)
        } else {
            Err(refuse::too_deep())
        };
        self.leave(weight);
        let mut built = operand?;
        while let Some(mark) = marks.pop() {
            let origin = self.origin_from(mark);
            self.adopt(&origin, &mut built);
            built = unary(origin, UnaryOp::Not, built);
        }
        Ok(built)
    }

    fn operator_word_at(&self, ahead: usize) -> bool {
        [
            Keyword::And,
            Keyword::Or,
            Keyword::Is,
            Keyword::In,
            Keyword::Like,
            Keyword::Ilike,
            Keyword::Rlike,
            Keyword::Between,
            Keyword::Div,
        ]
        .iter()
        .any(|keyword| self.is_at(ahead, *keyword))
    }

    fn and_follows(&self, ahead: usize) -> bool {
        let mut depth = 0usize;
        let mut at = ahead;
        loop {
            let kind = self.kind_at(at);
            if kind == TokenKind::End || kind == TokenKind::Semicolon {
                return false;
            }
            if kind == TokenKind::LeftParen {
                depth += 1;
            } else if kind == TokenKind::RightParen {
                if depth == 0 {
                    return false;
                }
                depth -= 1;
            } else if depth == 0 && kind == TokenKind::Comma {
                return false;
            } else if depth == 0 && kind == TokenKind::Keyword(Keyword::And) {
                return true;
            }
            at += 1;
        }
    }

    fn operand_at(&self, ahead: usize) -> bool {
        self.starts_expression(ahead)
    }

    fn cannot_follow_alias(&self, ahead: usize) -> bool {
        self.is_number_at(ahead)
            || matches!(
                self.kind_at(ahead),
                TokenKind::String
                    | TokenKind::DoubleQuoted
                    | TokenKind::Identifier
                    | TokenKind::BackQuoted
            )
    }

    pub(crate) fn word_operator_at(&self, ahead: usize) -> bool {
        if self.query_depth == 0 {
            return true;
        }
        let TokenKind::Keyword(keyword) = self.kind_at(ahead) else {
            return true;
        };
        let next = ahead + 1;
        if keyword == Keyword::Between {
            return self.operand_at(next)
                && (self.cannot_follow_alias(next) || self.and_follows(next));
        }
        if [Keyword::And, Keyword::Or, Keyword::Rlike, Keyword::Div].contains(&keyword) {
            return self.operand_at(next);
        }
        if keyword == Keyword::Like || keyword == Keyword::Ilike {
            return self.operand_at(next)
                || [Keyword::Any, Keyword::All, Keyword::Some]
                    .iter()
                    .any(|word| self.is_at(next, *word));
        }
        if keyword == Keyword::In {
            return self.kind_at(next) == TokenKind::LeftParen;
        }
        if keyword == Keyword::Is {
            return self.kind_at(next) == TokenKind::Bang
                || [
                    Keyword::Not,
                    Keyword::Null,
                    Keyword::True,
                    Keyword::False,
                    Keyword::Unknown,
                    Keyword::Distinct,
                ]
                .iter()
                .any(|word| self.is_at(next, *word));
        }
        if keyword == Keyword::Collate {
            return self.is_word_at(next);
        }
        true
    }

    pub(crate) fn as_is_name(&self, strict: bool) -> bool {
        if !self.is(Keyword::As) || self.query_depth == 0 || !self.keyword_is_word(Keyword::As) {
            return false;
        }
        if strict && Keyword::As.is_strict_non_reserved(&self.options().words) {
            return false;
        }
        matches!(
            self.kind_at(1),
            TokenKind::End | TokenKind::Comma | TokenKind::RightParen | TokenKind::Semicolon
        ) || (self.clause_follows(1) && !self.follower(2))
    }

    pub(crate) fn starts_expression(&self, ahead: usize) -> bool {
        let kind = self.kind_at(ahead);
        if let TokenKind::Keyword(keyword) = kind
            && self.keyword_is_word(keyword)
        {
            return true;
        }
        !(kind == TokenKind::End
            || kind == TokenKind::RightParen
            || kind == TokenKind::Comma
            || kind == TokenKind::RightBracket
            || kind == TokenKind::Semicolon
            || INFIX
                .iter()
                .any(|row| row.0 == kind && kind != TokenKind::Minus && kind != TokenKind::Plus)
            || kind == TokenKind::Keyword(Keyword::And)
            || kind == TokenKind::Keyword(Keyword::Or)
            || kind == TokenKind::Keyword(Keyword::As)
            || kind == TokenKind::Keyword(Keyword::Is))
    }

    pub(crate) fn value_expression(&mut self, level: u8) -> Result<Node, Error> {
        let start = self.at;
        let prefix = PREFIXES
            .iter()
            .find(|(kind, _)| *kind == self.kind())
            .cloned();
        let left = match prefix {
            Some((TokenKind::Minus, _)) if self.is_number_at(1) => self.primary()?,
            Some((_, op)) => return self.prefixed(start, level, op),
            None => self.primary()?,
        };
        if INFIX.iter().any(|row| row.0 == self.kind()) {
            return self.infix(start, level, left);
        }
        Ok(left)
    }

    fn prefixed(&mut self, start: usize, level: u8, op: UnaryOp) -> Result<Node, Error> {
        let mut marks = vec![(start, op)];
        self.bump();
        while let Some(next) = PREFIXES
            .iter()
            .find(|(kind, _)| *kind == self.kind())
            .filter(|(kind, _)| !(*kind == TokenKind::Minus && self.is_number_at(1)))
            .map(|(_, op)| op.clone())
        {
            marks.push((self.at, next));
            self.bump();
        }
        let weight = marks.len() * PREFIX_WEIGHT;
        let operand = if self.enter(weight) {
            self.value_expression(UNARY_LEVEL)
        } else {
            Err(refuse::too_deep())
        };
        self.leave(weight);
        let mut built = operand?;
        while let Some((mark, op)) = marks.pop() {
            let origin = self.origin_from(mark);
            self.adopt_value(&origin, &mut built);
            built = unary(origin, op, built);
        }
        self.infix(start, level, built)
    }

    fn infix(&mut self, start: usize, level: u8, first: Node) -> Result<Node, Error> {
        let mut left = first;
        let mut links = 0;
        let result = loop {
            let kind = self.kind();
            let Some((_, infix, own)) = INFIX.iter().find(|row| row.0 == kind).cloned() else {
                break Ok(left);
            };
            if !self.word_operator_at(0) {
                break Ok(left);
            }
            if own < level.max(1) {
                break Ok(left);
            }
            if !self.enter(LINK_WEIGHT) {
                links += 1;
                break Err(refuse::too_deep());
            }
            links += 1;
            self.bump();
            let mut right = match self.value_expression(own + 1) {
                Ok(right) => right,
                Err(error) => break Err(error),
            };
            let origin = self.origin_from(start);
            self.adopt_value(&origin, &mut left);
            self.adopt_value(&origin, &mut right);
            left = match infix {
                Infix::Op(op) => binary(origin, op, left, right),
                Infix::NotEqual => unary(
                    origin.clone(),
                    UnaryOp::Not,
                    binary(origin, BinaryOp::Eq, left, right),
                ),
                Infix::Concat => call(origin, CallScope::Builtin, "concat", vec![left, right]),
            };
        };
        self.leave(links * LINK_WEIGHT);
        result
    }

    fn not_word(&mut self) -> bool {
        let negated = [
            Keyword::Between,
            Keyword::In,
            Keyword::Rlike,
            Keyword::Like,
            Keyword::Ilike,
        ]
        .iter()
        .any(|keyword| self.is_at(1, *keyword))
            && self.word_operator_at(1);
        if self.is(Keyword::Not) && negated {
            self.bump();
            return true;
        }
        if self.kind() == TokenKind::Bang && negated {
            let token = self.token();
            if !self.options().bang_as_not {
                let error = refuse::bang(self, token);
                self.defer(error);
            }
            self.bump();
            return true;
        }
        false
    }

    fn predicate(&mut self, value: Node) -> Result<Node, Error> {
        let from = self.at;
        let negated = self.not_word();
        let wrap = |parser: &Self, expr: Node| {
            if negated {
                unary(parser.origin_from(from), UnaryOp::Not, expr)
            } else {
                expr
            }
        };
        if !self.word_operator_at(0) {
            return Ok(wrap(self, value));
        }
        if self.eat_keyword(Keyword::Between) {
            let lower = self.value_expression(0)?;
            self.require_keyword(Keyword::And)?;
            let upper = self.value_expression(0)?;
            let origin = self.origin_from(from);
            let built = if self.options().between_as_comparisons {
                binary(
                    origin.clone(),
                    BinaryOp::And,
                    binary(origin.clone(), BinaryOp::GtEq, value.clone(), lower),
                    binary(origin, BinaryOp::LtEq, value, upper),
                )
            } else {
                call(origin, CallScope::Any, "between", vec![value, lower, upper])
            };
            return Ok(wrap(self, built));
        }
        if self.is(Keyword::In) {
            self.bump();
            if self.kind() != TokenKind::LeftParen {
                return Err(self.syntax_error());
            }
            if self.in_list_is_query(1)
                && !self.typed_row_at(0, true)
                && !self.in_list_reads_as_expressions()?
            {
                let built = self.in_subquery(from, *value)?;
                return Ok(wrap(self, built));
            }
            self.bump();
            let mut list = vec![*self.expression()?];
            while self.eat(TokenKind::Comma) {
                list.push(*self.expression()?);
            }
            self.expect(TokenKind::RightParen)?;
            let built = Box::new(Expr::new(
                self.origin_from(from),
                ExprKind::InList { value, list },
            ));
            return Ok(wrap(self, built));
        }
        if self.eat_keyword(Keyword::Rlike) {
            let pattern = self.value_expression(0)?;
            let built = self.like(from, LikeKind::RLike, value, pattern, None);
            return Ok(wrap(self, built));
        }
        if self.is(Keyword::Like) || self.is(Keyword::Ilike) {
            let kind = if self.bump().kind == TokenKind::Keyword(Keyword::Ilike) {
                LikeKind::ILike
            } else {
                LikeKind::Like
            };
            if let Some(quantifier) = self.quantifier() {
                return self.like_many(from, kind, quantifier, negated, value);
            }
            let pattern = self.value_expression(0)?;
            let escape = if self.eat_keyword(Keyword::Escape) {
                let text = self.unescaped_string()?;
                let mut characters = text.chars();
                let single = characters.next().filter(|_| characters.next().is_none());
                if single.is_none() {
                    let error = refuse::escape(self, from, &text);
                    self.defer(error);
                }
                single
            } else {
                None
            };
            let built = self.like(from, kind, value, pattern, escape);
            return Ok(wrap(self, built));
        }
        if negated {
            return Err(self.syntax_error());
        }
        if self.eat_keyword(Keyword::Is) {
            return self.is_predicate(from, value);
        }
        Ok(value)
    }

    fn like(
        &self,
        from: usize,
        kind: LikeKind,
        value: Node,
        pattern: Node,
        escape: Option<char>,
    ) -> Node {
        Box::new(Expr::new(
            self.origin_from(from),
            ExprKind::Like {
                kind,
                value,
                pattern,
                escape,
            },
        ))
    }

    fn quantifier(&mut self) -> Option<Quantifier> {
        let quantifier = if self.is(Keyword::Any) || self.is(Keyword::Some) {
            Quantifier::Any
        } else if self.is(Keyword::All) {
            Quantifier::All
        } else {
            return None;
        };
        if self.kind_at(1) != TokenKind::LeftParen {
            return None;
        }
        self.bump();
        Some(quantifier)
    }

    fn like_many(
        &mut self,
        from: usize,
        kind: LikeKind,
        quantifier: Quantifier,
        negated: bool,
        value: Node,
    ) -> Result<Node, Error> {
        self.expect(TokenKind::LeftParen)?;
        let mut patterns = Vec::new();
        if self.kind() != TokenKind::RightParen {
            patterns.push(*self.expression()?);
            while self.eat(TokenKind::Comma) {
                patterns.push(*self.expression()?);
            }
        }
        self.expect(TokenKind::RightParen)?;
        if patterns.is_empty() {
            let error = refuse::empty_like(self, from);
            self.defer(error);
        }
        let origin = self.origin_from(from);
        let literal = patterns.iter().all(|pattern| {
            matches!(
                &pattern.kind,
                ExprKind::Literal {
                    value: Scalar::String(..)
                }
            )
        });
        if literal {
            return Ok(Box::new(Expr::new(
                origin,
                ExprKind::LikeMulti {
                    kind,
                    quantifier,
                    negated,
                    value,
                    patterns,
                },
            )));
        }
        let op = match quantifier {
            Quantifier::Any => BinaryOp::Or,
            Quantifier::All => BinaryOp::And,
        };
        let mut built: Option<Node> = None;
        for pattern in patterns {
            let single = self.like(from, kind.clone(), value.clone(), Box::new(pattern), None);
            let single = if negated {
                unary(origin.clone(), UnaryOp::Not, single)
            } else {
                single
            };
            built = Some(match built {
                Some(left) => binary(origin.clone(), op.clone(), left, single),
                None => single,
            });
        }
        built.ok_or_else(|| self.syntax_error())
    }

    fn is_predicate(&mut self, from: usize, value: Node) -> Result<Node, Error> {
        let negated = if self.is(Keyword::Not) {
            self.bump();
            true
        } else if self.kind() == TokenKind::Bang {
            let token = self.token();
            if !self.options().bang_as_not {
                let error = refuse::bang(self, token);
                self.defer(error);
            }
            self.bump();
            true
        } else {
            false
        };
        if self.eat_keyword(Keyword::Null) {
            let op = if negated {
                UnaryOp::IsNotNull
            } else {
                UnaryOp::IsNull
            };
            return Ok(unary(self.origin_from(from), op, value));
        }
        if self.is(Keyword::True) || self.is(Keyword::False) {
            let truth = self.bump().kind == TokenKind::Keyword(Keyword::True);
            let origin = self.origin_from(from);
            let literal = Box::new(Expr::new(
                origin.clone(),
                ExprKind::Literal {
                    value: Scalar::Boolean(truth),
                },
            ));
            let compared = binary(origin.clone(), BinaryOp::NullSafeEq, value, literal);
            return Ok(if negated {
                unary(origin, UnaryOp::Not, compared)
            } else {
                compared
            });
        }
        if self.eat_keyword(Keyword::Unknown) {
            let op = if negated {
                UnaryOp::IsNotUnknown
            } else {
                UnaryOp::IsUnknown
            };
            return Ok(unary(self.origin_from(from), op, value));
        }
        if self.eat_keyword(Keyword::Distinct) {
            self.require_keyword(Keyword::From)?;
            let right = self.value_expression(0)?;
            let origin = self.origin_from(from);
            let compared = binary(origin.clone(), BinaryOp::NullSafeEq, value, right);
            return Ok(if negated {
                compared
            } else {
                unary(origin, UnaryOp::Not, compared)
            });
        }
        Err(self.syntax_error())
    }

    pub(crate) fn starts_query(&self, ahead: usize) -> bool {
        self.query_at(ahead, true)
    }

    fn in_list_reads_as_expressions(&mut self) -> Result<bool, Error> {
        let continues = matches!(
            self.kind_at(2),
            TokenKind::Plus
                | TokenKind::Minus
                | TokenKind::LeftParen
                | TokenKind::Slash
                | TokenKind::Percent
                | TokenKind::Concat
                | TokenKind::Ampersand
                | TokenKind::Pipe
                | TokenKind::Caret
                | TokenKind::Equal
                | TokenKind::Less
                | TokenKind::Greater
                | TokenKind::LessEqual
                | TokenKind::GreaterEqual
                | TokenKind::DoubleColon
        );
        if self.speculating || !self.is_at(1, Keyword::Select) || !continues {
            return Ok(false);
        }
        let close = self.at + self.matching(0);
        let saved = (
            self.at,
            self.positional,
            self.deferred.clone(),
            self.pipes,
            self.clock_reads,
        );
        let reserved = self.options.words.reserved_keywords;
        self.options.words.reserved_keywords = false;
        self.speculating = true;
        self.bump();
        let mut fits = self.expression().is_ok();
        while fits && self.eat(TokenKind::Comma) {
            fits = self.expression().is_ok();
        }
        fits = fits && self.kind() == TokenKind::RightParen && self.at == close;
        self.speculating = false;
        self.options.words.reserved_keywords = reserved;
        (
            self.at,
            self.positional,
            self.deferred,
            self.pipes,
            self.clock_reads,
        ) = saved;
        if fits && reserved {
            return Err(self.syntax_error_at(self.token_at(self.at + 1)));
        }
        Ok(fits)
    }

    pub(crate) fn in_list_is_query(&self, ahead: usize) -> bool {
        self.query_at(ahead, false)
    }

    fn query_at(&self, ahead: usize, closing: bool) -> bool {
        let mut at = ahead;
        let mut closes = Vec::new();
        while self.kind_at(at) == TokenKind::LeftParen {
            closes.push(self.matching(at));
            at += 1;
        }
        if !self.query_word_at(at) {
            return false;
        }
        closes.iter().enumerate().all(|(index, close)| {
            let after = close + 1;
            (closing || index > 0) && self.kind_at(after) == TokenKind::RightParen
                || self.query_continues_at(after)
        })
    }

    fn query_word_at(&self, at: usize) -> bool {
        [
            Keyword::Select,
            Keyword::With,
            Keyword::Values,
            Keyword::From,
            Keyword::Table,
        ]
        .iter()
        .any(|keyword| self.is_at(at, *keyword))
            || ((self.is_at(at, Keyword::Map) || self.is_at(at, Keyword::Reduce))
                && self.transform_follows(at))
    }

    pub(crate) fn transform_follows(&self, at: usize) -> bool {
        let mut depth = 0usize;
        let mut ahead = at;
        loop {
            let kind = self.kind_at(ahead);
            if kind == TokenKind::End || kind == TokenKind::Semicolon {
                return false;
            }
            if kind == TokenKind::LeftParen {
                depth += 1;
            } else if kind == TokenKind::RightParen {
                if depth == 0 {
                    return false;
                }
                depth -= 1;
            } else if depth == 0 && kind == TokenKind::Keyword(Keyword::Using) {
                return true;
            }
            ahead += 1;
        }
    }

    fn query_continues_at(&self, at: usize) -> bool {
        let kind = self.kind_at(at);
        if matches!(
            kind,
            TokenKind::PipeOperator | TokenKind::End | TokenKind::Semicolon
        ) {
            return true;
        }
        let by = self.is_at(at + 1, Keyword::By);
        [
            Keyword::Union,
            Keyword::Except,
            Keyword::Minus,
            Keyword::Intersect,
            Keyword::Limit,
            Keyword::Offset,
            Keyword::Window,
        ]
        .iter()
        .any(|keyword| self.is_at(at, *keyword))
            || (by
                && [
                    Keyword::Order,
                    Keyword::Sort,
                    Keyword::Cluster,
                    Keyword::Distribute,
                ]
                .iter()
                .any(|keyword| self.is_at(at, *keyword)))
    }
}
