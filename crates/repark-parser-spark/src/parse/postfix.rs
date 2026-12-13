use repark_error::Error;
use repark_plan_spec::{CastMode, ExprKind, Name};
use repark_types::Scalar;

use crate::keyword::Keyword;
use crate::parse::call::literal;
use crate::parse::expression::node;
use crate::parse::refuse;
use crate::parse::special::cast_node;
use crate::parse::{Node, Parser};
use crate::token::TokenKind;

const SUBSCRIPT_WEIGHT: usize = 1;
const POSTFIX_WEIGHT: usize = 1;

impl Parser<'_> {
    pub(crate) fn postfix_follows(&self) -> bool {
        let kind = self.kind();
        (self.is(Keyword::Collate) && self.word_operator_at(0))
            || kind == TokenKind::DoubleColon
            || kind == TokenKind::Colon
            || kind == TokenKind::LeftBracket
            || kind == TokenKind::Dot
    }

    pub(crate) fn postfix(&mut self, start: usize, head: Node) -> Result<Node, Error> {
        let mut expr = head;
        let mut charged = 0;
        let result = loop {
            let here = (self.is(Keyword::Collate) && self.word_operator_at(0))
                || self.kind() == TokenKind::DoubleColon
                || (self.kind() == TokenKind::Colon && self.path_starts_at(1))
                || self.kind() == TokenKind::LeftBracket
                || (self.kind() == TokenKind::Dot
                    && (self.is_word_at(1) || self.kind_at(1) == TokenKind::DoubleQuoted));
            if !here {
                break Ok(expr);
            }
            let weight = if self.kind() == TokenKind::Colon {
                2 * POSTFIX_WEIGHT
            } else {
                POSTFIX_WEIGHT
            };
            charged += weight;
            if !self.enter(weight) {
                break Err(refuse::too_deep());
            }
            match self.postfix_step(start, expr) {
                Ok(next) => expr = next,
                Err(error) => break Err(error),
            }
        };
        self.leave(charged);
        result
    }

    fn postfix_step(&mut self, start: usize, expr: Node) -> Result<Node, Error> {
        if self.is(Keyword::Collate) && self.word_operator_at(0) {
            self.collate(start, expr)
        } else if self.kind() == TokenKind::DoubleColon {
            self.colon_cast(start, expr)
        } else if self.kind() == TokenKind::Colon {
            self.bump();
            self.semi_structured(start, expr)
        } else if self.kind() == TokenKind::LeftBracket {
            self.subscript(start, expr)
        } else {
            self.field(start, expr)
        }
    }

    pub(crate) fn collate(&mut self, start: usize, value: Node) -> Result<Node, Error> {
        self.bump();
        let collation = self.multipart_identifier()?;
        let last = collation.last().cloned().unwrap_or_default();
        if !self.options().trim_collations && last.to_uppercase().contains("TRIM") {
            let error = refuse::trim_collation();
            self.defer(error);
        }
        Ok(node(
            self.origin_from(start),
            ExprKind::Collate { value, collation },
        ))
    }

    pub(crate) fn colon_cast(&mut self, start: usize, value: Node) -> Result<Node, Error> {
        self.bump();
        let to = self.cast_type()?;
        let origin = self.origin_from(start);
        let mut value = value;
        self.adopt_value(&origin, &mut value);
        Ok(cast_node(origin, value, to, CastMode::Default))
    }

    pub(crate) fn subscript(&mut self, start: usize, value: Node) -> Result<Node, Error> {
        self.bump();
        let key = if self.enter(SUBSCRIPT_WEIGHT) {
            self.value_expression(0)
        } else {
            Err(refuse::too_deep())
        };
        self.leave(SUBSCRIPT_WEIGHT);
        let key = key?;
        self.require(TokenKind::RightBracket)?;
        Ok(node(
            self.origin_from(start),
            ExprKind::Extract { value, key },
        ))
    }

    pub(crate) fn field(&mut self, start: usize, base: Node) -> Result<Node, Error> {
        self.bump();
        let field_token = self.token();
        let field = self.identifier()?;
        Ok(self.dereference(start, base, field, field_token))
    }

    pub(crate) fn dereference(
        &self,
        start: usize,
        base: Node,
        field: String,
        field_token: crate::token::Token,
    ) -> Node {
        let origin = self.origin_from(start);
        if let ExprKind::Column {
            name: Name::Parts(parts),
            plan_id,
            metadata,
        } = base.kind
        {
            let raw = self.text_of(field_token);
            if let Some(regex) = self.regex_column(raw) {
                return node(
                    origin,
                    ExprKind::Regex {
                        pattern: regex,
                        table: Some(parts.join(".")),
                        plan_id: None,
                    },
                );
            }
            let mut parts = parts;
            parts.push(field);
            return node(
                origin,
                ExprKind::Column {
                    name: Name::Parts(parts),
                    plan_id,
                    metadata,
                },
            );
        }
        let key = literal(origin.clone(), Scalar::string(field));
        node(origin, ExprKind::Extract { value: base, key })
    }

    pub(crate) fn regex_column(&self, raw: &str) -> Option<String> {
        if !self.options().quoted_regex_columns || self.named_depth == 0 {
            return None;
        }
        let inner = raw.strip_prefix('`')?.strip_suffix('`')?;
        inner
            .chars()
            .any(|c| !c.is_alphanumeric() && c != '_')
            .then(|| inner.to_string())
    }

    pub(crate) fn path_starts_at(&self, ahead: usize) -> bool {
        self.is_word_at(ahead)
            || self.kind_at(ahead) == TokenKind::BackQuoted
            || self.kind_at(ahead) == TokenKind::LeftBracket
    }

    pub(crate) fn semi_structured(&mut self, start: usize, value: Node) -> Result<Node, Error> {
        let path_start = self.at;
        let mut first = true;
        loop {
            if self.kind() == TokenKind::LeftBracket {
                self.bump();
                if self.is_string_at(0) {
                    self.string_literal()?;
                } else if self.kind() == TokenKind::Integer || (!first && self.is_word_at(0)) {
                    self.bump();
                } else {
                    return Err(self.syntax_error());
                }
                self.expect(TokenKind::RightBracket)?;
            } else if first {
                self.word()?;
            } else if self.kind() == TokenKind::Dot && self.is_word_at(1) {
                self.bump();
                self.word()?;
            } else {
                break;
            }
            first = false;
        }
        let mut field = String::new();
        for index in path_start..self.at {
            let token = self.token_at(index);
            let text = self.text_of(token);
            if token.kind == TokenKind::BackQuoted {
                field.push_str(&crate::value::identifier_value(text));
            } else {
                field.push_str(text);
            }
        }
        let path = if field.starts_with('[') {
            format!("${field}")
        } else {
            format!("$.{field}")
        };
        let alias = refuse::json_path_alias(self, path_start, &path)?;
        let origin = self.origin_from(start);
        let extracted = node(origin.clone(), ExprKind::SemiStructured { value, path });
        Ok(match alias {
            Some(name) => node(
                origin,
                ExprKind::Alias {
                    value: extracted,
                    names: vec![name],
                    metadata: repark_types::Metadata::new(),
                },
            ),
            None => extracted,
        })
    }
}
