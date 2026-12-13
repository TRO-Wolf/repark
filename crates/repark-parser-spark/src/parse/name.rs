use repark_error::{Condition, Error};

use crate::keyword::Keyword;
use crate::options::LexOptions;
use crate::parse::Parser;
use crate::token::TokenKind;
use crate::value::{identifier_value, string_value};

impl Parser<'_> {
    pub(crate) fn keyword_is_word(&self, keyword: Keyword) -> bool {
        if self.options().words.reserved_keywords {
            !keyword.reservation().reserved_under_ansi
        } else {
            true
        }
    }

    pub(crate) fn is_word_at(&self, ahead: usize) -> bool {
        let kind = self.kind_at(ahead);
        if let TokenKind::Keyword(keyword) = kind {
            return self.keyword_is_word(keyword);
        }
        kind == TokenKind::Identifier
            || kind == TokenKind::BackQuoted
            || (kind == TokenKind::DoubleQuoted && self.options().words.double_quoted_identifiers)
    }

    pub(crate) fn is_identifier_literal_at(&self, ahead: usize) -> bool {
        !self.options().identifier_clause_only
            && self.is_at(ahead, Keyword::Identifier)
            && self.kind_at(ahead + 1) == TokenKind::LeftParen
            && self.is_string_at(ahead + 2)
    }

    pub(crate) fn is_string_at(&self, ahead: usize) -> bool {
        let kind = self.kind_at(ahead);
        kind == TokenKind::String
            || (kind == TokenKind::DoubleQuoted && !self.options().words.double_quoted_identifiers)
    }

    pub(crate) fn word(&mut self) -> Result<String, Error> {
        if !self.is_word_at(0) {
            return Err(self.syntax_error());
        }
        let token = self.bump();
        let text = self.text_of(token);
        if token.kind == TokenKind::BackQuoted || token.kind == TokenKind::DoubleQuoted {
            Ok(identifier_value(text))
        } else {
            Ok(text.to_string())
        }
    }

    pub(crate) fn string_literal(&mut self) -> Result<String, Error> {
        if !self.is_string_at(0) {
            return Err(self.syntax_error());
        }
        let mut out = String::new();
        while self.is_string_at(0) {
            let token = self.bump();
            out.push_str(&string_value(self.text_of(token), &self.options().words));
        }
        Ok(out)
    }

    pub(crate) fn single_string(&mut self) -> Result<String, Error> {
        if !self.is_string_at(0) {
            return Err(self.syntax_error());
        }
        let token = self.bump();
        Ok(string_value(self.text_of(token), &LexOptions::default()))
    }

    pub(crate) fn unescaped_string(&mut self) -> Result<String, Error> {
        if !self.is_string_at(0) {
            return Err(self.syntax_error());
        }
        let mut out = String::new();
        while self.is_string_at(0) {
            let token = self.bump();
            out.push_str(&string_value(self.text_of(token), &LexOptions::default()));
        }
        Ok(out)
    }

    pub(crate) fn identifier_parts(&mut self) -> Result<Vec<String>, Error> {
        if self.is_identifier_literal_at(0) {
            self.bump();
            self.bump();
            let start = self.at;
            let value = self.unescaped_string()?;
            self.expect(TokenKind::RightParen)?;
            let options = self.options().clone();
            return crate::parse::parse_multipart_identifier(&value, &options).map_err(|error| {
                if error.condition() == Condition::ParseSyntaxError {
                    self.error_from(start, Condition::ParseSyntaxError, &parameters(&error))
                } else {
                    error
                }
            });
        }
        let token = self.token();
        let word = self.word()?;
        let plain = |c: char| c.is_ascii_alphanumeric() || c == '_';
        let unquoted = matches!(token.kind, TokenKind::Identifier | TokenKind::Keyword(_));
        if unquoted && !word.chars().all(plain) {
            return Err(self.error_at(token, Condition::InvalidIdentifier, &[("ident", word)]));
        }
        Ok(vec![word])
    }

    pub(crate) fn identifier(&mut self) -> Result<String, Error> {
        let start = self.at;
        let mut parts = self.identifier_parts()?;
        if parts.len() > 1 {
            return Err(self.built_error(
                start,
                Condition::IdentifierTooManyNameParts,
                &[("identifier", quoted(&parts)), ("limit", "1".to_string())],
            ));
        }
        Ok(parts.pop().unwrap_or_default())
    }

    pub(crate) fn error_capturing_identifier(&mut self) -> Result<Vec<String>, Error> {
        let start = self.at;
        let parts = self.identifier_parts()?;
        self.note_last_minus();
        if self.kind() == TokenKind::Minus && self.is_word_at(1) {
            let minus = self.token();
            while self.kind() == TokenKind::Minus && self.is_word_at(1) {
                self.bump();
                self.word()?;
            }
            let shown = self.source_from(start).to_string();
            if self.type_entry != super::datatype::TypeEntry::Off
                && let Some(after) = self.integer_list_end(self.at)
                && self.token_at(after).kind != TokenKind::End
            {
                self.at = after;
                return Err(self.syntax_error());
            }
            return Err(self.error_at(minus, Condition::InvalidIdentifier, &[("ident", shown)]));
        }
        Ok(parts)
    }

    fn integer_list_end(&self, from: usize) -> Option<usize> {
        if self.token_at(from).kind != TokenKind::LeftParen {
            return None;
        }
        let mut at = from;
        loop {
            if self.token_at(at + 1).kind != TokenKind::Integer {
                return None;
            }
            at += 2;
            let next = self.token_at(at).kind;
            if next == TokenKind::RightParen {
                return Some(at + 1);
            }
            if next != TokenKind::Comma {
                return None;
            }
        }
    }

    fn note_last_minus(&mut self) {
        if self.kind() == TokenKind::Minus && self.kind_at(1) == TokenKind::End {
            self.peek_end();
        }
    }

    pub(crate) fn field_name(&mut self) -> Result<String, Error> {
        let start = self.at;
        let mut parts = self.identifier_parts()?;
        self.note_last_minus();
        if self.kind() == TokenKind::Minus && self.is_word_at(1) {
            let minus = self.token();
            while self.kind() == TokenKind::Minus && self.is_word_at(1) {
                self.bump();
                self.word()?;
            }
            let shown = self.source_from(start).to_string();
            let error = self.error_at(minus, Condition::InvalidIdentifier, &[("ident", shown)]);
            self.note_dashed(error);
        }
        if parts.len() > 1 {
            return Err(self.built_error(
                start,
                Condition::IdentifierTooManyNameParts,
                &[("identifier", quoted(&parts)), ("limit", "1".to_string())],
            ));
        }
        Ok(parts.pop().unwrap_or_default())
    }

    pub(crate) fn single_name(&mut self) -> Result<String, Error> {
        let start = self.at;
        let mut parts = self.error_capturing_identifier()?;
        if parts.len() > 1 {
            return Err(self.built_error(
                start,
                Condition::IdentifierTooManyNameParts,
                &[("identifier", quoted(&parts)), ("limit", "1".to_string())],
            ));
        }
        Ok(parts.pop().unwrap_or_default())
    }

    pub(crate) fn multipart_identifier(&mut self) -> Result<Vec<String>, Error> {
        let mut parts = self.error_capturing_identifier()?;
        while self.kind() == TokenKind::Dot
            && (!self.name_ends_at_dot
                || self.is_word_at(1)
                || self.kind_at(1) == TokenKind::DoubleQuoted)
        {
            self.bump();
            parts.extend(self.error_capturing_identifier()?);
        }
        Ok(parts)
    }

    pub(crate) fn fixed_name<T>(
        &mut self,
        read: impl FnOnce(&mut Self) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let before = self.name_ends_at_dot;
        self.name_ends_at_dot = true;
        let read = read(self);
        self.name_ends_at_dot = before;
        read
    }

    pub(crate) fn two_part_identifier(&mut self) -> Result<Vec<String>, Error> {
        let mut parts = vec![self.single_name()?];
        if self.eat(TokenKind::Dot) {
            parts.push(self.single_name()?);
        }
        Ok(parts)
    }

    pub(crate) fn simple_identifier(&mut self) -> Result<String, Error> {
        self.word()
    }
}

pub(crate) fn quoted(parts: &[String]) -> String {
    parts
        .iter()
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}

fn parameters(error: &Error) -> Vec<(&'static str, String)> {
    error
        .parameters()
        .map(|(name, value)| (name, value.to_string()))
        .collect()
}
