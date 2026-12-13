use std::sync::Arc;

use repark_error::{Condition, Error, QueryContext, Span};

use crate::keyword::Keyword;
use crate::token::{Channel, Token, TokenKind};

mod letters;

use letters::is_letter;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lexed {
    tokens: Vec<Token>,
    unclosed_comment: Option<(Span, Error)>,
}

impl Lexed {
    #[must_use]
    pub fn tokens(&self) -> &[Token] {
        &self.tokens
    }

    pub fn visible(&self) -> impl Iterator<Item = &Token> {
        self.tokens
            .iter()
            .filter(|token| token.channel() == Channel::Default)
    }

    #[must_use]
    pub fn unclosed_comment(&self) -> Option<&Error> {
        self.unclosed_comment.as_ref().map(|(_, error)| error)
    }

    #[must_use]
    pub fn unclosed_comment_span(&self) -> Option<Span> {
        self.unclosed_comment.as_ref().map(|(span, _)| *span)
    }
}

#[must_use]
pub fn tokenize(text: &str) -> Lexed {
    let characters: Vec<char> = text.chars().collect();
    let mut scanner = Scanner {
        characters: &characters,
        position: 0,
        byte: 0,
        line: 1,
        column: 0,
        type_nesting: 0,
        unclosed: false,
        tokens: Vec::new(),
    };
    while scanner.position < characters.len() {
        let (kind, length) = scanner.next_token();
        scanner.emit(kind, length.max(1));
    }
    scanner.emit(TokenKind::End, 0);
    let unclosed_comment = if scanner.unclosed {
        scanner
            .tokens
            .iter()
            .rev()
            .nth(1)
            .map(|token| (token.span, unclosed_comment_error(text)))
    } else {
        None
    };
    Lexed {
        tokens: scanner.tokens,
        unclosed_comment,
    }
}

fn unclosed_comment_error(text: &str) -> Error {
    Error::new(
        Condition::UnclosedBracketedComment,
        Vec::<(&str, String)>::new(),
    )
    .unwrap_or_else(Error::from)
    .with_context(QueryContext::Command(Arc::from(text)))
}

struct Scanner<'a> {
    characters: &'a [char],
    position: usize,
    byte: usize,
    line: usize,
    column: usize,
    type_nesting: usize,
    unclosed: bool,
    tokens: Vec<Token>,
}

fn fold(character: char) -> char {
    match character {
        '\u{131}' => 'I',
        '\u{17f}' => 'S',
        other => other.to_ascii_uppercase(),
    }
}

fn is_word(character: char) -> bool {
    character.is_ascii_digit() || character == '_' || is_letter(character)
}

fn is_uri(character: char) -> bool {
    is_word(character) || matches!(character, '/' | '-' | '.' | '?' | '=' | '&' | '#' | '%')
}

fn is_space(character: char) -> bool {
    matches!(
        character,
        ' ' | '\t' | '\n' | '\u{c}' | '\r' | '\u{b}' | '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}' | '\u{2028}' | '\u{202f}' | '\u{205f}' | '\u{3000}'
    )
}

fn ends_decimal(next: Option<char>) -> bool {
    next.is_none_or(|character| {
        let folded = fold(character);
        !(folded.is_ascii_uppercase() || folded.is_ascii_digit() || folded == '_')
    })
}

impl Scanner<'_> {
    fn at(&self, offset: usize) -> Option<char> {
        self.characters.get(self.position + offset).copied()
    }

    fn folded(&self, offset: usize) -> Option<char> {
        self.at(offset).map(fold)
    }

    fn starts(&self, offset: usize, expected: &str) -> bool {
        expected
            .chars()
            .enumerate()
            .all(|(index, character)| self.at(offset + index) == Some(character))
    }

    fn run(&self, from: usize, accept: impl Fn(char) -> bool) -> usize {
        let mut length = 0;
        while self.at(from + length).is_some_and(&accept) {
            length += 1;
        }
        length
    }

    fn emit(&mut self, kind: TokenKind, length: usize) {
        let start = self.position;
        let span = Span {
            start,
            stop: if length == 0 {
                start
            } else {
                start + length - 1
            },
            line: self.line,
            column: self.column,
        };
        let byte_start = self.byte;
        for character in self.characters.iter().skip(start).take(length) {
            self.byte += character.len_utf8();
            if *character == '\n' {
                self.line += 1;
                self.column = 0;
            } else {
                self.column += 1;
            }
        }
        self.position += length;
        if let TokenKind::Keyword(Keyword::Array | Keyword::Map | Keyword::Struct) = kind {
            self.type_nesting = self.type_nesting.saturating_add(1);
        } else if kind == TokenKind::Greater {
            self.type_nesting = self.type_nesting.saturating_sub(1);
        }
        self.tokens.push(Token {
            kind,
            span,
            byte_start,
            byte_end: self.byte,
        });
    }

    fn next_token(&mut self) -> (TokenKind, usize) {
        let Some(first) = self.at(0) else {
            return (TokenKind::End, 0);
        };
        let second = self.at(1);
        match first {
            ';' => (TokenKind::Semicolon, 1),
            '(' => (TokenKind::LeftParen, 1),
            ')' => (TokenKind::RightParen, 1),
            ',' => (TokenKind::Comma, 1),
            '[' => (TokenKind::LeftBracket, 1),
            ']' => (TokenKind::RightBracket, 1),
            '+' => (TokenKind::Plus, 1),
            '%' => (TokenKind::Percent, 1),
            '~' => (TokenKind::Tilde, 1),
            '&' => (TokenKind::Ampersand, 1),
            '^' => (TokenKind::Caret, 1),
            '?' => (TokenKind::Question, 1),
            '.' => self.number().unwrap_or((TokenKind::Dot, 1)),
            '!' => match second {
                Some('=') => (TokenKind::BangNotEqual, 2),
                Some('>') => (TokenKind::LessEqual, 2),
                Some('<') => (TokenKind::GreaterEqual, 2),
                Some(_) | None => (TokenKind::Bang, 1),
            },
            '=' => match second {
                Some('=') => (TokenKind::Equal, 2),
                Some('>') => (TokenKind::FatArrow, 2),
                Some(_) | None => (TokenKind::Equal, 1),
            },
            '<' => self.less(),
            '>' => self.greater(),
            '-' => match second {
                Some('-') => (TokenKind::LineComment, self.line_comment()),
                Some('>') => (TokenKind::Arrow, 2),
                Some(_) | None => (TokenKind::Minus, 1),
            },
            '*' => match second {
                Some('/') => (TokenKind::HintEnd, 2),
                Some(_) | None => (TokenKind::Asterisk, 1),
            },
            '/' => self.slash(),
            '|' => match second {
                Some('|') => (TokenKind::Concat, 2),
                Some('>') => (TokenKind::PipeOperator, 2),
                Some(_) | None => (TokenKind::Pipe, 1),
            },
            ':' => match second {
                Some(':') => (TokenKind::DoubleColon, 2),
                Some(_) | None => (TokenKind::Colon, 1),
            },
            '\'' => self.quoted('\'', true, TokenKind::String),
            '"' => self.quoted('"', true, TokenKind::DoubleQuoted),
            '`' => self.quoted('`', false, TokenKind::BackQuoted),
            other if is_space(other) => (TokenKind::Whitespace, self.run(0, is_space)),
            other if is_word(other) => self.word(other),
            _ => (TokenKind::Unrecognized, 1),
        }
    }

    fn less(&self) -> (TokenKind, usize) {
        match (self.at(1), self.at(2)) {
            (Some('='), Some('>')) => (TokenKind::NullSafeEqual, 3),
            (Some('='), _) => (TokenKind::LessEqual, 2),
            (Some('>'), _) => (TokenKind::AngleNotEqual, 2),
            (Some('<'), _) => (TokenKind::ShiftLeft, 2),
            _ => (TokenKind::Less, 1),
        }
    }

    fn greater(&self) -> (TokenKind, usize) {
        let shift = self.type_nesting == 0;
        match (self.at(1), self.at(2)) {
            (Some('>'), Some('>')) if shift => (TokenKind::ShiftRightUnsigned, 3),
            (Some('>'), _) if shift => (TokenKind::ShiftRight, 2),
            (Some('='), _) => (TokenKind::GreaterEqual, 2),
            _ => (TokenKind::Greater, 1),
        }
    }

    fn slash(&mut self) -> (TokenKind, usize) {
        if self.at(1) != Some('*') {
            return (TokenKind::Slash, 1);
        }
        if self.at(2) == Some('+') {
            return (TokenKind::HintStart, 3);
        }
        let mut depth = 1usize;
        let mut index = 2;
        loop {
            match (self.at(index), self.at(index + 1)) {
                (None, _) => {
                    self.unclosed = true;
                    return (TokenKind::BlockComment, index);
                }
                (Some('*'), Some('/')) => {
                    depth -= 1;
                    index += 2;
                    if depth == 0 {
                        return (TokenKind::BlockComment, index);
                    }
                }
                (Some('/'), Some('*')) if self.at(index + 2) != Some('+') => {
                    depth += 1;
                    index += 2;
                }
                _ => index += 1,
            }
        }
    }

    fn line_comment(&self) -> usize {
        let mut index = 2;
        loop {
            match self.at(index) {
                Some('\\') if self.at(index + 1) == Some('\n') => index += 2,
                Some('\r' | '\n') | None => break,
                Some(_) => index += 1,
            }
        }
        if self.at(index) == Some('\r') {
            index += 1;
        }
        if self.at(index) == Some('\n') {
            index += 1;
        }
        index
    }

    fn quoted(&self, quote: char, backslash: bool, kind: TokenKind) -> (TokenKind, usize) {
        match self.closing(1, quote, backslash) {
            Some(length) => (kind, length),
            None => (TokenKind::Unrecognized, 1),
        }
    }

    fn closing(&self, from: usize, quote: char, backslash: bool) -> Option<usize> {
        let mut index = from;
        let mut accepted = None;
        while let Some(character) = self.at(index) {
            if character == '\\' && backslash {
                if self.at(index + 1).is_none() {
                    break;
                }
                index += 2;
            } else if character == quote {
                accepted = Some(index + 1);
                if self.at(index + 1) != Some(quote) {
                    break;
                }
                index += 2;
            } else {
                index += 1;
            }
        }
        accepted
    }

    fn raw_string(&self) -> Option<usize> {
        let quote = self.at(1).filter(|quote| matches!(quote, '\'' | '"'))?;
        let body = self.run(2, |character| character != quote);
        self.at(2 + body).map(|_| 3 + body)
    }

    fn word(&self, first: char) -> (TokenKind, usize) {
        let run = self.run(0, is_word);
        let letters = self.run(0, is_letter);
        let mut best = (TokenKind::Identifier, run);
        if letters > 0 && self.starts(letters, "://") {
            let tail = self.run(letters + 3, is_uri);
            if tail > 0 && letters + 3 + tail > run {
                best = (TokenKind::Identifier, letters + 3 + tail);
            }
        }
        if best.1 == run {
            let word = self
                .characters
                .iter()
                .skip(self.position)
                .take(run)
                .copied();
            if let Some(keyword) = Keyword::lookup(word) {
                best = (TokenKind::Keyword(keyword), run);
            }
        }
        if fold(first) == 'R'
            && let Some(length) = self.raw_string()
            && length >= best.1
        {
            best = (TokenKind::String, length);
        }
        if first.is_ascii_digit()
            && let Some(number) = self.number()
            && number.1 >= best.1
        {
            best = number;
        }
        best
    }

    fn exponent(&self, from: usize) -> Option<usize> {
        if self.folded(from) != Some('E') {
            return None;
        }
        let sign = usize::from(matches!(self.at(from + 1), Some('+' | '-')));
        let digits = self.run(from + 1 + sign, |character| character.is_ascii_digit());
        (digits > 0).then_some(1 + sign + digits)
    }

    fn suffix(&self, from: usize) -> Option<(TokenKind, usize)> {
        match (self.folded(from), self.folded(from + 1)) {
            (Some('F'), _) => Some((TokenKind::FloatNumber, 1)),
            (Some('D'), _) => Some((TokenKind::DoubleNumber, 1)),
            (Some('B'), Some('D')) => Some((TokenKind::BigDecimalNumber, 2)),
            _ => None,
        }
    }

    fn number(&self) -> Option<(TokenKind, usize)> {
        let mut candidates: Vec<(TokenKind, usize)> = Vec::with_capacity(8);
        let digits = self.run(0, |character| character.is_ascii_digit());
        if digits > 0 {
            match self.folded(digits) {
                Some('L') => candidates.push((TokenKind::BigintNumber, digits + 1)),
                Some('S') => candidates.push((TokenKind::SmallintNumber, digits + 1)),
                Some('Y') => candidates.push((TokenKind::TinyintNumber, digits + 1)),
                Some(_) | None => {}
            }
            candidates.push((TokenKind::Integer, digits));
            let exponent = self.exponent(digits).unwrap_or(0);
            if exponent > 0 {
                candidates.push((TokenKind::Exponent, digits + exponent));
            }
            if let Some((kind, length)) = self.suffix(digits + exponent) {
                candidates.push((kind, digits + exponent + length));
            }
        }
        let fraction_start = if digits > 0 && self.at(digits) == Some('.') {
            Some(digits + 1)
        } else if digits == 0 && self.at(0) == Some('.') {
            Some(1)
        } else {
            None
        };
        if let Some(start) = fraction_start {
            let fraction = self.run(start, |character| character.is_ascii_digit());
            if digits > 0 || fraction > 0 {
                self.decimal(start + fraction, &mut candidates);
            }
        }
        let mut best: Option<(TokenKind, usize)> = None;
        for candidate in candidates {
            if best.is_none_or(|chosen| candidate.1 > chosen.1) {
                best = Some(candidate);
            }
        }
        best
    }

    fn decimal(&self, end: usize, candidates: &mut Vec<(TokenKind, usize)>) {
        if ends_decimal(self.at(end)) {
            candidates.push((TokenKind::Decimal, end));
        }
        let exponent = self.exponent(end).unwrap_or(0);
        if exponent > 0 && ends_decimal(self.at(end + exponent)) {
            candidates.push((TokenKind::Exponent, end + exponent));
        }
        if let Some((kind, length)) = self.suffix(end + exponent)
            && ends_decimal(self.at(end + exponent + length))
        {
            candidates.push((kind, end + exponent + length));
        }
    }
}

#[cfg(test)]
mod tests;
