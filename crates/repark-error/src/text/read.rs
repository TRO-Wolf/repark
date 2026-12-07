use std::collections::VecDeque;

use super::doc::radix_16;
use crate::error::Error;

pub const MAX_TEXT_BYTES: usize = 1 << 28;

const AHEAD: usize = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Token {
    Open,
    Close,
    ListOpen,
    ListClose,
    Str(String),
    Atom(String),
}

#[derive(Debug, Clone, Copy)]
struct Place {
    line: usize,
    column: usize,
}

const START: Place = Place { line: 1, column: 1 };

fn refuse(place: Place, message: &str) -> Error {
    Error::internal(format!(
        "stored text, line {}, column {}: {message}",
        place.line, place.column
    ))
}

fn written_escape(code: &str) -> Option<char> {
    let character = char::from_u32(u32::from_str_radix(code, 16).ok()?)?;
    let written = character.is_control()
        && !matches!(character, '\n' | '\t' | '\r')
        && radix_16(u32::from(character)) == code;
    written.then_some(character)
}

fn unquote(body: &str) -> Option<String> {
    let mut value = String::with_capacity(body.len());
    let mut chars = body.chars();
    while let Some(character) = chars.next() {
        let decoded = match character {
            '\\' => match chars.next()? {
                '\\' => '\\',
                '"' => '"',
                'n' => '\n',
                't' => '\t',
                'r' => '\r',
                'u' => {
                    let rest = chars.as_str().strip_prefix('{')?;
                    let (code, after) = rest.split_once('}')?;
                    chars = after.chars();
                    written_escape(code)?
                }
                _ => return None,
            },
            raw if raw.is_control() => return None,
            plain => plain,
        };
        value.push(decoded);
    }
    Some(value)
}

fn place_of(text: &str, at: usize) -> Place {
    let before = text.get(..at).unwrap_or_default();
    let line_start = before.rfind('\n').map_or(0, |newline| newline + 1);
    Place {
        line: 1 + before.matches('\n').count(),
        column: 1 + before.get(line_start..).unwrap_or_default().chars().count(),
    }
}

fn deepest(text: &str, limit: usize) -> Result<usize, Error> {
    let mut depth = 0usize;
    let mut deepest = 0usize;
    let mut quoted = false;
    let mut escaped = false;
    for (at, byte) in text.bytes().enumerate() {
        match (quoted, escaped, byte) {
            (true, true, _) => escaped = false,
            (true, false, b'\\') => escaped = true,
            (true, false, b'"') | (false, _, b'"') => quoted = !quoted,
            (false, _, b'(' | b'[') => {
                depth += 1;
                if depth > limit {
                    return Err(refuse(
                        place_of(text, at),
                        &format!("nested deeper than the limit of {limit} groups"),
                    ));
                }
                deepest = deepest.max(depth);
            }
            (false, _, b')' | b']') => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    Ok(deepest)
}

struct Lexer {
    at: usize,
    place: Place,
}

impl Lexer {
    fn pass(&mut self, word: &str) {
        self.at += word.len();
        self.place.column += word.chars().count();
    }

    fn skip(&mut self, space: &str) {
        self.at += space.len();
        match space.rfind('\n') {
            Some(newline) => {
                self.place.line += space.matches('\n').count();
                self.place.column =
                    1 + space.get(newline + 1..).unwrap_or_default().chars().count();
            }
            None => self.place.column += space.chars().count(),
        }
    }

    fn string_end(text: &str) -> Option<usize> {
        let mut escaped = false;
        for (at, character) in text.char_indices() {
            match character {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => return Some(at),
                _ => {}
            }
        }
        None
    }

    fn next(&mut self, text: &str) -> Result<Option<(Token, Place)>, Error> {
        let rest = text.get(self.at..).unwrap_or_default();
        let token = rest.trim_start();
        if token.len() < rest.len() {
            self.skip(rest.get(..rest.len() - token.len()).unwrap_or_default());
        }
        let place = self.place;
        let found = match token.chars().next() {
            None => return Ok(None),
            Some('(') => Token::Open,
            Some(')') => Token::Close,
            Some('[') => Token::ListOpen,
            Some(']') => Token::ListClose,
            Some('"') => {
                let rest = token.get(1..).unwrap_or_default();
                let end = Self::string_end(rest).ok_or_else(|| refuse(place, "unclosed string"))?;
                let value = unquote(rest.get(..end).unwrap_or_default())
                    .ok_or_else(|| refuse(place, "a string the writer does not write"))?;
                self.pass(token.get(..end + 2).unwrap_or_default());
                return Ok(Some((Token::Str(value), place)));
            }
            Some(_) => {
                let end = token
                    .find(|inner: char| {
                        inner.is_whitespace() || matches!(inner, '(' | ')' | '[' | ']' | '"')
                    })
                    .unwrap_or(token.len());
                let atom = token.get(..end).unwrap_or_default();
                self.pass(atom);
                return Ok(Some((Token::Atom(atom.to_string()), place)));
            }
        };
        self.pass(token.get(..1).unwrap_or_default());
        Ok(Some((found, place)))
    }
}

pub struct Reader {
    text: String,
    lexer: Lexer,
    ahead: VecDeque<(Token, Place)>,
    failed: Option<Error>,
    last: Option<Place>,
    depth: usize,
}

impl Reader {
    pub(super) fn new(text: &str, limit: usize) -> Result<Self, Error> {
        if text.len() > MAX_TEXT_BYTES {
            return Err(refuse(
                START,
                &format!(
                    "a text of {} bytes is longer than the limit of {MAX_TEXT_BYTES} bytes",
                    text.len()
                ),
            ));
        }
        let depth = deepest(text, limit)?;
        let mut reader = Self {
            text: text.to_string(),
            lexer: Lexer {
                at: 0,
                place: START,
            },
            ahead: VecDeque::with_capacity(AHEAD),
            failed: None,
            last: None,
            depth,
        };
        reader.fill();
        Ok(reader)
    }

    fn fill(&mut self) {
        while self.ahead.len() < AHEAD && self.failed.is_none() {
            match self.lexer.next(&self.text) {
                Ok(Some(token)) => self.ahead.push_back(token),
                Ok(None) => break,
                Err(error) => self.failed = Some(error),
            }
        }
    }

    fn take(&mut self) -> Option<Token> {
        let (token, place) = self.ahead.pop_front()?;
        self.last = Some(place);
        self.fill();
        Some(token)
    }

    pub(super) fn depth(&self) -> usize {
        self.depth
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> usize {
        let tokens: usize = self
            .ahead
            .iter()
            .map(|(token, _)| match token {
                Token::Str(value) | Token::Atom(value) => value.capacity(),
                Token::Open | Token::Close | Token::ListOpen | Token::ListClose => 0,
            })
            .sum();
        self.text.capacity()
            + tokens
            + self.ahead.capacity() * std::mem::size_of::<(Token, Place)>()
    }

    #[must_use]
    pub fn error(&self, message: &str) -> Error {
        let place = self
            .last
            .or_else(|| self.ahead.front().map(|(_, place)| *place))
            .unwrap_or(self.lexer.place);
        refuse(place, message)
    }

    #[must_use]
    pub fn peek(&self) -> Option<&Token> {
        self.ahead.front().map(|(token, _)| token)
    }

    #[must_use]
    pub fn peek_tag(&self) -> Option<String> {
        match (self.peek(), self.ahead.get(1)) {
            (Some(Token::Open), Some((Token::Atom(tag), _))) => Some(tag.clone()),
            (Some(_) | None, _) => None,
        }
    }

    fn next(&mut self) -> Result<Token, Error> {
        match self.take() {
            Some(token) => Ok(token),
            None => Err(self
                .failed
                .clone()
                .unwrap_or_else(|| refuse(self.lexer.place, "the text ends early"))),
        }
    }

    pub fn expect(&mut self, wanted: &Token) -> Result<(), Error> {
        let token = self.next()?;
        if &token == wanted {
            Ok(())
        } else {
            Err(self.error(&format!("expected {wanted:?}, found {token:?}")))
        }
    }

    pub fn atom(&mut self) -> Result<String, Error> {
        match self.next()? {
            Token::Atom(atom) => Ok(atom),
            other @ (Token::Open
            | Token::Close
            | Token::ListOpen
            | Token::ListClose
            | Token::Str(_)) => Err(self.error(&format!("expected a word, found {other:?}"))),
        }
    }

    pub fn string(&mut self) -> Result<String, Error> {
        match self.next()? {
            Token::Str(value) => Ok(value),
            other @ (Token::Open
            | Token::Close
            | Token::ListOpen
            | Token::ListClose
            | Token::Atom(_)) => Err(self.error(&format!("expected a string, found {other:?}"))),
        }
    }

    pub fn open(&mut self, tag: &str) -> Result<(), Error> {
        self.expect(&Token::Open)?;
        let found = self.atom()?;
        if found == tag {
            Ok(())
        } else {
            Err(self.error(&format!("expected ({tag}, found ({found}")))
        }
    }

    pub fn open_any(&mut self) -> Result<String, Error> {
        self.expect(&Token::Open)?;
        self.atom()
    }

    pub fn close(&mut self) -> Result<(), Error> {
        self.expect(&Token::Close)
    }

    pub fn field(&mut self, name: &str) -> Result<(), Error> {
        let found = self.atom()?;
        if found.strip_prefix(':') == Some(name) {
            Ok(())
        } else {
            Err(self.error(&format!("expected field :{name}, found {found}")))
        }
    }

    pub fn is_none(&mut self) -> bool {
        if let Some(Token::Atom(atom)) = self.peek()
            && atom == "-"
        {
            self.take();
            return true;
        }
        false
    }

    pub fn list_end(&mut self) -> bool {
        if let Some(Token::ListClose) = self.peek() {
            self.take();
            return true;
        }
        false
    }

    pub(super) fn finish(&self) -> Result<(), Error> {
        match (self.ahead.front(), &self.failed) {
            (Some((_, place)), _) => Err(refuse(*place, "text follows the end of the value")),
            (None, Some(error)) => Err(error.clone()),
            (None, None) => Ok(()),
        }
    }
}
