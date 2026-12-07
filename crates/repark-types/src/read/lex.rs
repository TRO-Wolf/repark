use crate::failure::{Condition, TypeError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Tok {
    Word(String),
    Int(String),
    Number(String),
    Quoted(String),
    Text(String),
    Lt,
    Gt,
    Neq,
    Comma,
    Colon,
    DoubleColon,
    LParen,
    RParen,
    Dot,
    Bang,
    Minus,
    Other(char),
}

pub(super) struct Lexed {
    pub(super) tokens: Vec<Tok>,
    pub(super) unclosed_comment: bool,
}

const SPACES: &[char] = &[
    ' ', '\t', '\n', '\u{c}', '\r', '\u{b}', '\u{a0}', '\u{1680}', '\u{2000}', '\u{2001}',
    '\u{2002}', '\u{2003}', '\u{2004}', '\u{2005}', '\u{2006}', '\u{2007}', '\u{2008}', '\u{2009}',
    '\u{200a}', '\u{2028}', '\u{202f}', '\u{205f}', '\u{3000}',
];

fn is_word_char(c: char) -> bool {
    c.is_alphabetic() || c.is_ascii_digit() || c == '_'
}

fn syntax() -> TypeError {
    TypeError::new(Condition::ParseSyntaxError)
}

struct Lexer {
    chars: Vec<char>,
    at: usize,
}

impl Lexer {
    fn peek(&self, ahead: usize) -> Option<char> {
        self.chars.get(self.at + ahead).copied()
    }

    fn line_comment(&mut self) {
        while let Some(c) = self.peek(0) {
            if c == '\\' && self.peek(1) == Some('\n') {
                self.at += 2;
                continue;
            }
            self.at += 1;
            if c == '\n' {
                return;
            }
        }
    }

    fn block_comment(&mut self) -> bool {
        self.at += 2;
        let mut depth = 1usize;
        while let Some(c) = self.peek(0) {
            if c == '/' && self.peek(1) == Some('*') && self.peek(2) != Some('+') {
                depth += 1;
                self.at += 2;
            } else if c == '*' && self.peek(1) == Some('/') {
                depth -= 1;
                self.at += 2;
                if depth == 0 {
                    return true;
                }
            } else {
                self.at += 1;
            }
        }
        false
    }

    fn quoted(&mut self, quote: char, doubled: bool, escapes: bool) -> Result<String, TypeError> {
        let start = self.at;
        self.at += 1;
        loop {
            let c = self.peek(0).ok_or_else(syntax)?;
            if escapes && c == '\\' {
                if self.peek(1).is_none() {
                    return Err(syntax());
                }
                self.at += 2;
            } else if c == quote {
                if doubled && self.peek(1) == Some(quote) {
                    self.at += 2;
                } else {
                    self.at += 1;
                    return Ok(self.chars[start..self.at].iter().collect());
                }
            } else {
                self.at += 1;
            }
        }
    }

    fn word(&mut self) -> Tok {
        let start = self.at;
        while self.peek(0).is_some_and(is_word_char) {
            self.at += 1;
        }
        let word: String = self.chars[start..self.at].iter().collect();
        classify_word(word)
    }

    fn number_with_dot(&mut self) -> Tok {
        let start = self.at;
        self.at += 1;
        while self.peek(0).is_some_and(is_word_char) {
            self.at += 1;
        }
        Tok::Number(self.chars[start..self.at].iter().collect())
    }

    fn symbol(&mut self, c: char) -> Tok {
        let next = self.peek(1);
        let (tok, width) = match (c, next) {
            ('<', Some('>')) => (Tok::Neq, 2),
            ('<', _) => (Tok::Lt, 1),
            ('>', _) => (Tok::Gt, 1),
            (':', Some(':')) => (Tok::DoubleColon, 2),
            (':', _) => (Tok::Colon, 1),
            (',', _) => (Tok::Comma, 1),
            ('(', _) => (Tok::LParen, 1),
            (')', _) => (Tok::RParen, 1),
            ('.', _) => (Tok::Dot, 1),
            ('!', _) => (Tok::Bang, 1),
            ('-', _) => (Tok::Minus, 1),
            (other, _) => (Tok::Other(other), 1),
        };
        self.at += width;
        tok
    }

    fn run(mut self) -> Result<Lexed, TypeError> {
        let mut tokens = Vec::new();
        while let Some(c) = self.peek(0) {
            let next = self.peek(1);
            if SPACES.contains(&c) {
                self.at += 1;
            } else if c == '-' && next == Some('-') {
                self.line_comment();
            } else if c == '/' && next == Some('*') && self.peek(2) == Some('+') {
                self.at += 3;
                tokens.push(Tok::Other('+'));
            } else if c == '/' && next == Some('*') {
                if !self.block_comment() {
                    return Ok(Lexed {
                        tokens,
                        unclosed_comment: true,
                    });
                }
            } else if c == '`' {
                let raw = self.quoted('`', true, false)?;
                tokens.push(Tok::Quoted(unquote_backticks(&raw)));
            } else if (c == 'r' || c == 'R') && (next == Some('\'') || next == Some('"')) {
                self.at += 1;
                let quote = next.unwrap_or('\'');
                let raw = self.quoted(quote, false, false)?;
                tokens.push(Tok::Text(strip_quotes(&raw)));
            } else if c == '\'' {
                let raw = self.quoted('\'', true, true)?;
                tokens.push(Tok::Text(unescape(&raw, '\'')));
            } else if c == '"' {
                let raw = self.quoted('"', true, true)?;
                tokens.push(Tok::Text(unescape(&raw, '"')));
            } else if is_word_char(c) {
                let tok = self.word();
                if matches!(tok, Tok::Int(_)) && self.peek(0) == Some('.') {
                    let Tok::Int(digits) = tok else { continue };
                    let Tok::Number(rest) = self.number_with_dot() else {
                        continue;
                    };
                    tokens.push(Tok::Number(digits + &rest));
                } else {
                    tokens.push(tok);
                }
            } else if c == '.' && next.is_some_and(|d| d.is_ascii_digit()) {
                tokens.push(self.number_with_dot());
            } else {
                tokens.push(self.symbol(c));
            }
        }
        Ok(Lexed {
            tokens,
            unclosed_comment: false,
        })
    }
}

fn classify_word(word: String) -> Tok {
    if word.chars().all(|c| c.is_ascii_digit()) {
        return Tok::Int(word);
    }
    let upper = word.to_ascii_uppercase();
    let digits = upper.chars().take_while(char::is_ascii_digit).count();
    if digits == 0 {
        return Tok::Word(word);
    }
    let rest = &upper[digits..];
    let exponent = |s: &str| -> usize {
        let Some(tail) = s.strip_prefix('E') else {
            return 0;
        };
        let body = tail.trim_start_matches(['+', '-']);
        let count = body.chars().take_while(char::is_ascii_digit).count();
        if count == 0 {
            0
        } else {
            1 + (tail.len() - body.len()) + count
        }
    };
    let after_exp = &rest[exponent(rest)..];
    let literal = matches!(rest, "L" | "S" | "Y")
        || matches!(after_exp, "" | "F" | "D" | "BD") && after_exp.len() < rest.len()
        || matches!(rest, "F" | "D" | "BD");
    if literal {
        Tok::Number(word)
    } else {
        Tok::Word(word)
    }
}

fn unquote_backticks(raw: &str) -> String {
    strip_quotes(raw).replace("``", "`")
}

fn strip_quotes(raw: &str) -> String {
    let mut chars = raw.chars();
    chars.next();
    chars.next_back();
    chars.collect()
}

fn escaped(c: char, out: &mut String) {
    match c {
        '0' => out.push('\u{0}'),
        'b' => out.push('\u{8}'),
        'n' => out.push('\n'),
        'r' => out.push('\r'),
        't' => out.push('\t'),
        'Z' => out.push('\u{1a}'),
        '%' => out.push_str("\\%"),
        '_' => out.push_str("\\_"),
        other => out.push(other),
    }
}

fn hex_run(chars: &[char], from: usize, len: usize) -> Option<u32> {
    let slice = chars.get(from..from + len)?;
    if !slice.iter().all(char::is_ascii_hexdigit) {
        return None;
    }
    u32::from_str_radix(&slice.iter().collect::<String>(), 16).ok()
}

fn octal_run(chars: &[char], from: usize) -> Option<u32> {
    let slice = chars.get(from..from + 3)?;
    let ok = matches!(slice[0], '0' | '1') && slice[1..].iter().all(|c| ('0'..='7').contains(c));
    if !ok {
        return None;
    }
    u32::from_str_radix(&slice.iter().collect::<String>(), 8).ok()
}

fn unescape(raw: &str, quote: char) -> String {
    let all: Vec<char> = raw.chars().collect();
    let end = all.len().saturating_sub(1);
    let mut out = String::new();
    let mut i = 1;
    while i < end {
        let c = all[i];
        if c == quote && i + 1 < end && all[i + 1] == quote {
            out.push(quote);
            i += 2;
        } else if c != '\\' || i + 1 == end {
            out.push(c);
            i += 1;
        } else {
            i += 1;
            let after = all[i];
            if let (Some(code), true) = (hex_run(&all, i + 1, 4), after == 'u' && i + 5 <= end) {
                out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
                i += 5;
            } else if let (Some(code), true) =
                (hex_run(&all, i + 1, 8), after == 'U' && i + 9 <= end)
            {
                out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
                i += 9;
            } else if let (Some(code), true) = (octal_run(&all, i), i + 3 <= end) {
                out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
                i += 3;
            } else {
                escaped(after, &mut out);
                i += 1;
            }
        }
    }
    out
}

pub(super) fn lex(text: &str) -> Result<Lexed, TypeError> {
    Lexer {
        chars: text.chars().collect(),
        at: 0,
    }
    .run()
}
