use super::letters::is_letter;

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
    HintEnd,
    Op(&'static str),
    Other(char),
}

impl Tok {
    pub(super) fn shown(&self) -> String {
        let text = match self {
            Tok::Word(text) | Tok::Int(text) | Tok::Number(text) => text.clone(),
            Tok::Quoted(text) => format!("`{}`", text.replace('`', "``")),
            Tok::Text(text) => format!("'{text}'"),
            Tok::Lt => "<".to_string(),
            Tok::Gt => ">".to_string(),
            Tok::Neq => "<>".to_string(),
            Tok::Comma => ",".to_string(),
            Tok::Colon => ":".to_string(),
            Tok::DoubleColon => "::".to_string(),
            Tok::LParen => "(".to_string(),
            Tok::RParen => ")".to_string(),
            Tok::Dot => ".".to_string(),
            Tok::Bang => "!".to_string(),
            Tok::Minus => "-".to_string(),
            Tok::HintEnd => "*/".to_string(),
            Tok::Op(text) => (*text).to_string(),
            Tok::Other(c) => c.to_string(),
        };
        format!("'{text}'")
    }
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
    c.is_ascii_digit() || c == '_' || is_letter(c)
}

fn is_uri_char(c: char) -> bool {
    is_word_char(c) || matches!(c, '/' | '-' | '.' | '?' | '=' | '&' | '#' | '%')
}

struct Lexer {
    chars: Vec<char>,
    at: usize,
    complex: usize,
}

impl Lexer {
    fn peek(&self, ahead: usize) -> Option<char> {
        self.chars.get(self.at.saturating_add(ahead)).copied()
    }

    fn slice(&self, from: usize, to: usize) -> String {
        self.chars
            .get(from..to)
            .unwrap_or_default()
            .iter()
            .collect()
    }

    fn line_comment(&mut self) {
        self.at += 2;
        loop {
            match self.peek(0) {
                Some('\\') if self.peek(1) == Some('\n') => self.at += 2,
                Some('\r' | '\n') | None => break,
                Some(_) => self.at += 1,
            }
        }
        if self.peek(0) == Some('\r') {
            self.at += 1;
        }
        if self.peek(0) == Some('\n') {
            self.at += 1;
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

    fn quoted(&mut self, quote: char, doubled: bool, escapes: bool) -> Option<String> {
        let start = self.at;
        let mut closed_before: Option<usize> = None;
        self.at += 1;
        loop {
            let Some(c) = self.peek(0) else {
                let end = closed_before?;
                self.at = end;
                return Some(self.slice(start, end));
            };
            if escapes && c == '\\' && self.peek(1).is_some() {
                self.at += 2;
            } else if escapes && c == '\\' {
                self.at += 1;
            } else if c == quote {
                if doubled && self.peek(1) == Some(quote) {
                    closed_before = Some(self.at + 1);
                    self.at += 2;
                } else {
                    self.at += 1;
                    return Some(self.slice(start, self.at));
                }
            } else {
                self.at += 1;
            }
        }
    }

    fn run(&self, from: usize, accept: fn(char) -> bool) -> usize {
        self.chars
            .get(from..)
            .unwrap_or_default()
            .iter()
            .take_while(|c| accept(**c))
            .count()
    }

    fn word(&mut self) -> Tok {
        let start = self.at;
        let run = self.run(start, is_word_char);
        let letters = self.run(start, is_letter);
        let mut length = run;
        let scheme = start + letters;
        if letters > 0 && self.chars.get(scheme..scheme + 3) == Some(&[':', '/', '/']) {
            let tail = self.run(scheme + 3, is_uri_char);
            if tail > 0 && letters + 3 + tail > run {
                length = letters + 3 + tail;
            }
        }
        self.at = start + length;
        let word = self.slice(start, self.at);
        if length == run {
            classify_word(word)
        } else {
            Tok::Word(word)
        }
    }

    fn number_with_dot(&mut self) -> Tok {
        let start = self.at;
        self.at += 1;
        self.at += self.run(self.at, is_word_char);
        Tok::Number(self.slice(start, self.at))
    }

    fn starts(&self, text: &str) -> bool {
        (self.at..)
            .zip(text.chars())
            .all(|(at, expected)| self.chars.get(at) == Some(&expected))
    }

    fn symbol(&mut self, c: char) -> Tok {
        if self.complex == 0 {
            for shift in [">>>", ">>"] {
                if self.starts(shift) {
                    self.at += shift.len();
                    return Tok::Op(shift);
                }
            }
        }
        for op in [
            "<=>", "->", "=>", "||", "|>", "!=", "==", "<=", ">=", "<<", "!<", "!>",
        ] {
            if self.starts(op) {
                self.at += op.chars().count();
                return Tok::Op(op);
            }
        }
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
            ('*', Some('/')) => (Tok::HintEnd, 2),
            (other, _) => (Tok::Other(other), 1),
        };
        if tok == Tok::Gt {
            self.complex = self.complex.saturating_sub(1);
        }
        self.at += width;
        tok
    }

    fn quoted_token(&mut self, c: char, next: Option<char>) -> Option<Tok> {
        if c == '`' {
            return self
                .quoted('`', true, false)
                .map(|raw| Tok::Quoted(unquote_backticks(&raw)));
        }
        if (c == 'r' || c == 'R') && (next == Some('\'') || next == Some('"')) {
            let start = self.at;
            self.at += 1;
            let quote = next.unwrap_or('\'');
            let raw = self.quoted(quote, false, false);
            if raw.is_none() {
                self.at = start;
            }
            return raw.map(|raw| Tok::Text(strip_quotes(&raw)));
        }
        if c == '\'' || c == '"' {
            return self
                .quoted(c, true, true)
                .map(|raw| Tok::Text(unescape(&raw, c)));
        }
        None
    }

    fn run_all(mut self) -> Lexed {
        let mut tokens = Vec::new();
        while let Some(c) = self.peek(0) {
            let next = self.peek(1);
            let start = self.at;
            if SPACES.contains(&c) {
                self.at += 1;
            } else if c == '-' && next == Some('-') {
                self.line_comment();
            } else if c == '/' && next == Some('*') && self.peek(2) == Some('+') {
                self.at += 3;
                tokens.push(Tok::Op("/*+"));
            } else if c == '/' && next == Some('*') {
                if !self.block_comment() {
                    return Lexed {
                        tokens,
                        unclosed_comment: true,
                    };
                }
            } else if let Some(tok) = self.quoted_token(c, next) {
                tokens.push(tok);
            } else if matches!(c, '`' | '\'' | '"') {
                self.at = start + 1;
                tokens.push(Tok::Other(c));
            } else if is_word_char(c) {
                let tok = self.word();
                if matches!(tok, Tok::Int(_)) && self.peek(0) == Some('.') {
                    let Tok::Int(digits) = tok else { continue };
                    let Tok::Number(rest) = self.number_with_dot() else {
                        continue;
                    };
                    tokens.push(Tok::Number(digits + &rest));
                } else {
                    if let Tok::Word(word) = &tok
                        && matches!(
                            crate::fold::spark_upper(word).as_str(),
                            "ARRAY" | "MAP" | "STRUCT"
                        )
                    {
                        self.complex += 1;
                    }
                    tokens.push(tok);
                }
            } else if c == '.' && next.is_some_and(|d| d.is_ascii_digit()) {
                tokens.push(self.number_with_dot());
            } else {
                tokens.push(self.symbol(c));
            }
        }
        Lexed {
            tokens,
            unclosed_comment: false,
        }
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
    let rest = upper.get(digits..).unwrap_or_default();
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
    let after_exp = rest.get(exponent(rest)..).unwrap_or_default();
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
    let slice = chars.get(from..from.checked_add(len)?)?;
    if !slice.iter().all(char::is_ascii_hexdigit) {
        return None;
    }
    u32::from_str_radix(&slice.iter().collect::<String>(), 16).ok()
}

fn octal_run(chars: &[char], from: usize) -> Option<u32> {
    let slice = chars.get(from..from.checked_add(3)?)?;
    let (first, rest) = slice.split_first()?;
    let ok = matches!(first, '0' | '1') && rest.iter().all(|c| ('0'..='7').contains(c));
    if !ok {
        return None;
    }
    u32::from_str_radix(&slice.iter().collect::<String>(), 8).ok()
}

fn unescape(raw: &str, quote: char) -> String {
    let all: Vec<char> = raw.chars().collect();
    let end = all.len().saturating_sub(1);
    let at = |i: usize| all.get(i).copied().unwrap_or(' ');
    let mut out = String::new();
    let mut i = 1;
    while i < end {
        let c = at(i);
        if c == quote && i + 1 < end && at(i + 1) == quote {
            out.push(quote);
            i += 2;
        } else if c != '\\' || i + 1 == end {
            out.push(c);
            i += 1;
        } else {
            i += 1;
            let after = at(i);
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

pub(super) fn lex(text: &str) -> Lexed {
    Lexer {
        chars: text.chars().collect(),
        at: 0,
        complex: 0,
    }
    .run_all()
}
