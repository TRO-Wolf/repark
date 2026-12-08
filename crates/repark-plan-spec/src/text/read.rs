use repark_error::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Token {
    Open,
    Close,
    ListOpen,
    ListClose,
    Str(String),
    Atom(String),
}

fn unescape(body: &str) -> Option<String> {
    let mut value = String::with_capacity(body.len());
    let mut chars = body.chars();
    while let Some(character) = chars.next() {
        if character != '\\' {
            value.push(character);
            continue;
        }
        match chars.next()? {
            '\\' => value.push('\\'),
            '"' => value.push('"'),
            'n' => value.push('\n'),
            't' => value.push('\t'),
            'r' => value.push('\r'),
            'u' => {
                if chars.next()? != '{' {
                    return None;
                }
                let mut hex = String::new();
                loop {
                    let digit = chars.next()?;
                    if digit == '}' {
                        break;
                    }
                    hex.push(digit);
                }
                value.push(char::from_u32(u32::from_str_radix(&hex, 16).ok()?)?);
            }
            _ => return None,
        }
    }
    Some(value)
}

fn radix_16(mut value: u32) -> String {
    let mut digits = Vec::new();
    loop {
        digits.push(char::from_digit(value % 16, 16).unwrap_or('0'));
        value /= 16;
        if value == 0 {
            break;
        }
    }
    digits.iter().rev().collect()
}

pub(crate) fn escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for character in value.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            other if other.is_control() => {
                out.push_str("\\u{");
                out.push_str(&radix_16(u32::from(other)));
                out.push('}');
            }
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

fn tokenize(text: &str) -> Result<Vec<Token>, Error> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = text.chars().collect();
    let mut at = 0;
    while at < chars.len() {
        let character = chars[at];
        match character {
            '(' => tokens.push(Token::Open),
            ')' => tokens.push(Token::Close),
            '[' => tokens.push(Token::ListOpen),
            ']' => tokens.push(Token::ListClose),
            '"' => {
                let start = at + 1;
                let mut end = start;
                while end < chars.len() && chars[end] != '"' {
                    end += if chars[end] == '\\' { 2 } else { 1 };
                }
                if end >= chars.len() {
                    return Err(Error::internal(format!(
                        "plan spec text: unclosed string at character {at}"
                    )));
                }
                let body: String = chars[start..end].iter().collect();
                let value = unescape(&body).ok_or_else(|| {
                    Error::internal(format!("plan spec text: bad escape at character {at}"))
                })?;
                tokens.push(Token::Str(value));
                at = end;
            }
            space if space.is_whitespace() => {}
            _ => {
                let start = at;
                while at < chars.len()
                    && !chars[at].is_whitespace()
                    && !matches!(chars[at], '(' | ')' | '[' | ']' | '"')
                {
                    at += 1;
                }
                tokens.push(Token::Atom(chars[start..at].iter().collect()));
                continue;
            }
        }
        at += 1;
    }
    Ok(tokens)
}

pub(crate) struct Reader {
    tokens: Vec<Token>,
    at: usize,
}

impl Reader {
    pub(crate) fn new(text: &str) -> Result<Self, Error> {
        Ok(Self {
            tokens: tokenize(text)?,
            at: 0,
        })
    }

    pub(crate) fn error(&self, message: &str) -> Error {
        Error::internal(format!("plan spec text, token {}: {message}", self.at))
    }

    pub(crate) fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.at)
    }

    pub(crate) fn peek_tag(&self) -> Option<String> {
        match (self.tokens.get(self.at), self.tokens.get(self.at + 1)) {
            (Some(Token::Open), Some(Token::Atom(tag))) => Some(tag.clone()),
            (Some(_) | None, _) => None,
        }
    }

    pub(crate) fn next(&mut self) -> Result<Token, Error> {
        let token = self
            .tokens
            .get(self.at)
            .cloned()
            .ok_or_else(|| self.error("the text ends early"))?;
        self.at += 1;
        Ok(token)
    }

    pub(crate) fn expect(&mut self, wanted: &Token) -> Result<(), Error> {
        let token = self.next()?;
        if &token == wanted {
            Ok(())
        } else {
            Err(self.error(&format!("expected {wanted:?}, found {token:?}")))
        }
    }

    pub(crate) fn atom(&mut self) -> Result<String, Error> {
        match self.next()? {
            Token::Atom(atom) => Ok(atom),
            other @ (Token::Open
            | Token::Close
            | Token::ListOpen
            | Token::ListClose
            | Token::Str(_)) => Err(self.error(&format!("expected a word, found {other:?}"))),
        }
    }

    pub(crate) fn string(&mut self) -> Result<String, Error> {
        match self.next()? {
            Token::Str(value) => Ok(value),
            other @ (Token::Open
            | Token::Close
            | Token::ListOpen
            | Token::ListClose
            | Token::Atom(_)) => Err(self.error(&format!("expected a string, found {other:?}"))),
        }
    }

    pub(crate) fn open(&mut self, tag: &str) -> Result<(), Error> {
        self.expect(&Token::Open)?;
        let found = self.atom()?;
        if found == tag {
            Ok(())
        } else {
            Err(self.error(&format!("expected ({tag}, found ({found}")))
        }
    }

    pub(crate) fn open_any(&mut self) -> Result<String, Error> {
        self.expect(&Token::Open)?;
        self.atom()
    }

    pub(crate) fn close(&mut self) -> Result<(), Error> {
        self.expect(&Token::Close)
    }

    pub(crate) fn field(&mut self, name: &str) -> Result<(), Error> {
        let found = self.atom()?;
        if found.strip_prefix(':') == Some(name) {
            Ok(())
        } else {
            Err(self.error(&format!("expected field :{name}, found {found}")))
        }
    }

    pub(crate) fn is_none(&mut self) -> bool {
        if let Some(Token::Atom(atom)) = self.peek()
            && atom == "-"
        {
            self.at += 1;
            return true;
        }
        false
    }

    pub(crate) fn list_end(&mut self) -> bool {
        if let Some(Token::ListClose) = self.peek() {
            self.at += 1;
            return true;
        }
        false
    }

    pub(crate) fn finish(&self) -> Result<(), Error> {
        if self.at == self.tokens.len() {
            Ok(())
        } else {
            Err(self.error("text follows the end of the tree"))
        }
    }
}
