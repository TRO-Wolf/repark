use crate::error::Error;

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

fn refuse(place: Place, message: &str) -> Error {
    Error::internal(format!(
        "stored text, line {}, column {}: {message}",
        place.line, place.column
    ))
}

fn unquote(body: &[char]) -> Option<String> {
    let mut value = String::with_capacity(body.len());
    let mut chars = body.iter().copied();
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

struct Cursor {
    at: usize,
    place: Place,
}

impl Cursor {
    fn place(&mut self, chars: &[char], target: usize) -> Place {
        while self.at < target {
            if chars.get(self.at) == Some(&'\n') {
                self.place.line += 1;
                self.place.column = 1;
            } else {
                self.place.column += 1;
            }
            self.at += 1;
        }
        self.place
    }
}

type Tokens = (Vec<(Token, Place)>, Place, usize);

fn tokenize(text: &str, limit: usize) -> Result<Tokens, Error> {
    let chars: Vec<char> = text.chars().collect();
    let mut cursor = Cursor {
        at: 0,
        place: Place { line: 1, column: 1 },
    };
    let mut tokens = Vec::new();
    let mut depth = 0usize;
    let mut deepest = 0usize;
    let mut at = 0;
    while let Some(&character) = chars.get(at) {
        let place = cursor.place(&chars, at);
        let token = match character {
            '(' | '[' => {
                depth += 1;
                if depth > limit {
                    return Err(refuse(
                        place,
                        &format!("nested deeper than the limit of {limit} groups"),
                    ));
                }
                deepest = deepest.max(depth);
                if character == '(' {
                    Token::Open
                } else {
                    Token::ListOpen
                }
            }
            ')' | ']' => {
                depth = depth.saturating_sub(1);
                if character == ')' {
                    Token::Close
                } else {
                    Token::ListClose
                }
            }
            '"' => {
                let start = at + 1;
                let mut end = start;
                while let Some(&inner) = chars.get(end) {
                    if inner == '"' {
                        break;
                    }
                    end += if inner == '\\' { 2 } else { 1 };
                }
                let body = chars
                    .get(start..end)
                    .filter(|_| end < chars.len())
                    .ok_or_else(|| refuse(place, "unclosed string"))?;
                at = end;
                Token::Str(unquote(body).ok_or_else(|| refuse(place, "bad escape in a string"))?)
            }
            space if space.is_whitespace() => {
                at += 1;
                continue;
            }
            _ => {
                let start = at;
                while chars.get(at).is_some_and(|inner| {
                    !inner.is_whitespace() && !matches!(inner, '(' | ')' | '[' | ']' | '"')
                }) {
                    at += 1;
                }
                let atom = chars.get(start..at).unwrap_or_default().iter().collect();
                tokens.push((Token::Atom(atom), place));
                continue;
            }
        };
        tokens.push((token, place));
        at += 1;
    }
    let end = cursor.place(&chars, chars.len());
    Ok((tokens, end, deepest))
}

pub struct Reader {
    tokens: Vec<(Token, Place)>,
    end: Place,
    at: usize,
    depth: usize,
}

impl Reader {
    pub(super) fn new(text: &str, limit: usize) -> Result<Self, Error> {
        let (tokens, end, depth) = tokenize(text, limit)?;
        Ok(Self {
            tokens,
            end,
            at: 0,
            depth,
        })
    }

    pub(super) fn depth(&self) -> usize {
        self.depth
    }

    #[must_use]
    pub fn error(&self, message: &str) -> Error {
        let place = self
            .tokens
            .get(self.at.saturating_sub(1))
            .map_or(self.end, |(_, place)| *place);
        refuse(place, message)
    }

    #[must_use]
    pub fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.at).map(|(token, _)| token)
    }

    #[must_use]
    pub fn peek_tag(&self) -> Option<String> {
        match (self.peek(), self.tokens.get(self.at + 1)) {
            (Some(Token::Open), Some((Token::Atom(tag), _))) => Some(tag.clone()),
            (Some(_) | None, _) => None,
        }
    }

    fn next(&mut self) -> Result<Token, Error> {
        let (token, _) = self
            .tokens
            .get(self.at)
            .cloned()
            .ok_or_else(|| refuse(self.end, "the text ends early"))?;
        self.at += 1;
        Ok(token)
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
            self.at += 1;
            return true;
        }
        false
    }

    pub fn list_end(&mut self) -> bool {
        if let Some(Token::ListClose) = self.peek() {
            self.at += 1;
            return true;
        }
        false
    }

    pub(super) fn finish(&self) -> Result<(), Error> {
        match self.tokens.get(self.at) {
            None => Ok(()),
            Some((_, place)) => Err(refuse(*place, "text follows the end of the value")),
        }
    }
}
