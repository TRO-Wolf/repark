use repark_types::{DataType, DayTimeField, DecimalType, Field, YearMonthField};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
    Word(String),
    Quoted(String),
    Number(u32),
    Open,
    Close,
    Less,
    More,
    Comma,
    Colon,
}

fn tokens(text: &str) -> Option<Vec<Token>> {
    let characters: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let mut at = 0;
    while let Some(&current) = characters.get(at) {
        at += 1;
        let token = match current {
            ' ' | '\t' | '\n' => continue,
            '(' => Token::Open,
            ')' => Token::Close,
            '<' => Token::Less,
            '>' => Token::More,
            ',' => Token::Comma,
            ':' => Token::Colon,
            '`' => {
                let mut name = String::new();
                loop {
                    let next = *characters.get(at)?;
                    at += 1;
                    if next == '`' {
                        if characters.get(at) == Some(&'`') {
                            name.push('`');
                            at += 1;
                            continue;
                        }
                        break;
                    }
                    name.push(next);
                }
                Token::Quoted(name)
            }
            digit if digit.is_ascii_digit() => {
                let mut number = String::from(digit);
                while let Some(&next) = characters.get(at).filter(|c| c.is_ascii_digit()) {
                    number.push(next);
                    at += 1;
                }
                Token::Number(number.parse().ok()?)
            }
            letter if letter.is_ascii_alphabetic() || letter == '_' => {
                let mut word = String::from(letter);
                while let Some(&next) = characters
                    .get(at)
                    .filter(|c| c.is_ascii_alphanumeric() || **c == '_')
                {
                    word.push(next);
                    at += 1;
                }
                Token::Word(word)
            }
            _ => return None,
        };
        out.push(token);
    }
    Some(out)
}

struct Reader {
    tokens: Vec<Token>,
    at: usize,
    depth: usize,
}

const MAX_DEPTH: usize = 64;

impl Reader {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.at)
    }

    fn next(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.at).cloned();
        self.at += 1;
        token
    }

    fn expect(&mut self, wanted: &Token) -> Option<()> {
        (self.next()? == *wanted).then_some(())
    }

    fn word(&mut self) -> Option<String> {
        match self.next()? {
            Token::Word(word) => Some(word.to_ascii_uppercase()),
            Token::Quoted(_)
            | Token::Number(_)
            | Token::Open
            | Token::Close
            | Token::Less
            | Token::More
            | Token::Comma
            | Token::Colon => None,
        }
    }

    fn name(&mut self) -> Option<String> {
        match self.next()? {
            Token::Word(word) | Token::Quoted(word) => Some(word),
            Token::Number(_)
            | Token::Open
            | Token::Close
            | Token::Less
            | Token::More
            | Token::Comma
            | Token::Colon => None,
        }
    }

    fn decimal(&mut self) -> Option<DataType> {
        let (precision, scale) = if self.peek() == Some(&Token::Open) {
            self.next();
            let Token::Number(precision) = self.next()? else {
                return None;
            };
            let scale = if self.peek() == Some(&Token::Comma) {
                self.next();
                let Token::Number(scale) = self.next()? else {
                    return None;
                };
                scale
            } else {
                0
            };
            self.expect(&Token::Close)?;
            (precision, scale)
        } else {
            (10, 0)
        };
        DecimalType::new(precision, scale)
            .ok()
            .map(DataType::Decimal)
    }

    fn interval(&mut self) -> Option<DataType> {
        let unit = |word: &str| match word {
            "YEAR" => Some(Err(YearMonthField::Year)),
            "MONTH" => Some(Err(YearMonthField::Month)),
            "DAY" => Some(Ok(DayTimeField::Day)),
            "HOUR" => Some(Ok(DayTimeField::Hour)),
            "MINUTE" => Some(Ok(DayTimeField::Minute)),
            "SECOND" => Some(Ok(DayTimeField::Second)),
            _ => None,
        };
        let Some(Token::Word(first)) = self.peek().cloned() else {
            return Some(DataType::CalendarInterval);
        };
        let Some(start) = unit(&first.to_ascii_uppercase()) else {
            return Some(DataType::CalendarInterval);
        };
        self.next();
        let end = match self.peek() {
            Some(Token::Word(word)) if word.eq_ignore_ascii_case("TO") => {
                self.next();
                unit(&self.word()?)?
            }
            Some(_) | None => start,
        };
        match (start, end) {
            (Err(from), Err(to)) => DataType::year_month(from, to).ok(),
            (Ok(from), Ok(to)) => DataType::day_time(from, to).ok(),
            (Err(_), Ok(_)) | (Ok(_), Err(_)) => None,
        }
    }

    fn data_type(&mut self) -> Option<DataType> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return None;
        }
        let word = self.word()?;
        let found = match word.as_str() {
            "BOOLEAN" => DataType::Boolean,
            "TINYINT" | "BYTE" => DataType::Byte,
            "SMALLINT" | "SHORT" => DataType::Short,
            "INT" | "INTEGER" => DataType::Integer,
            "BIGINT" | "LONG" => DataType::Long,
            "FLOAT" | "REAL" => DataType::Float,
            "DOUBLE" => DataType::Double,
            "DECIMAL" | "DEC" | "NUMERIC" => self.decimal()?,
            "STRING" => DataType::string(),
            "BINARY" => DataType::Binary,
            "DATE" => DataType::Date,
            "TIMESTAMP" | "TIMESTAMP_LTZ" => DataType::Timestamp,
            "TIMESTAMP_NTZ" => DataType::TimestampNtz,
            "VARIANT" => DataType::Variant,
            "VOID" => DataType::Null,
            "INTERVAL" => self.interval()?,
            "ARRAY" => {
                self.expect(&Token::Less)?;
                let element = self.data_type()?;
                self.expect(&Token::More)?;
                DataType::array(element, true)
            }
            "MAP" => {
                self.expect(&Token::Less)?;
                let key = self.data_type()?;
                self.expect(&Token::Comma)?;
                let value = self.data_type()?;
                self.expect(&Token::More)?;
                DataType::map(key, value, true)
            }
            "STRUCT" => {
                self.expect(&Token::Less)?;
                let mut fields = Vec::new();
                if self.peek() == Some(&Token::More) {
                    self.next();
                } else {
                    loop {
                        let name = self.name()?;
                        if self.peek() == Some(&Token::Colon) {
                            self.next();
                        }
                        let field_type = self.data_type()?;
                        self.nullability()?;
                        fields.push(Field::new(name, field_type, true));
                        match self.next()? {
                            Token::Comma => {}
                            Token::More => break,
                            Token::Word(_)
                            | Token::Quoted(_)
                            | Token::Number(_)
                            | Token::Open
                            | Token::Close
                            | Token::Less
                            | Token::Colon => return None,
                        }
                    }
                }
                DataType::Struct(fields)
            }
            _ => return None,
        };
        self.depth -= 1;
        Some(found)
    }

    fn nullability(&mut self) -> Option<()> {
        if let Some(Token::Word(word)) = self.peek()
            && word.eq_ignore_ascii_case("NOT")
        {
            self.next();
            let null = self.word()?;
            return (null == "NULL").then_some(());
        }
        Some(())
    }

    fn done(&self) -> bool {
        self.at >= self.tokens.len()
    }
}

pub(crate) fn schema(text: &str) -> Option<DataType> {
    let tokens = tokens(text)?;
    let mut whole = Reader {
        tokens: tokens.clone(),
        at: 0,
        depth: 0,
    };
    if let Some(found) = whole.data_type()
        && whole.done()
    {
        return Some(found);
    }
    let mut list = Reader {
        tokens,
        at: 0,
        depth: 0,
    };
    let mut fields = Vec::new();
    loop {
        let name = list.name()?;
        let field_type = list.data_type()?;
        list.nullability()?;
        fields.push(Field::new(name, field_type, true));
        if list.done() {
            break;
        }
        list.expect(&Token::Comma)?;
    }
    Some(DataType::Struct(fields))
}
