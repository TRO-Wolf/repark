mod lex;

use lex::{Lexed, Tok, lex};

use crate::collate::Collation;
use crate::columns::{Field, Schema};
use crate::failure::{Condition, TypeError};
use crate::logical::{
    DEFAULT_DECIMAL, DataType, DayTimeField, DayTimeRange, DecimalType, GeographySrid,
    GeometrySrid, YearMonthField, YearMonthRange,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DefaultTimestamp {
    #[default]
    Ltz,
    Ntz,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ParseOptions {
    pub default_timestamp: DefaultTimestamp,
}

fn syntax() -> TypeError {
    TypeError::new(Condition::ParseSyntaxError)
}

struct Parser {
    toks: Vec<Tok>,
    at: usize,
    options: ParseOptions,
    deferred: Option<TypeError>,
}

fn year_month(word: &str) -> Option<YearMonthField> {
    match word.to_ascii_uppercase().as_str() {
        "YEAR" => Some(YearMonthField::Year),
        "MONTH" => Some(YearMonthField::Month),
        _ => None,
    }
}

fn day_time(word: &str) -> Option<DayTimeField> {
    match word.to_ascii_uppercase().as_str() {
        "DAY" => Some(DayTimeField::Day),
        "HOUR" => Some(DayTimeField::Hour),
        "MINUTE" => Some(DayTimeField::Minute),
        "SECOND" => Some(DayTimeField::Second),
        _ => None,
    }
}

fn trivial(upper: &str, options: ParseOptions) -> Option<DataType> {
    Some(match upper {
        "BOOLEAN" => DataType::Boolean,
        "TINYINT" | "BYTE" => DataType::Byte,
        "SMALLINT" | "SHORT" => DataType::Short,
        "INT" | "INTEGER" => DataType::Integer,
        "BIGINT" | "LONG" => DataType::Long,
        "FLOAT" | "REAL" => DataType::Float,
        "DOUBLE" => DataType::Double,
        "DATE" => DataType::Date,
        "TIMESTAMP_LTZ" => DataType::Timestamp,
        "TIMESTAMP_NTZ" => DataType::TimestampNtz,
        "BINARY" => DataType::Binary,
        "VOID" => DataType::Null,
        "VARIANT" => DataType::Variant,
        "STRING" => DataType::string(),
        "INTERVAL" => DataType::CalendarInterval,
        "DECIMAL" | "DEC" | "NUMERIC" => DataType::Decimal(
            DecimalType::new(u32::from(DEFAULT_DECIMAL.0), u32::from(DEFAULT_DECIMAL.1)).ok()?,
        ),
        "TIMESTAMP" => match options.default_timestamp {
            DefaultTimestamp::Ltz => DataType::Timestamp,
            DefaultTimestamp::Ntz => DataType::TimestampNtz,
        },
        "TIME" => DataType::time(u32::from(crate::logical::DEFAULT_TIME_PRECISION)).ok()?,
        _ => return None,
    })
}

fn int_param(digits: &str) -> Result<u32, TypeError> {
    digits
        .parse::<i32>()
        .ok()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(|| TypeError::new(Condition::IntegerOutOfRange).with("value", digits))
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn peek_word(&self, word: &str) -> bool {
        matches!(self.peek(), Some(Tok::Word(w)) if w.eq_ignore_ascii_case(word))
    }

    fn eat(&mut self, tok: &Tok) -> bool {
        if self.peek() == Some(tok) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, tok: &Tok) -> Result<(), TypeError> {
        if self.eat(tok) { Ok(()) } else { Err(syntax()) }
    }

    fn expect_word(&mut self, word: &str) -> Result<(), TypeError> {
        if self.peek_word(word) {
            self.at += 1;
            Ok(())
        } else {
            Err(syntax())
        }
    }

    fn defer<T>(&mut self, result: Result<T, TypeError>, fallback: T) -> T {
        match result {
            Ok(value) => value,
            Err(error) => {
                self.deferred.get_or_insert(error);
                fallback
            }
        }
    }

    fn identifier(&mut self) -> Result<String, TypeError> {
        match self.peek().cloned() {
            Some(Tok::Word(word)) => {
                self.at += 1;
                if word.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                    Ok(word)
                } else {
                    Err(TypeError::new(Condition::InvalidIdentifier).with("ident", word))
                }
            }
            Some(Tok::Quoted(text)) => {
                self.at += 1;
                Ok(text)
            }
            Some(_) | None => Err(syntax()),
        }
    }

    fn error_capturing_identifier(&mut self) -> Result<String, TypeError> {
        let name = self.identifier()?;
        let mut joined = name.clone();
        while self.peek() == Some(&Tok::Minus)
            && matches!(
                self.toks.get(self.at + 1),
                Some(Tok::Word(_) | Tok::Quoted(_))
            )
        {
            self.at += 1;
            joined.push('-');
            joined.push_str(&self.identifier()?);
        }
        if joined == name {
            Ok(name)
        } else {
            Err(TypeError::new(Condition::InvalidIdentifier).with("ident", joined))
        }
    }

    fn int_list(&mut self) -> Option<Vec<String>> {
        let mut at = self.at;
        if self.toks.get(at) != Some(&Tok::LParen) {
            return None;
        }
        let mut out = Vec::new();
        loop {
            at += 1;
            let Some(Tok::Int(digits)) = self.toks.get(at) else {
                return None;
            };
            out.push(digits.clone());
            at += 1;
            match self.toks.get(at) {
                Some(Tok::Comma) => {}
                Some(Tok::RParen) => break,
                Some(_) | None => return None,
            }
        }
        self.at = at + 1;
        Some(out)
    }

    fn data_type(&mut self) -> Result<DataType, TypeError> {
        match self.peek().cloned() {
            Some(Tok::Word(word)) => self.word_type(&word),
            Some(Tok::Quoted(name)) => {
                self.at += 1;
                self.unsupported(&name.to_uppercase())
            }
            Some(_) | None => Err(syntax()),
        }
    }

    fn unsupported(&mut self, upper: &str) -> Result<DataType, TypeError> {
        let shown = match self.int_list() {
            Some(params) => format!("{upper}({})", params.join(",")),
            None if self.peek() == Some(&Tok::LParen) => return Err(syntax()),
            None => upper.to_string(),
        };
        let error = TypeError::new(Condition::UnsupportedDatatype).with("typeName", shown);
        Ok(self.defer(Err(error), DataType::Null))
    }

    fn word_type(&mut self, word: &str) -> Result<DataType, TypeError> {
        let upper = word.to_ascii_uppercase();
        if let Some(params) = self.lookahead_params() {
            self.at += 1;
            let params = self.int_list().unwrap_or(params);
            return self.parameterized(&upper, &params);
        }
        if matches!(upper.as_str(), "GEOMETRY" | "GEOGRAPHY") && self.any_srid() {
            return Ok(if upper == "GEOMETRY" {
                DataType::Geometry(GeometrySrid::any())
            } else {
                DataType::Geography(GeographySrid::any())
            });
        }
        if self.toks.get(self.at + 1) == Some(&Tok::LParen) {
            return Err(syntax());
        }
        self.at += 1;
        match upper.as_str() {
            "ARRAY" | "MAP" | "STRUCT" => self.complex(&upper),
            "CHAR" | "CHARACTER" | "VARCHAR" => {
                let error =
                    TypeError::new(Condition::DatatypeMissingSize).with("type", upper.clone());
                Ok(self.defer(Err(error), DataType::Null))
            }
            "STRING" => self.string_type(),
            "INTERVAL" => self.interval(),
            "TIMESTAMP" if self.peek_word("WITHOUT") => {
                self.time_zone_suffix()?;
                Ok(DataType::TimestampNtz)
            }
            "TIME" => {
                if self.peek_word("WITHOUT") {
                    self.time_zone_suffix()?;
                }
                Ok(trivial("TIME", self.options).unwrap_or(DataType::Null))
            }
            _ => {
                if let Some(data_type) = trivial(&upper, self.options) {
                    return Ok(data_type);
                }
                self.at -= 1;
                let name = self.identifier()?;
                self.unsupported(&name.to_uppercase())
            }
        }
    }

    fn lookahead_params(&mut self) -> Option<Vec<String>> {
        let saved = self.at;
        self.at += 1;
        let params = self.int_list();
        self.at = saved;
        params
    }

    fn any_srid(&mut self) -> bool {
        let tail = self.toks.get(self.at + 1..self.at + 4);
        let any = matches!(tail, Some([Tok::LParen, Tok::Word(w), Tok::RParen]) if w.eq_ignore_ascii_case("ANY"));
        if any {
            self.at += 4;
        }
        any
    }

    fn time_zone_suffix(&mut self) -> Result<(), TypeError> {
        self.expect_word("WITHOUT")?;
        self.expect_word("TIME")?;
        self.expect_word("ZONE")
    }

    fn parameterized(&mut self, upper: &str, params: &[String]) -> Result<DataType, TypeError> {
        let first = params.first().map(String::as_str).unwrap_or_default();
        match (upper, params.len()) {
            ("CHAR" | "CHARACTER" | "VARCHAR", 1) => {
                let built = int_param(first).and_then(|n| {
                    if upper == "VARCHAR" {
                        DataType::varchar(u64::from(n))
                    } else {
                        DataType::char(u64::from(n))
                    }
                });
                Ok(self.defer(built, DataType::Null))
            }
            ("DECIMAL" | "DEC" | "NUMERIC", 1 | 2) => {
                let scale = params.get(1).map_or(Ok(0), |s| int_param(s));
                let built = int_param(first)
                    .and_then(|p| scale.map(|s| (p, s)))
                    .and_then(|(p, s)| DataType::decimal(p, s));
                Ok(self.defer(built, DataType::Null))
            }
            ("TIME", 1) => {
                if self.peek_word("WITHOUT") {
                    self.time_zone_suffix()?;
                }
                let built = int_param(first).and_then(DataType::time);
                Ok(self.defer(built, DataType::Null))
            }
            ("GEOMETRY", 1) => {
                let built = int_param(first)
                    .and_then(|c| GeometrySrid::code(i64::from(c)))
                    .map(DataType::Geometry);
                Ok(self.defer(built, DataType::Null))
            }
            ("GEOGRAPHY", 1) => {
                let built = int_param(first)
                    .and_then(|c| GeographySrid::code(i64::from(c)))
                    .map(DataType::Geography);
                Ok(self.defer(built, DataType::Null))
            }
            _ => {
                let checked: Result<Vec<u32>, TypeError> =
                    params.iter().map(|p| int_param(p)).collect();
                let shown = format!("{upper}({})", params.join(","));
                let error = checked.and_then(|_| {
                    Err::<(), TypeError>(
                        TypeError::new(Condition::UnsupportedDatatype).with("typeName", shown),
                    )
                });
                self.defer(error, ());
                Ok(DataType::Null)
            }
        }
    }

    fn string_type(&mut self) -> Result<DataType, TypeError> {
        if !self.peek_word("COLLATE") {
            return Ok(DataType::string());
        }
        self.at += 1;
        let mut parts = vec![self.identifier()?];
        while self.eat(&Tok::Dot) {
            parts.push(self.identifier()?);
        }
        let built = Collation::from_qualified(&parts).map(DataType::String);
        Ok(self.defer(built, DataType::Null))
    }

    fn interval(&mut self) -> Result<DataType, TypeError> {
        let Some(Tok::Word(word)) = self.peek().cloned() else {
            return Ok(DataType::CalendarInterval);
        };
        if let Some(start) = year_month(&word) {
            self.at += 1;
            let mut end = start;
            if self.peek_word("TO") {
                self.at += 1;
                self.expect_word("MONTH")?;
                end = YearMonthField::Month;
                if end <= start {
                    return Ok(self.refuse_range(start.word(), end.word()));
                }
            }
            let built = YearMonthRange::new(start, end).map(DataType::YearMonthInterval);
            return Ok(self.defer(built, DataType::Null));
        }
        if let Some(start) = day_time(&word) {
            self.at += 1;
            let mut end = start;
            if self.peek_word("TO") {
                self.at += 1;
                let to = match self.peek() {
                    Some(Tok::Word(w)) => day_time(w).filter(|f| *f != DayTimeField::Day),
                    Some(_) | None => None,
                };
                end = to.ok_or_else(syntax)?;
                self.at += 1;
                if end <= start {
                    return Ok(self.refuse_range(start.word(), end.word()));
                }
            }
            let built = DayTimeRange::new(start, end).map(DataType::DayTimeInterval);
            return Ok(self.defer(built, DataType::Null));
        }
        Ok(DataType::CalendarInterval)
    }

    fn refuse_range(&mut self, from: &str, to: &str) -> DataType {
        let error = TypeError::new(Condition::UnsupportedFromToInterval)
            .with("from", from)
            .with("to", to);
        self.defer(Err(error), DataType::Null)
    }

    fn complex(&mut self, upper: &str) -> Result<DataType, TypeError> {
        let opened =
            self.peek() == Some(&Tok::Lt) || (upper == "STRUCT" && self.peek() == Some(&Tok::Neq));
        if !opened {
            let condition = match upper {
                "ARRAY" => Condition::IncompleteArray,
                "MAP" => Condition::IncompleteMap,
                _ => Condition::IncompleteStruct,
            };
            return Ok(self.defer(Err(TypeError::new(condition)), DataType::Null));
        }
        if self.eat(&Tok::Neq) {
            return Ok(DataType::Struct(Vec::new()));
        }
        self.expect(&Tok::Lt)?;
        match upper {
            "ARRAY" => {
                let element = self.data_type()?;
                self.expect(&Tok::Gt)?;
                Ok(DataType::array(element, true))
            }
            "MAP" => {
                let key = self.data_type()?;
                self.expect(&Tok::Comma)?;
                let value = self.data_type()?;
                self.expect(&Tok::Gt)?;
                Ok(DataType::map(key, value, true))
            }
            _ => self.struct_fields(),
        }
    }

    fn struct_fields(&mut self) -> Result<DataType, TypeError> {
        let mut fields = Vec::new();
        if self.eat(&Tok::Gt) {
            return Ok(DataType::Struct(fields));
        }
        loop {
            fields.push(self.column(true)?);
            if self.eat(&Tok::Gt) {
                return Ok(DataType::Struct(fields));
            }
            self.expect(&Tok::Comma)?;
        }
    }

    fn column(&mut self, nested: bool) -> Result<Field, TypeError> {
        let name = self.error_capturing_identifier()?;
        if nested {
            self.eat(&Tok::Colon);
        }
        let data_type = self.data_type()?;
        let mut nullable = true;
        if self.peek_word("NOT") || self.peek() == Some(&Tok::Bang) {
            self.at += 1;
            self.expect_word("NULL")?;
            nullable = false;
        }
        let mut field = Field::new(name, data_type, nullable);
        if self.peek_word("COMMENT") {
            self.at += 1;
            let mut text = String::new();
            let mut seen = false;
            while let Some(Tok::Text(part)) = self.peek().cloned() {
                self.at += 1;
                text.push_str(&part);
                seen = true;
            }
            if !seen {
                return Err(syntax());
            }
            field = field.with_comment(text);
        }
        Ok(field)
    }

    fn finish<T>(mut self, value: T) -> Result<T, TypeError> {
        if self.at != self.toks.len() {
            return Err(syntax());
        }
        match self.deferred.take() {
            Some(error) => Err(error),
            None => Ok(value),
        }
    }
}

fn start(text: &str, options: ParseOptions) -> Result<Parser, TypeError> {
    let Lexed {
        tokens,
        unclosed_comment,
    } = lex(text)?;
    if unclosed_comment {
        return Err(TypeError::new(Condition::UnclosedBracketedComment));
    }
    if tokens.is_empty() {
        return Err(TypeError::new(Condition::ParseEmptyStatement));
    }
    Ok(Parser {
        toks: tokens,
        at: 0,
        options,
        deferred: None,
    })
}

pub fn parse_data_type(text: &str, options: ParseOptions) -> Result<DataType, TypeError> {
    let mut parser = start(text, options)?;
    let data_type = parser.data_type()?;
    parser.finish(data_type)
}

pub fn parse_table_schema(text: &str, options: ParseOptions) -> Result<Schema, TypeError> {
    let mut parser = start(text, options)?;
    let mut fields = vec![parser.column(false)?];
    while parser.eat(&Tok::Comma) {
        fields.push(parser.column(false)?);
    }
    parser.finish(Schema::new(fields))
}

pub fn parse_ddl(text: &str, options: ParseOptions) -> Result<DataType, TypeError> {
    let first = match parse_data_type(text, options) {
        Ok(data_type) => return Ok(data_type),
        Err(error) => error,
    };
    match parse_table_schema(text, options) {
        Ok(schema) => Ok(schema.to_struct()),
        Err(_) if first.condition().spark_name().is_some() => Err(first),
        Err(_) => Err(TypeError::new(Condition::InvalidSchemaParseError).with("inputSchema", text)),
    }
}

#[cfg(test)]
mod tests;
