mod letters;
mod lex;
mod order;

use lex::{Lexed, Tok, lex};
use order::{Dashed, End, clause_keyword, dashed_wins, type_keyword, unclosed_after};
use repark_error::{Condition, Error};

use crate::collate::Collation;
use crate::columns::{Field, Schema};
use crate::failure::{MAX_NESTING, integer_out_of_range, quoted_type, refuse, syntax, too_deep};
use crate::fold::spark_upper;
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

enum Frame {
    Element,
    Key,
    Value(DataType),
    Member { fields: Vec<Field>, name: String },
}

enum Start {
    Done(DataType),
    Opened,
}

struct Parser {
    toks: Vec<Tok>,
    at: usize,
    options: ParseOptions,
    deferred: Option<Error>,
    failed_at: Option<usize>,
    type_end: Option<(usize, End)>,
    dashed: Option<Dashed>,
    top_end: bool,
    looked_past: bool,
}

fn year_month(word: &str) -> Option<YearMonthField> {
    match spark_upper(word).as_str() {
        "YEAR" => Some(YearMonthField::Year),
        "MONTH" => Some(YearMonthField::Month),
        _ => None,
    }
}

fn day_time(word: &str) -> Option<DayTimeField> {
    match spark_upper(word).as_str() {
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

fn int_param(digits: &str) -> Result<u32, Error> {
    digits
        .parse::<i32>()
        .ok()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(|| integer_out_of_range(digits))
}

fn invalid_identifier(ident: &str) -> Error {
    refuse(
        Condition::InvalidIdentifier,
        &[("ident", ident.to_string())],
    )
}

fn unsupported_type(shown: &str) -> Error {
    refuse(
        Condition::UnsupportedDatatype,
        &[("typeName", quoted_type(shown))],
    )
}

fn java_trim_is_empty(text: &str) -> bool {
    text.chars().all(|c| c <= ' ')
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn near(&mut self) -> Error {
        self.failed_at.get_or_insert(self.at);
        syntax(
            &self
                .peek()
                .map_or_else(|| "end of input".to_string(), Tok::shown),
        )
    }

    fn peek_word(&self, word: &str) -> bool {
        matches!(self.peek(), Some(Tok::Word(w)) if spark_upper(w) == word)
    }

    fn eat(&mut self, tok: &Tok) -> bool {
        if self.peek() == Some(tok) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, tok: &Tok) -> Result<(), Error> {
        if self.eat(tok) {
            Ok(())
        } else {
            Err(self.near())
        }
    }

    fn expect_word(&mut self, word: &str) -> Result<(), Error> {
        if self.peek_word(word) {
            self.at += 1;
            Ok(())
        } else {
            Err(self.near())
        }
    }

    fn defer<T>(&mut self, result: Result<T, Error>, fallback: T) -> T {
        match result {
            Ok(value) => value,
            Err(error) => {
                self.deferred.get_or_insert(error);
                fallback
            }
        }
    }

    fn identifier(&mut self) -> Result<String, Error> {
        match self.peek().cloned() {
            Some(Tok::Word(word)) => {
                self.at += 1;
                if word.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                    Ok(word)
                } else {
                    Err(invalid_identifier(&word))
                }
            }
            Some(Tok::Quoted(text)) => {
                self.at += 1;
                Ok(text)
            }
            Some(_) | None => Err(self.near()),
        }
    }

    fn dashed_name(&mut self) -> Result<(String, Option<String>), Error> {
        let name = self.identifier()?;
        if self.peek() == Some(&Tok::Minus) && self.toks.get(self.at + 1).is_none() {
            self.looked_past = true;
        }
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
        let dashed = (joined != name).then_some(joined);
        Ok((name, dashed))
    }

    fn stray_next(&self, at: usize) -> bool {
        matches!(self.toks.get(at), Some(Tok::Quoted(_) | Tok::Other(_)))
    }

    fn member_name(&mut self, depth: usize) -> Result<String, Error> {
        if matches!(self.peek(), Some(Tok::Word(word)) if !word.is_ascii())
            && self.stray_next(self.at + 1)
        {
            self.at += 1;
            return Err(self.near());
        }
        let (name, dashed) = self.dashed_name()?;
        let follows = matches!(
            self.peek(),
            Some(Tok::Word(_) | Tok::Quoted(_) | Tok::Colon)
        );
        if !follows {
            return Err(self.near());
        }
        let colon = self.eat(&Tok::Colon);
        if let Some(ident) = dashed
            && self.dashed.is_none()
        {
            self.dashed = Some(Dashed {
                ident,
                depth,
                colon,
                typed: None,
                later: false,
            });
        }
        Ok(name)
    }

    fn column_name(&mut self) -> Result<String, Error> {
        let (name, dashed) = self.dashed_name()?;
        let Some(ident) = dashed else {
            return Ok(name);
        };
        let saved = self.at;
        let closed = self.int_list().is_some();
        let after = self.at;
        self.at = saved;
        if closed && after < self.toks.len() {
            self.at = after;
            return Err(self.near());
        }
        Err(invalid_identifier(&ident))
    }

    fn note_typed(&mut self, depth: usize) {
        let end = self.type_end;
        if let Some(dashed) = self.dashed.as_mut()
            && dashed.depth == depth
            && dashed.typed.is_none()
            && !dashed.later
        {
            dashed.typed = end;
        }
    }

    fn note_later(&mut self, depth: usize) {
        if let Some(dashed) = self.dashed.as_mut()
            && dashed.depth == depth
        {
            dashed.later = true;
        }
    }

    fn close_struct(&mut self, depth: usize) -> Result<(), Error> {
        let literal_next = matches!(
            self.peek(),
            Some(Tok::Text(_) | Tok::Int(_) | Tok::Number(_) | Tok::Other('?' | '~'))
        );
        if literal_next && self.dashed.as_ref().is_some_and(|d| d.depth == depth) {
            return Err(self.near());
        }
        match self.dashed.take() {
            Some(dashed) if dashed.depth == depth => Err(invalid_identifier(&dashed.ident)),
            other => {
                self.dashed = other;
                Ok(())
            }
        }
    }

    fn leaf_end(&self, begin: usize, data_type: &DataType) -> End {
        if matches!(data_type, DataType::Struct(_)) {
            return End::Complex;
        }
        match self.toks.get(begin) {
            Some(Tok::Word(word)) if self.at == begin + 1 => {
                let upper = spark_upper(word);
                if type_keyword(&upper) || (self.dashed.is_some() && clause_keyword(&upper)) {
                    End::Keyword
                } else {
                    End::Plain
                }
            }
            Some(_) | None => End::Plain,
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

    fn data_type(&mut self) -> Result<DataType, Error> {
        let mut frames: Vec<Frame> = Vec::new();
        'start: loop {
            let begin = self.at;
            let mut done = match self.type_start(&mut frames)? {
                Start::Done(data_type) => {
                    self.type_end = Some((self.at, self.leaf_end(begin, &data_type)));
                    data_type
                }
                Start::Opened if frames.len() > MAX_NESTING => return Err(too_deep()),
                Start::Opened => continue 'start,
            };
            loop {
                match frames.pop() {
                    None => return Ok(done),
                    Some(Frame::Element) => {
                        self.expect(&Tok::Gt)?;
                        done = DataType::array(done, true);
                        self.type_end = Some((self.at, End::Complex));
                    }
                    Some(Frame::Key) => {
                        self.expect(&Tok::Comma)?;
                        frames.push(Frame::Value(done));
                        continue 'start;
                    }
                    Some(Frame::Value(key)) => {
                        self.expect(&Tok::Gt)?;
                        done = DataType::map(key, done, true);
                        self.type_end = Some((self.at, End::Complex));
                    }
                    Some(Frame::Member { mut fields, name }) => {
                        let depth = frames.len();
                        self.note_typed(depth);
                        fields.push(self.column_tail(name, done)?);
                        if self.eat(&Tok::Gt) {
                            done = DataType::Struct(fields);
                            self.type_end = Some((self.at, End::Complex));
                            self.close_struct(depth)?;
                        } else {
                            self.expect(&Tok::Comma)?;
                            self.note_later(depth);
                            let name = self.member_name(depth)?;
                            frames.push(Frame::Member { fields, name });
                            continue 'start;
                        }
                    }
                }
            }
        }
    }

    fn type_start(&mut self, frames: &mut Vec<Frame>) -> Result<Start, Error> {
        match self.peek().cloned() {
            Some(Tok::Word(word)) => self.word_type(&word, frames),
            Some(Tok::Quoted(name)) => {
                self.at += 1;
                self.unsupported(&name.to_uppercase()).map(Start::Done)
            }
            Some(_) | None => Err(self.near()),
        }
    }

    fn unsupported(&mut self, upper: &str) -> Result<DataType, Error> {
        let shown = match self.int_list() {
            Some(params) => format!("{upper}({})", params.join(",")),
            None if self.peek() == Some(&Tok::LParen) => {
                self.looked_past = self.toks.get(self.at + 1).is_none();
                return Err(self.near());
            }
            None => upper.to_string(),
        };
        Ok(self.defer(Err(unsupported_type(&shown)), DataType::Null))
    }

    fn word_type(&mut self, word: &str, frames: &mut Vec<Frame>) -> Result<Start, Error> {
        let upper = spark_upper(word);
        if let Some(params) = self.lookahead_params() {
            self.at += 1;
            let params = self.int_list().unwrap_or(params);
            return self.parameterized(&upper, &params).map(Start::Done);
        }
        if matches!(upper.as_str(), "GEOMETRY" | "GEOGRAPHY") && self.any_srid() {
            return Ok(Start::Done(if upper == "GEOMETRY" {
                DataType::Geometry(GeometrySrid::any())
            } else {
                DataType::Geography(GeographySrid::any())
            }));
        }
        if self.toks.get(self.at + 1) == Some(&Tok::LParen) {
            self.at += 1;
            self.looked_past = self.toks.get(self.at + 1).is_none();
            return Err(self.near());
        }
        self.at += 1;
        let done = match upper.as_str() {
            "ARRAY" | "MAP" | "STRUCT" => return self.complex(&upper, frames),
            "CHAR" | "CHARACTER" | "VARCHAR" => {
                let error = refuse(
                    Condition::DatatypeMissingSize,
                    &[("type", quoted_type(&upper))],
                );
                self.defer(Err(error), DataType::Null)
            }
            "STRING" => self.string_type()?,
            "INTERVAL" => self.interval()?,
            "TIMESTAMP" if self.peek_word("WITHOUT") => {
                self.time_zone_suffix()?;
                DataType::TimestampNtz
            }
            "TIME" => {
                if self.peek_word("WITHOUT") {
                    self.time_zone_suffix()?;
                }
                trivial("TIME", self.options).unwrap_or(DataType::Null)
            }
            _ => {
                if let Some(data_type) = trivial(&upper, self.options) {
                    return Ok(Start::Done(data_type));
                }
                if !frames.is_empty() && !word.is_ascii() && self.stray_next(self.at) {
                    return Err(self.near());
                }
                self.at -= 1;
                let name = self.identifier()?;
                self.unsupported(&name.to_uppercase())?
            }
        };
        Ok(Start::Done(done))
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
        let any = matches!(tail, Some([Tok::LParen, Tok::Word(w), Tok::RParen]) if spark_upper(w) == "ANY");
        if any {
            self.at += 4;
        }
        any
    }

    fn time_zone_suffix(&mut self) -> Result<(), Error> {
        self.expect_word("WITHOUT")?;
        self.expect_word("TIME")?;
        self.expect_word("ZONE")
    }

    fn parameterized(&mut self, upper: &str, params: &[String]) -> Result<DataType, Error> {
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
                let checked: Result<Vec<u32>, Error> =
                    params.iter().map(|p| int_param(p)).collect();
                let shown = format!("{upper}({})", params.join(","));
                let error = checked.and_then(|_| Err::<(), Error>(unsupported_type(&shown)));
                self.defer(error, ());
                Ok(DataType::Null)
            }
        }
    }

    fn string_type(&mut self) -> Result<DataType, Error> {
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

    fn interval(&mut self) -> Result<DataType, Error> {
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
                end = match to {
                    Some(field) => field,
                    None => return Err(self.near()),
                };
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
        let error = crate::logical::from_to_error(from, to);
        self.defer(Err(error), DataType::Null)
    }

    fn complex(&mut self, upper: &str, frames: &mut Vec<Frame>) -> Result<Start, Error> {
        let opened =
            self.peek() == Some(&Tok::Lt) || (upper == "STRUCT" && self.peek() == Some(&Tok::Neq));
        if !opened {
            let error = match upper {
                "ARRAY" => refuse(
                    Condition::IncompleteTypeDefinitionArray,
                    &[("elementType", "<INT>".to_string())],
                ),
                "MAP" => refuse(Condition::IncompleteTypeDefinitionMap, &[]),
                _ => refuse(Condition::IncompleteTypeDefinitionStruct, &[]),
            };
            return Ok(Start::Done(self.defer(Err(error), DataType::Null)));
        }
        if self.eat(&Tok::Neq) {
            return Ok(Start::Done(DataType::Struct(Vec::new())));
        }
        self.expect(&Tok::Lt)?;
        match upper {
            "ARRAY" => frames.push(Frame::Element),
            "MAP" => frames.push(Frame::Key),
            _ => {
                if self.eat(&Tok::Gt) {
                    return Ok(Start::Done(DataType::Struct(Vec::new())));
                }
                let name = self.member_name(frames.len())?;
                frames.push(Frame::Member {
                    fields: Vec::new(),
                    name,
                });
            }
        }
        Ok(Start::Opened)
    }

    fn column_tail(&mut self, name: String, data_type: DataType) -> Result<Field, Error> {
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
                return Err(self.near());
            }
            field = field.with_comment(text);
        }
        Ok(field)
    }

    fn column(&mut self) -> Result<Field, Error> {
        let name = self.column_name()?;
        let data_type = self.data_type()?;
        self.column_tail(name, data_type)
    }

    fn finish<T>(mut self, value: T) -> Result<T, Error> {
        if self.at != self.toks.len() {
            return Err(self.near());
        }
        match self.deferred.take() {
            Some(error) => Err(error),
            None => Ok(value),
        }
    }
}

fn read<T>(
    text: &str,
    options: ParseOptions,
    body: impl FnOnce(&mut Parser) -> Result<T, Error>,
) -> Result<T, Error> {
    let Lexed {
        tokens,
        unclosed_comment,
    } = lex(text);
    let mut parser = Parser {
        toks: tokens,
        at: 0,
        options,
        deferred: None,
        failed_at: None,
        type_end: None,
        dashed: None,
        top_end: false,
        looked_past: false,
    };
    let parsed = body(&mut parser).and_then(|value| {
        if parser.at != parser.toks.len() {
            parser.top_end = true;
            return Err(parser.near());
        }
        Ok(value)
    });
    let syntax_error = matches!(&parsed, Err(e) if e.condition() == Condition::ParseSyntaxError);
    let failed_at = parser.failed_at.unwrap_or(usize::MAX);
    let last = parser.toks.len().checked_sub(1);
    let reached_end = failed_at == parser.toks.len()
        || (parser.looked_past && Some(failed_at) == last)
        || (parser.top_end
            && Some(failed_at) == last
            && parser.type_end.is_some_and(|(at, end)| {
                at == failed_at
                    && parser
                        .toks
                        .get(failed_at)
                        .is_some_and(|next| unclosed_after(end, next))
            }));
    let dashed = parser
        .dashed
        .as_ref()
        .filter(|dashed| syntax_error && dashed_wins(dashed, failed_at))
        .map(|dashed| invalid_identifier(&dashed.ident));
    match parsed {
        Err(_) if let Some(invalid) = dashed => Err(invalid),
        Err(_) if syntax_error && unclosed_comment && reached_end => {
            Err(refuse(Condition::UnclosedBracketedComment, &[]))
        }
        Err(_) if syntax_error && java_trim_is_empty(text) => {
            Err(refuse(Condition::ParseEmptyStatement, &[]))
        }
        Err(error) => Err(error),
        Ok(_) if unclosed_comment => Err(refuse(Condition::UnclosedBracketedComment, &[])),
        Ok(value) => parser.finish(value),
    }
}

pub fn parse_data_type(text: &str, options: ParseOptions) -> Result<DataType, Error> {
    read(text, options, Parser::data_type)
}

pub fn parse_table_schema(text: &str, options: ParseOptions) -> Result<Schema, Error> {
    read(text, options, |parser| {
        let mut fields = vec![parser.column()?];
        while parser.eat(&Tok::Comma) {
            fields.push(parser.column()?);
        }
        Ok(Schema::new(fields))
    })
}

fn reason(error: &Error) -> String {
    match (error.condition(), error.parameter("value")) {
        (Condition::ReparkTypeIntegerOutOfRange, Some(value)) => {
            format!("For input string: \"{value}\"")
        }
        _ => error.message(),
    }
}

pub fn parse_ddl(text: &str, options: ParseOptions) -> Result<DataType, Error> {
    let first = match parse_data_type(text, options) {
        Ok(data_type) => return Ok(data_type),
        Err(error) if error.condition() == Condition::ReparkTypeNestingTooDeep => {
            return Err(error);
        }
        Err(error) => error,
    };
    match parse_table_schema(text, options) {
        Ok(schema) => Ok(schema.to_struct()),
        Err(error) if error.condition() == Condition::ReparkTypeNestingTooDeep => Err(error),
        Err(_) if !first.condition().is_repark() => Err(first),
        Err(_) => Err(refuse(
            Condition::InvalidSchemaParseError,
            &[
                ("inputSchema", quoted_type(text)),
                ("reason", reason(&first)),
            ],
        )),
    }
}

#[cfg(test)]
mod tests;
