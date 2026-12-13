use repark_error::{Condition, Error};
use repark_plan_spec::{ExtensionType, WrittenField, WrittenType};
use repark_types::{
    COMMENT_KEY, Collation, DataType, DayTimeField, GeographySrid, GeometrySrid, MAX_NESTING,
    Metadata, MetadataValue, YearMonthField,
};

use crate::keyword::Keyword;
use crate::parse::Parser;
use crate::parse::refuse;
use crate::token::TokenKind;

const TRIVIAL: [(Keyword, fn() -> DataType); 18] = [
    (Keyword::Boolean, || DataType::Boolean),
    (Keyword::Tinyint, || DataType::Byte),
    (Keyword::Byte, || DataType::Byte),
    (Keyword::Smallint, || DataType::Short),
    (Keyword::Short, || DataType::Short),
    (Keyword::Int, || DataType::Integer),
    (Keyword::Integer, || DataType::Integer),
    (Keyword::Bigint, || DataType::Long),
    (Keyword::Long, || DataType::Long),
    (Keyword::Float, || DataType::Float),
    (Keyword::Real, || DataType::Float),
    (Keyword::Double, || DataType::Double),
    (Keyword::Date, || DataType::Date),
    (Keyword::TimestampLtz, || DataType::Timestamp),
    (Keyword::TimestampNtz, || DataType::TimestampNtz),
    (Keyword::Binary, || DataType::Binary),
    (Keyword::Void, || DataType::Null),
    (Keyword::Variant, || DataType::Variant),
];

const EXTENSIONS: [(&str, ExtensionType); 2] = [
    ("TIMESTAMP_NS", ExtensionType::TimestampNs),
    ("TIMESTAMPTZ_NS", ExtensionType::TimestampTzNs),
];

const TYPE_WEIGHT: usize = 1;
const MAP_WEIGHT: usize = 3;
const STRUCT_WEIGHT: usize = 4;

const TYPE_WORDS: [Keyword; 31] = [
    Keyword::Boolean,
    Keyword::Tinyint,
    Keyword::Byte,
    Keyword::Smallint,
    Keyword::Short,
    Keyword::Int,
    Keyword::Integer,
    Keyword::Bigint,
    Keyword::Long,
    Keyword::Float,
    Keyword::Real,
    Keyword::Double,
    Keyword::Date,
    Keyword::Timestamp,
    Keyword::TimestampLtz,
    Keyword::TimestampNtz,
    Keyword::Binary,
    Keyword::Void,
    Keyword::Variant,
    Keyword::String,
    Keyword::Interval,
    Keyword::Decimal,
    Keyword::Dec,
    Keyword::Numeric,
    Keyword::Time,
    Keyword::Array,
    Keyword::Map,
    Keyword::Struct,
    Keyword::Char,
    Keyword::Character,
    Keyword::Varchar,
];

pub(crate) struct Dashed {
    pub(crate) error: Error,
    depth: usize,
    colon: bool,
    typed: Option<(usize, TypeEnd)>,
    later: bool,
}

impl Dashed {
    pub(crate) fn wins(&self, failed_at: usize) -> bool {
        if self.later {
            return false;
        }
        match self.typed {
            None => false,
            Some((_, TypeEnd::Plain)) => true,
            Some((at, TypeEnd::Keyword)) if at == failed_at => false,
            Some((_, TypeEnd::Keyword | TypeEnd::Complex)) => !self.colon,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TypeEntry {
    Off,
    Reading,
    Peeked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TypeEnd {
    Keyword,
    Complex,
    Plain,
}

pub(crate) fn peeks_past(end: TypeEnd, kind: TokenKind, text: &str) -> bool {
    let literal = matches!(
        kind,
        TokenKind::String
            | TokenKind::DoubleQuoted
            | TokenKind::Integer
            | TokenKind::BigintNumber
            | TokenKind::SmallintNumber
            | TokenKind::TinyintNumber
            | TokenKind::Exponent
            | TokenKind::Decimal
            | TokenKind::FloatNumber
            | TokenKind::DoubleNumber
            | TokenKind::BigDecimalNumber
    );
    let single = matches!(
        kind,
        TokenKind::Plus
            | TokenKind::Asterisk
            | TokenKind::Slash
            | TokenKind::Percent
            | TokenKind::Tilde
            | TokenKind::Ampersand
            | TokenKind::Pipe
            | TokenKind::Caret
            | TokenKind::Semicolon
            | TokenKind::LeftBracket
            | TokenKind::RightBracket
            | TokenKind::Question
            | TokenKind::Unrecognized
            | TokenKind::Equal
    ) && text.chars().count() == 1;
    let other = text.chars().next().filter(|_| single);
    match end {
        TypeEnd::Plain => true,
        TypeEnd::Complex => !(literal || matches!(other, Some('?' | '~'))),
        TypeEnd::Keyword => {
            literal
                || matches!(
                    kind,
                    TokenKind::LeftParen
                        | TokenKind::HintEnd
                        | TokenKind::Arrow
                        | TokenKind::FatArrow
                )
                || other.is_some_and(|c| !"+*/%=[];^|&".contains(c))
        }
    }
}

fn placeholder() -> WrittenType {
    WrittenType::Spark(DataType::Null)
}

impl Parser<'_> {
    pub(crate) fn data_type(&mut self) -> Result<WrittenType, Error> {
        let begin = self.at;
        let outermost = self.type_levels == 0;
        let result = if self.enter(TYPE_WEIGHT) {
            self.data_type_inner()
        } else {
            Err(refuse::too_deep())
        };
        self.leave(TYPE_WEIGHT);
        let result = if outermost {
            let deepest = std::mem::take(&mut self.deepest_type);
            result.and_then(|found| {
                if deepest > MAX_NESTING {
                    Err(refuse::type_too_deep())
                } else {
                    Ok(found)
                }
            })
        } else {
            result
        };
        if result.is_ok() {
            self.last_type = Some((self.at, self.type_end(begin)));
        }
        result
    }

    fn type_end(&self, begin: usize) -> TypeEnd {
        let first = self.token_at(begin).kind;
        let complex = [Keyword::Array, Keyword::Map, Keyword::Struct]
            .iter()
            .any(|keyword| first == TokenKind::Keyword(*keyword));
        if complex && self.at > begin + 1 {
            return TypeEnd::Complex;
        }
        let clause = self.dashed.is_some()
            && [Keyword::Comment, Keyword::Not, Keyword::Null]
                .iter()
                .any(|keyword| first == TokenKind::Keyword(*keyword));
        let word = clause
            || TYPE_WORDS
                .iter()
                .any(|keyword| first == TokenKind::Keyword(*keyword));
        if word && self.at == begin + 1 {
            TypeEnd::Keyword
        } else {
            TypeEnd::Plain
        }
    }

    fn data_type_inner(&mut self) -> Result<WrittenType, Error> {
        let start = self.at;
        if self.is(Keyword::Array) || self.is(Keyword::Map) || self.is(Keyword::Struct) {
            return self.complex_type(start);
        }
        self.primitive_type(start)
    }

    fn open_levels(&mut self, levels: usize) {
        self.type_levels += levels;
        self.deepest_type = self.deepest_type.max(self.type_levels);
    }

    fn close_levels(&mut self, levels: usize) {
        self.type_levels = self.type_levels.saturating_sub(levels);
    }

    fn complex_type(&mut self, start: usize) -> Result<WrittenType, Error> {
        let keyword = self.bump().kind;
        if keyword == TokenKind::Keyword(Keyword::Struct) && self.eat(TokenKind::AngleNotEqual) {
            return WrittenType::structure(Vec::new());
        }
        if self.kind() != TokenKind::Less {
            return Ok(self.incomplete(start, keyword));
        }
        self.bump();
        if keyword == TokenKind::Keyword(Keyword::Array) {
            return self.array_chain();
        }
        let map = keyword == TokenKind::Keyword(Keyword::Map);
        let weight = if map { MAP_WEIGHT } else { STRUCT_WEIGHT };
        self.open_levels(1);
        let built = if !self.enter(weight) {
            Err(refuse::too_deep())
        } else if map {
            self.map_type()
        } else {
            self.struct_type()
        };
        self.leave(weight);
        self.close_levels(1);
        let built = built?;
        self.require(TokenKind::Greater)?;
        if !map {
            self.close_struct()?;
        }
        Ok(built)
    }

    fn close_struct(&mut self) -> Result<(), Error> {
        let depth = self.struct_depth + 1;
        if self
            .dashed
            .as_ref()
            .is_none_or(|dashed| dashed.depth != depth)
        {
            return Ok(());
        }
        let literal = matches!(
            self.kind(),
            TokenKind::String
                | TokenKind::DoubleQuoted
                | TokenKind::Integer
                | TokenKind::BigintNumber
                | TokenKind::SmallintNumber
                | TokenKind::TinyintNumber
                | TokenKind::Exponent
                | TokenKind::Decimal
                | TokenKind::FloatNumber
                | TokenKind::DoubleNumber
                | TokenKind::BigDecimalNumber
                | TokenKind::Question
                | TokenKind::Tilde
        );
        if literal {
            return Err(self.syntax_error());
        }
        match self.dashed.take() {
            Some(dashed) => Err(dashed.error),
            None => Ok(()),
        }
    }

    fn incomplete(&mut self, start: usize, keyword: TokenKind) -> WrittenType {
        let condition = if keyword == TokenKind::Keyword(Keyword::Array) {
            Condition::IncompleteTypeDefinitionArray
        } else if keyword == TokenKind::Keyword(Keyword::Map) {
            Condition::IncompleteTypeDefinitionMap
        } else {
            Condition::IncompleteTypeDefinitionStruct
        };
        let shown = self.source_from(start).to_string();
        let error = self.built_error(
            start,
            condition,
            &[("elementType", "<INT>".to_string()), ("type", shown)],
        );
        self.defer(error);
        placeholder()
    }

    fn array_chain(&mut self) -> Result<WrittenType, Error> {
        let mut levels = 1;
        while self.is(Keyword::Array) && self.kind_at(1) == TokenKind::Less {
            self.bump();
            self.bump();
            levels += 1;
        }
        let weight = levels * TYPE_WEIGHT;
        self.open_levels(levels);
        let element = if self.enter(weight) {
            self.data_type()
        } else {
            Err(refuse::too_deep())
        };
        self.leave(weight);
        self.close_levels(levels);
        let mut built = element?;
        for _ in 0..levels {
            self.require(TokenKind::Greater)?;
            built = WrittenType::array(built, true);
        }
        Ok(built)
    }

    fn map_type(&mut self) -> Result<WrittenType, Error> {
        let key = self.data_type()?;
        self.expect(TokenKind::Comma)?;
        let value = self.data_type()?;
        Ok(WrittenType::map(key, value, true))
    }

    fn struct_type(&mut self) -> Result<WrittenType, Error> {
        self.struct_depth += 1;
        let fields = self.struct_fields();
        self.struct_depth -= 1;
        WrittenType::structure(fields?)
    }

    fn struct_fields(&mut self) -> Result<Vec<WrittenField>, Error> {
        let mut fields = Vec::new();
        if self.kind() != TokenKind::Greater {
            fields.push(self.struct_field()?);
            while self.eat(TokenKind::Comma) {
                if let Some(dashed) = self.dashed.as_mut()
                    && dashed.depth == self.struct_depth
                {
                    dashed.later = true;
                }
                fields.push(self.struct_field()?);
            }
        }
        Ok(fields)
    }

    pub(crate) fn note_dashed(&mut self, error: Error) {
        if self.dashed.is_none() {
            self.dashed = Some(Dashed {
                error,
                depth: self.struct_depth,
                colon: false,
                typed: None,
                later: false,
            });
        }
    }

    fn open_dashed(&mut self) -> Option<&mut Dashed> {
        let depth = self.struct_depth;
        self.dashed
            .as_mut()
            .filter(|dashed| dashed.depth == depth && dashed.typed.is_none() && !dashed.later)
    }

    fn struct_field(&mut self) -> Result<WrittenField, Error> {
        let name = self.field_name()?;
        if self.eat(TokenKind::Colon)
            && let Some(dashed) = self.open_dashed()
        {
            dashed.colon = true;
        }
        self.field_rest(name)
    }

    fn field_rest(&mut self, name: String) -> Result<WrittenField, Error> {
        let data_type = self.data_type()?;
        let typed = self.last_type;
        if let Some(dashed) = self.open_dashed() {
            dashed.typed = typed;
        }
        if (self.is(Keyword::Not) || self.kind() == TokenKind::Bang)
            && self.kind_at(1) == TokenKind::End
        {
            self.peek_end();
        }
        let mut nullable = true;
        if self.is(Keyword::Not) || self.kind() == TokenKind::Bang {
            self.bump();
            self.expect_keyword(Keyword::Null)?;
            nullable = false;
        }
        let mut metadata = Metadata::new();
        if self.eat_keyword(Keyword::Comment) {
            let comment = self.unescaped_string()?;
            metadata = metadata.with(COMMENT_KEY, MetadataValue::String(comment));
        }
        Ok(WrittenField {
            name,
            data_type,
            nullable,
            metadata,
        })
    }

    pub(crate) fn column_list(&mut self) -> Result<Vec<WrittenField>, Error> {
        let mut fields = Vec::new();
        loop {
            let name = self.single_name()?;
            fields.push(self.field_rest(name)?);
            if !self.eat(TokenKind::Comma) {
                return Ok(fields);
            }
        }
    }

    fn integer_parameter(&mut self) -> Result<String, Error> {
        let token = self.expect(TokenKind::Integer)?;
        Ok(self.text_of(token).to_string())
    }

    fn type_value(&mut self, made: Result<DataType, Error>) -> WrittenType {
        match made {
            Ok(data_type) => WrittenType::Spark(data_type),
            Err(error) => {
                let error = refuse::types(&error);
                self.defer(error);
                placeholder()
            }
        }
    }

    fn parameter_list(&self) -> Option<Vec<String>> {
        let mut at = self.at + 1;
        if self.token_at(at).kind != TokenKind::LeftParen {
            return None;
        }
        let mut found = Vec::new();
        loop {
            at += 1;
            let token = self.token_at(at);
            if token.kind != TokenKind::Integer {
                return None;
            }
            found.push(self.text_of(token).to_string());
            at += 1;
            let next = self.token_at(at).kind;
            if next == TokenKind::RightParen {
                return Some(found);
            }
            if next != TokenKind::Comma {
                return None;
            }
        }
    }

    fn own_parameters(&self, count: usize) -> bool {
        let one = count == 1;
        if self.is(Keyword::Char)
            || self.is(Keyword::Character)
            || self.is(Keyword::Varchar)
            || self.is(Keyword::Time)
            || self.is(Keyword::Geometry)
            || self.is(Keyword::Geography)
        {
            return one;
        }
        (self.is(Keyword::Decimal) || self.is(Keyword::Dec) || self.is(Keyword::Numeric))
            && (one || count == 2)
    }

    fn java_ints(&mut self, digits: &[String]) -> bool {
        let wide = digits.iter().find(|value| value.parse::<i32>().is_err());
        if let Some(value) = wide {
            let error = Error::new(
                Condition::ReparkTypeIntegerOutOfRange,
                [("value", value.clone())],
            )
            .unwrap_or_else(Error::from);
            self.defer(refuse::types(&error));
            return false;
        }
        true
    }

    pub(crate) fn peek_end(&mut self) {
        if self.type_entry == TypeEntry::Reading {
            self.type_entry = TypeEntry::Peeked;
        }
    }

    fn foreign_parameters(&mut self, start: usize) -> Option<WrittenType> {
        if self.is_word_at(0)
            && self.kind_at(1) == TokenKind::LeftParen
            && self.kind_at(2) == TokenKind::End
        {
            self.peek_end();
        }
        if !self.is_word_at(0) {
            return None;
        }
        let parameters = self.parameter_list()?;
        let own = self.own_parameters(parameters.len());
        if self.java_ints(&parameters) && own {
            return None;
        }
        let word = self.text_of(self.token()).to_uppercase();
        for _ in 0..2 * parameters.len() + 2 {
            self.bump();
        }
        if !own && self.deferred.is_none() {
            let shown = format!("{word}({})", parameters.join(","));
            let error = self.built_error(
                start,
                Condition::UnsupportedDatatype,
                &[("typeName", format!("\"{shown}\""))],
            );
            self.defer(error);
        }
        Some(placeholder())
    }

    fn primitive_type(&mut self, start: usize) -> Result<WrittenType, Error> {
        if let Some(written) = self.foreign_parameters(start) {
            return Ok(written);
        }
        let kind = self.kind();
        if let TokenKind::Keyword(keyword) = kind
            && let Some((_, make)) = TRIVIAL.iter().find(|row| row.0 == keyword)
        {
            self.bump();
            return Ok(WrittenType::Spark(make()));
        }
        if self.is(Keyword::String) {
            self.bump();
            if self.is(Keyword::Collate) {
                self.bump();
                let parts = self.multipart_identifier()?;
                let made = Collation::from_qualified(&parts).map(DataType::String);
                return Ok(self.type_value(made));
            }
            return Ok(WrittenType::Spark(DataType::string()));
        }
        if self.is(Keyword::Char) || self.is(Keyword::Character) || self.is(Keyword::Varchar) {
            let varchar = self.bump().kind == TokenKind::Keyword(Keyword::Varchar);
            if self.kind() != TokenKind::LeftParen {
                let shown = self.source_from(start).to_uppercase();
                let error = self.built_error(
                    start,
                    Condition::DatatypeMissingSize,
                    &[("type", format!("\"{shown}\""))],
                );
                self.defer(error);
                return Ok(placeholder());
            }
            self.bump();
            let length = self.integer_parameter()?;
            self.expect(TokenKind::RightParen)?;
            let length: u64 = length.parse().unwrap_or(u64::MAX);
            let made = if varchar {
                DataType::varchar(length)
            } else {
                DataType::char(length)
            };
            return Ok(self.type_value(made));
        }
        if let Some(written) = self.parameterized_type(start)? {
            return Ok(written);
        }
        if !self.is_word_at(0) {
            return Err(self.syntax_error());
        }
        let word = self.identifier()?;
        let mut parameters = Vec::new();
        if self.eat(TokenKind::LeftParen) {
            parameters.push(self.integer_parameter()?);
            while self.eat(TokenKind::Comma) {
                parameters.push(self.integer_parameter()?);
            }
            self.expect(TokenKind::RightParen)?;
        }
        if parameters.is_empty()
            && let Some((_, extension)) = EXTENSIONS
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(&word))
        {
            return Ok(WrittenType::Extension(*extension));
        }
        let shown = if parameters.is_empty() {
            word
        } else {
            format!("{word}({})", parameters.join(","))
        };
        let error = self.built_error(
            start,
            Condition::UnsupportedDatatype,
            &[("typeName", format!("\"{}\"", shown.to_uppercase()))],
        );
        self.defer(error);
        Ok(placeholder())
    }

    fn parameterized_type(&mut self, start: usize) -> Result<Option<WrittenType>, Error> {
        if self.is(Keyword::Decimal) || self.is(Keyword::Dec) || self.is(Keyword::Numeric) {
            self.bump();
            if !self.eat(TokenKind::LeftParen) {
                let made = DataType::decimal(10, 0);
                return Ok(Some(self.type_value(made)));
            }
            let precision = self.integer_parameter()?;
            let scale = if self.eat(TokenKind::Comma) {
                self.integer_parameter()?
            } else {
                "0".to_string()
            };
            self.expect(TokenKind::RightParen)?;
            let made = match (precision.parse::<u32>(), scale.parse::<u32>()) {
                (Ok(precision), Ok(scale)) => DataType::decimal(precision, scale),
                _ => DataType::decimal(u32::MAX, 0),
            };
            return Ok(Some(self.type_value(made)));
        }
        if self.is(Keyword::Interval) {
            self.bump();
            return Ok(Some(self.interval_type(start)));
        }
        if self.is(Keyword::Timestamp) {
            self.bump();
            if self.is(Keyword::Without)
                && self.is_at(1, Keyword::Time)
                && self.is_at(2, Keyword::Zone)
            {
                self.bump();
                self.bump();
                self.bump();
                return Ok(Some(WrittenType::Spark(DataType::TimestampNtz)));
            }
            return Ok(Some(WrittenType::Spark(if self.options().timestamp_ntz {
                DataType::TimestampNtz
            } else {
                DataType::Timestamp
            })));
        }
        if self.is(Keyword::Time) {
            self.bump();
            let precision = if self.eat(TokenKind::LeftParen) {
                let digits = self.integer_parameter()?;
                self.expect(TokenKind::RightParen)?;
                digits.parse::<u32>().unwrap_or(u32::MAX)
            } else {
                6
            };
            if self.is(Keyword::Without)
                && self.is_at(1, Keyword::Time)
                && self.is_at(2, Keyword::Zone)
            {
                self.bump();
                self.bump();
                self.bump();
            }
            let made = DataType::time(precision);
            return Ok(Some(self.type_value(made)));
        }
        if (self.is(Keyword::Geography) || self.is(Keyword::Geometry))
            && self.kind_at(1) == TokenKind::LeftParen
        {
            let geography = self.bump().kind == TokenKind::Keyword(Keyword::Geography);
            self.bump();
            let srid = if self.eat_keyword(Keyword::Any) {
                None
            } else {
                Some(self.integer_parameter()?)
            };
            self.expect(TokenKind::RightParen)?;
            let code = srid.map(|digits| digits.parse::<i64>().unwrap_or(i64::MAX));
            let made = if geography {
                match code {
                    Some(code) => GeographySrid::code(code).map(DataType::Geography),
                    None => Ok(DataType::Geography(GeographySrid::any())),
                }
            } else {
                match code {
                    Some(code) => GeometrySrid::code(code).map(DataType::Geometry),
                    None => Ok(DataType::Geometry(GeometrySrid::any())),
                }
            };
            return Ok(Some(self.type_value(made)));
        }
        Ok(None)
    }

    fn interval_type(&mut self, start: usize) -> WrittenType {
        let year_month = [
            (Keyword::Year, YearMonthField::Year),
            (Keyword::Month, YearMonthField::Month),
        ];
        let day_time = [
            (Keyword::Day, DayTimeField::Day),
            (Keyword::Hour, DayTimeField::Hour),
            (Keyword::Minute, DayTimeField::Minute),
            (Keyword::Second, DayTimeField::Second),
        ];
        if let Some((_, from)) = year_month.iter().find(|row| self.is(row.0)) {
            let from_word = {
                let taken = self.bump();
                self.text_of(taken)
            }
            .to_lowercase();
            let mut to = *from;
            if self.is(Keyword::To) && self.is_at(1, Keyword::Month) {
                self.bump();
                let to_word = {
                    let taken = self.bump();
                    self.text_of(taken)
                }
                .to_lowercase();
                to = YearMonthField::Month;
                if to <= *from {
                    return self.interval_range_error(start, &from_word, &to_word);
                }
            }
            let made = DataType::year_month(*from, to);
            return self.type_value(made);
        }
        if let Some((_, from)) = day_time.iter().find(|row| self.is(row.0)) {
            let from_word = {
                let taken = self.bump();
                self.text_of(taken)
            }
            .to_lowercase();
            let mut to = *from;
            if self.is(Keyword::To)
                && let Some((_, end)) = day_time.iter().skip(1).find(|row| self.is_at(1, row.0))
            {
                self.bump();
                let to_word = {
                    let taken = self.bump();
                    self.text_of(taken)
                }
                .to_lowercase();
                to = *end;
                if to <= *from {
                    return self.interval_range_error(start, &from_word, &to_word);
                }
            }
            let made = DataType::day_time(*from, to);
            return self.type_value(made);
        }
        WrittenType::Spark(DataType::CalendarInterval)
    }

    fn interval_range_error(&mut self, start: usize, from: &str, to: &str) -> WrittenType {
        let error = self.built_error(
            start,
            Condition::InvalidIntervalFormatUnsupportedFromToExpression,
            &[
                ("input", String::new()),
                ("from", from.to_string()),
                ("to", to.to_string()),
            ],
        );
        self.defer(error);
        placeholder()
    }
}
