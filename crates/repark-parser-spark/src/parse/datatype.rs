use repark_error::{Condition, Error};
use repark_plan_spec::{ExtensionType, WrittenField, WrittenType};
use repark_types::{
    COMMENT_KEY, Collation, DataType, DayTimeField, GeographySrid, GeometrySrid, Metadata,
    MetadataValue, YearMonthField,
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

fn placeholder() -> WrittenType {
    WrittenType::Spark(DataType::Null)
}

impl Parser<'_> {
    pub(crate) fn data_type(&mut self) -> Result<WrittenType, Error> {
        let result = if self.enter(TYPE_WEIGHT) {
            self.data_type_inner()
        } else {
            Err(refuse::too_deep())
        };
        self.leave(TYPE_WEIGHT);
        result
    }

    fn data_type_inner(&mut self) -> Result<WrittenType, Error> {
        let start = self.at;
        if self.is(Keyword::Array) || self.is(Keyword::Map) || self.is(Keyword::Struct) {
            return self.complex_type(start);
        }
        self.primitive_type(start)
    }

    fn complex_type(&mut self, start: usize) -> Result<WrittenType, Error> {
        let keyword = self.bump().kind;
        if keyword == TokenKind::Keyword(Keyword::Struct) && self.eat(TokenKind::AngleNotEqual) {
            return Ok(WrittenType::structure(Vec::new()));
        }
        if self.kind() != TokenKind::Less {
            return Ok(self.incomplete(start, keyword));
        }
        self.bump();
        let built = if keyword == TokenKind::Keyword(Keyword::Array) {
            return self.array_chain();
        } else if keyword == TokenKind::Keyword(Keyword::Map) {
            self.map_type()
        } else {
            self.struct_type()
        }?;
        self.expect(TokenKind::Greater)?;
        Ok(built)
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
        let element = if self.enter(weight) {
            self.data_type()
        } else {
            Err(refuse::too_deep())
        };
        self.leave(weight);
        let mut built = element?;
        for _ in 0..levels {
            self.expect(TokenKind::Greater)?;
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
        let mut fields = Vec::new();
        if self.kind() != TokenKind::Greater {
            fields.push(self.struct_field()?);
            while self.eat(TokenKind::Comma) {
                fields.push(self.struct_field()?);
            }
        }
        Ok(WrittenType::structure(fields))
    }

    fn struct_field(&mut self) -> Result<WrittenField, Error> {
        let name = self.single_name()?;
        self.eat(TokenKind::Colon);
        self.field_rest(name)
    }

    fn field_rest(&mut self, name: String) -> Result<WrittenField, Error> {
        let data_type = self.data_type()?;
        let mut nullable = true;
        if (self.is(Keyword::Not) || self.kind() == TokenKind::Bang) && self.is_at(1, Keyword::Null)
        {
            self.bump();
            self.bump();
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

    fn primitive_type(&mut self, start: usize) -> Result<WrittenType, Error> {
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
