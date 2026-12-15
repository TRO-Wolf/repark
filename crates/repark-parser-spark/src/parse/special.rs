use repark_error::Error;
use repark_plan_spec::{
    CallScope, CastMode, ExprKind, Name, NullTreatment, Origin, WhenThen, WrittenType,
};
use repark_types::{Collation, DataType, Scalar};

use crate::keyword::Keyword;
use crate::parse::call::literal;
use crate::parse::expression::{binary, call, node};
use crate::parse::refuse;
use crate::parse::{Node, Parser};
use crate::token::TokenKind;

const CURRENT: [(Keyword, &str); 6] = [
    (Keyword::CurrentDate, "current_date"),
    (Keyword::CurrentTimestamp, "current_timestamp"),
    (Keyword::CurrentTime, "current_time"),
    (Keyword::CurrentUser, "current_user"),
    (Keyword::User, "current_user"),
    (Keyword::SessionUser, "current_user"),
];

const ADD_NAMES: [Keyword; 3] = [Keyword::Timestampadd, Keyword::Dateadd, Keyword::DateAdd];

const DIFF_NAMES: [Keyword; 4] = [
    Keyword::Timestampdiff,
    Keyword::Datediff,
    Keyword::DateDiff,
    Keyword::Timediff,
];

const UNITS: [Keyword; 11] = [
    Keyword::Year,
    Keyword::Quarter,
    Keyword::Month,
    Keyword::Week,
    Keyword::Day,
    Keyword::Dayofyear,
    Keyword::Hour,
    Keyword::Minute,
    Keyword::Second,
    Keyword::Millisecond,
    Keyword::Microsecond,
];

const AGGREGATES: [(Keyword, &str); 3] = [
    (Keyword::First, "first"),
    (Keyword::Last, "last"),
    (Keyword::AnyValue, "any_value"),
];

#[derive(Clone, Copy)]
enum Form {
    Current(&'static str),
    Case,
    Arithmetic(bool),
    Cast(bool),
    Struct,
    Aggregate(&'static str),
    Position,
    Extract,
    Substring,
    Trim,
    Overlay,
}

const CALL_CLAUSES: [Keyword; 5] = [
    Keyword::Over,
    Keyword::Filter,
    Keyword::Within,
    Keyword::Ignore,
    Keyword::Respect,
];

pub(crate) fn cast_node(origin: Origin, value: Node, to: WrittenType, mode: CastMode) -> Node {
    node(origin, ExprKind::Cast { value, to, mode })
}

fn case_node(
    origin: Origin,
    subject: Option<&Node>,
    branches: Vec<(Node, Node)>,
    otherwise: Option<Node>,
) -> Node {
    let branches = branches
        .into_iter()
        .map(|(condition, result)| WhenThen {
            condition: match subject {
                Some(subject) => *binary(
                    origin.clone(),
                    repark_plan_spec::BinaryOp::Eq,
                    subject.clone(),
                    condition,
                ),
                None => *condition,
            },
            result: *result,
        })
        .collect();
    node(
        origin,
        ExprKind::Case {
            branches,
            otherwise,
        },
    )
}

const CAST_WEIGHT: usize = 1;

const CASE_WEIGHT: usize = 1;

impl Parser<'_> {
    pub(crate) fn keyword_primary(
        &mut self,
        start: usize,
        keyword: Keyword,
    ) -> Result<Option<Node>, Error> {
        let Some(form) = self.special_form(keyword) else {
            return Ok(None);
        };
        let built = match form {
            Form::Current(name) => Ok(self.current_like(start, name)),
            Form::Case => self.case(start),
            Form::Arithmetic(add) => self.timestamp_arithmetic(start, add),
            Form::Cast(try_cast) => self.cast(start, try_cast),
            Form::Struct => self.structure(start),
            Form::Aggregate(name) => self.aggregate(start, name),
            Form::Position => self.position(start),
            Form::Extract => self.extract_form(start),
            Form::Substring => self.substring(start),
            Form::Trim => self.trim(start),
            Form::Overlay => self.overlay(start),
        };
        built.map(Some)
    }

    fn special_form(&self, keyword: Keyword) -> Option<Form> {
        let open = self.kind_at(1) == TokenKind::LeftParen;
        if let Some((_, name)) = CURRENT.iter().find(|row| row.0 == keyword)
            && !open
        {
            return Some(Form::Current(name));
        }
        if keyword == Keyword::Case && self.starts_expression(1) {
            return Some(Form::Case);
        }
        if !open {
            return None;
        }
        let inner = self.top_level_inside(1);
        if ADD_NAMES.contains(&keyword) || DIFF_NAMES.contains(&keyword) {
            return self
                .datetime_form(&inner)
                .then_some(Form::Arithmetic(ADD_NAMES.contains(&keyword)));
        }
        if keyword == Keyword::Cast || keyword == Keyword::TryCast {
            return Some(Form::Cast(keyword == Keyword::TryCast));
        }
        if keyword == Keyword::Struct {
            return Some(Form::Struct);
        }
        if let Some((_, name)) = AGGREGATES.iter().find(|row| row.0 == keyword)
            && Self::aggregate_form(&inner)
        {
            return Some(Form::Aggregate(name));
        }
        let inside = inner.split_last().map_or(&[][..], |(_, rest)| rest);
        let has = |word: Keyword| inside.contains(&TokenKind::Keyword(word));
        if keyword == Keyword::Position && has(Keyword::In) {
            return Some(Form::Position);
        }
        if keyword == Keyword::Extract && has(Keyword::From) {
            return Some(Form::Extract);
        }
        if (keyword == Keyword::Substr || keyword == Keyword::Substring)
            && (has(Keyword::From) || has(Keyword::For))
        {
            return Some(Form::Substring);
        }
        if keyword == Keyword::Trim && has(Keyword::From) {
            return Some(Form::Trim);
        }
        if keyword == Keyword::Overlay && has(Keyword::Placing) {
            return Some(Form::Overlay);
        }
        None
    }

    pub(crate) fn current_like(&mut self, start: usize, name: &str) -> Node {
        self.bump();
        if self.column_watch == self.query_depth && !self.options().words.reserved_keywords {
            self.columns_seen += 1;
        }
        let origin = self.origin_from(start);
        if self.options().words.reserved_keywords {
            return call(origin, CallScope::Builtin, name, Vec::new());
        }
        let first = self.token_at(start);
        let text = self.text_of(first).to_string();
        node(
            origin,
            ExprKind::Column {
                name: Name::Parts(vec![text]),
                plan_id: None,
                metadata: false,
            },
        )
    }

    pub(crate) fn structure(&mut self, start: usize) -> Result<Node, Error> {
        self.bump();
        self.bump();
        let mut args = Vec::new();
        if self.kind() != TokenKind::RightParen {
            args.push(self.named_expression()?);
            while self.eat(TokenKind::Comma) {
                args.push(self.named_expression()?);
            }
        }
        self.expect(TokenKind::RightParen)?;
        Ok(call(
            self.origin_from(start),
            CallScope::Builtin,
            "struct",
            args,
        ))
    }

    pub(crate) fn aggregate(&mut self, start: usize, name: &str) -> Result<Node, Error> {
        self.bump();
        self.bump();
        let value = self.expression()?;
        let ignore = self.is(Keyword::Ignore);
        if ignore {
            self.bump();
            self.expect_keyword(Keyword::Nulls)?;
        }
        self.expect(TokenKind::RightParen)?;
        let mut built = call(
            self.origin_from(start),
            CallScope::Builtin,
            name,
            vec![value],
        );
        if ignore && let ExprKind::Call { ref mut nulls, .. } = built.as_mut().kind {
            *nulls = NullTreatment::Ignore;
        }
        Ok(built)
    }

    pub(crate) fn position(&mut self, start: usize) -> Result<Node, Error> {
        self.bump();
        self.bump();
        let needle = self.value_expression(0)?;
        self.expect_keyword(Keyword::In)?;
        let haystack = self.value_expression(0)?;
        self.expect(TokenKind::RightParen)?;
        let origin = self.origin_from(start);
        Ok(call(
            origin,
            CallScope::Builtin,
            "locate",
            vec![needle, haystack],
        ))
    }

    pub(crate) fn extract_form(&mut self, start: usize) -> Result<Node, Error> {
        self.bump();
        self.bump();
        let field_start = self.at;
        let _ = self.simple_identifier()?;
        let field = self.source_from(field_start).to_string();
        self.expect_keyword(Keyword::From)?;
        let source = self.value_expression(0)?;
        self.expect(TokenKind::RightParen)?;
        let origin = self.origin_from(start);
        let field = literal(origin.clone(), Scalar::string(field));
        Ok(call(origin, CallScope::Any, "extract", vec![field, source]))
    }

    pub(crate) fn top_level_inside(&self, open: usize) -> Vec<TokenKind> {
        let mut depth = 0usize;
        let mut kinds = Vec::new();
        let mut ahead = open;
        loop {
            let kind = self.kind_at(ahead);
            if kind == TokenKind::End {
                return kinds;
            }
            if kind == TokenKind::LeftParen || kind == TokenKind::LeftBracket {
                depth += 1;
            } else if kind == TokenKind::RightParen || kind == TokenKind::RightBracket {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    kinds.push(self.kind_at(ahead + 1));
                    return kinds;
                }
            } else if depth == 1 {
                kinds.push(kind);
            }
            ahead += 1;
        }
    }

    pub(crate) fn datetime_form(&self, inner: &[TokenKind]) -> bool {
        let unit = UNITS.iter().any(|unit| self.is_at(2, *unit));
        let string = self.is_string_at(2);
        let commas = inner
            .iter()
            .take(inner.len().saturating_sub(1))
            .filter(|kind| **kind == TokenKind::Comma)
            .count();
        let mut after = 3;
        while string && self.is_string_at(after) {
            after += 1;
        }
        (unit && self.kind_at(3) == TokenKind::Comma
            || string && self.kind_at(after) == TokenKind::Comma)
            && commas == 2
    }

    pub(crate) fn aggregate_form(inner: &[TokenKind]) -> bool {
        let body = inner
            .get(..inner.len().saturating_sub(1))
            .unwrap_or_default();
        let next = inner.last().copied().unwrap_or(TokenKind::End);
        let clause = CALL_CLAUSES
            .iter()
            .any(|keyword| next == TokenKind::Keyword(*keyword));
        let first = body.first().copied();
        !clause
            && !body.contains(&TokenKind::Comma)
            && !body.contains(&TokenKind::FatArrow)
            && first != Some(TokenKind::Keyword(Keyword::Distinct))
            && first != Some(TokenKind::Keyword(Keyword::All))
            && !body.is_empty()
    }

    pub(crate) fn timestamp_arithmetic(&mut self, start: usize, add: bool) -> Result<Node, Error> {
        let name_token = self.bump();
        self.bump();
        if self.is_string_at(0) {
            let unit_start = self.at;
            let _ = self.unescaped_string()?;
            let unit = self.source_from(unit_start).to_string();
            self.expect(TokenKind::Comma)?;
            let _ = self.value_expression(0)?;
            self.expect(TokenKind::Comma)?;
            let _ = self.value_expression(0)?;
            self.expect(TokenKind::RightParen)?;
            let name = self.text_of(name_token).to_string();
            let error = refuse::datetime_unit(self, start, &name, &unit);
            self.defer(error);
            return Ok(literal(
                self.origin_from(start),
                Scalar::Null(DataType::Null),
            ));
        }
        let unit = {
            let taken = self.bump();
            self.text_of(taken)
        }
        .to_string();
        self.expect(TokenKind::Comma)?;
        let first = self.value_expression(0)?;
        self.expect(TokenKind::Comma)?;
        let second = self.value_expression(0)?;
        self.expect(TokenKind::RightParen)?;
        let origin = self.origin_from(start);
        let unit = literal(origin.clone(), Scalar::string(unit));
        let name = if add { "timestampadd" } else { "timestampdiff" };
        Ok(call(
            origin,
            CallScope::Builtin,
            name,
            vec![unit, first, second],
        ))
    }

    pub(crate) fn cast(&mut self, start: usize, try_cast: bool) -> Result<Node, Error> {
        self.bump();
        self.bump();
        let value = if self.enter(CAST_WEIGHT) {
            self.expression()
        } else {
            Err(refuse::too_deep())
        };
        self.leave(CAST_WEIGHT);
        let value = value?;
        self.expect_keyword(Keyword::As)?;
        let to = self.cast_type()?;
        self.expect(TokenKind::RightParen)?;
        let mode = if try_cast {
            CastMode::Try
        } else {
            CastMode::Default
        };
        Ok(self.adopt_inside(cast_node(self.origin_from(start), value, to, mode)))
    }

    pub(crate) fn cast_type(&mut self) -> Result<WrittenType, Error> {
        let written = self.data_type()?;
        if self.options().preserve_char_varchar && !self.options().char_varchar_as_string {
            return Ok(written);
        }
        Ok(replace_char_varchar(written))
    }

    pub(crate) fn case(&mut self, start: usize) -> Result<Node, Error> {
        self.bump();
        let result = if self.enter(CASE_WEIGHT) {
            self.case_body(start)
        } else {
            Err(refuse::too_deep())
        };
        self.leave(CASE_WEIGHT);
        result
    }

    pub(crate) fn case_body(&mut self, start: usize) -> Result<Node, Error> {
        let subject = if self.is(Keyword::When) {
            None
        } else {
            Some(self.expression()?)
        };
        let mut branches = Vec::new();
        while self.eat_keyword(Keyword::When) {
            let condition = self.expression()?;
            self.require_keyword(Keyword::Then)?;
            let result = self.expression()?;
            branches.push((condition, result));
        }
        if branches.is_empty() {
            return Err(self.syntax_error());
        }
        let otherwise = if self.eat_keyword(Keyword::Else) {
            Some(self.expression()?)
        } else {
            None
        };
        self.expect_keyword(Keyword::End)?;
        Ok(self.adopt_inside(case_node(
            self.origin_from(start),
            subject.as_ref(),
            branches,
            otherwise,
        )))
    }

    pub(crate) fn substring(&mut self, start: usize) -> Result<Node, Error> {
        self.bump();
        self.bump();
        let mut args = vec![self.value_expression(0)?];
        if !self.eat_keyword(Keyword::From) {
            self.expect(TokenKind::Comma)?;
        }
        args.push(self.value_expression(0)?);
        if self.eat_keyword(Keyword::For) || self.eat(TokenKind::Comma) {
            args.push(self.value_expression(0)?);
        }
        self.expect(TokenKind::RightParen)?;
        Ok(call(
            self.origin_from(start),
            CallScope::Builtin,
            "substring",
            args,
        ))
    }

    pub(crate) fn trim(&mut self, start: usize) -> Result<Node, Error> {
        self.bump();
        self.bump();
        let name = if self.eat_keyword(Keyword::Leading) {
            "ltrim"
        } else if self.eat_keyword(Keyword::Trailing) {
            "rtrim"
        } else {
            self.eat_keyword(Keyword::Both);
            "trim"
        };
        let mut args = Vec::new();
        if !self.is(Keyword::From) {
            args.push(self.value_expression(0)?);
        }
        self.require_keyword(Keyword::From)?;
        args.push(self.value_expression(0)?);
        self.require(TokenKind::RightParen)?;
        Ok(call(
            self.origin_from(start),
            CallScope::Builtin,
            name,
            args,
        ))
    }

    pub(crate) fn overlay(&mut self, start: usize) -> Result<Node, Error> {
        self.bump();
        self.bump();
        let mut args = vec![self.value_expression(0)?];
        self.require_keyword(Keyword::Placing)?;
        args.push(self.value_expression(0)?);
        self.require_keyword(Keyword::From)?;
        args.push(self.value_expression(0)?);
        if self.eat_keyword(Keyword::For) {
            args.push(self.value_expression(0)?);
        }
        self.expect(TokenKind::RightParen)?;
        Ok(call(
            self.origin_from(start),
            CallScope::Builtin,
            "overlay",
            args,
        ))
    }
}

pub(crate) fn replace_char_varchar(written: WrittenType) -> WrittenType {
    match written {
        WrittenType::Spark(data_type) => WrittenType::Spark(replace_in(&data_type)),
        other @ (WrittenType::Extension(_) | WrittenType::Nested(_)) => other,
    }
}

fn replace_in(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Char(_) | DataType::Varchar(_) => DataType::String(Collation::utf8_binary()),
        DataType::Array {
            element,
            contains_null,
        } => DataType::array(replace_in(element), *contains_null),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => DataType::map(replace_in(key), replace_in(value), *value_contains_null),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    let data_type = replace_in(field.data_type());
                    repark_types::Field::new(field.name().to_string(), data_type, field.nullable())
                        .with_metadata_of(field)
                })
                .collect(),
        ),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => data_type.clone(),
    }
}
