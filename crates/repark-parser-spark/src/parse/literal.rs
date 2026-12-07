use repark_error::Error;
use repark_plan_spec::{ExprKind, Parameter};
use repark_types::{DataType, DecimalType, DecimalValue, Scalar, TimePrecision, TimeValue};

use crate::keyword::Keyword;
use crate::parse::datetime::{Stamp, parse_date, parse_time, parse_timestamp};
use crate::parse::expression::node;
use crate::parse::refuse;
use crate::parse::{Node, Parser};
use crate::token::{Token, TokenKind};

const NUMBERS: [TokenKind; 9] = [
    TokenKind::Integer,
    TokenKind::Decimal,
    TokenKind::Exponent,
    TokenKind::BigintNumber,
    TokenKind::SmallintNumber,
    TokenKind::TinyintNumber,
    TokenKind::DoubleNumber,
    TokenKind::FloatNumber,
    TokenKind::BigDecimalNumber,
];

const TYPED: [Keyword; 7] = [
    Keyword::Date,
    Keyword::Time,
    Keyword::Timestamp,
    Keyword::TimestampLtz,
    Keyword::TimestampNtz,
    Keyword::Interval,
    Keyword::X,
];

pub(crate) struct BigDecimal {
    pub(crate) unscaled: i128,
    pub(crate) scale: i32,
    pub(crate) precision: u32,
    pub(crate) digits: String,
}

pub(crate) fn big_decimal(text: &str) -> Option<BigDecimal> {
    let (negative, body) = match text.as_bytes().first() {
        Some(b'-') => (true, text.get(1..)?),
        Some(b'+') => (false, text.get(1..)?),
        Some(_) | None => (false, text),
    };
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(at) => (body.get(..at)?, body.get(at + 1..)?.parse::<i32>().ok()?),
        None => (body, 0),
    };
    let (whole, fraction) = match mantissa.find('.') {
        Some(at) => (mantissa.get(..at)?, mantissa.get(at + 1..)?),
        None => (mantissa, ""),
    };
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let all = format!("{whole}{fraction}");
    let trimmed = all.trim_start_matches('0');
    let digits = if trimmed.is_empty() { "0" } else { trimmed }.to_string();
    let scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    let precision = u32::try_from(digits.len()).ok()?;
    let unscaled = if digits.len() <= 38 {
        let value: i128 = digits.parse().ok()?;
        if negative { -value } else { value }
    } else {
        0
    };
    Some(BigDecimal {
        unscaled,
        scale,
        precision,
        digits,
    })
}

impl BigDecimal {
    fn fits(&self, low: i128, high: i128) -> bool {
        if self.scale < 0 || self.precision > 38 {
            return self.digits == "0";
        }
        let divisor = 10i128.checked_pow(u32::try_from(self.scale).unwrap_or(0));
        match divisor {
            Some(divisor) => {
                let floor = self.unscaled.div_euclid(divisor);
                let exact = self.unscaled.rem_euclid(divisor) == 0;
                floor >= low && (floor < high || floor == high && exact)
            }
            None => self.digits == "0",
        }
    }

    fn integral(&self) -> Option<i128> {
        (self.scale == 0 && self.precision <= 38).then_some(self.unscaled)
    }
}

impl Parser<'_> {
    pub(crate) fn is_number_at(&self, ahead: usize) -> bool {
        NUMBERS.contains(&self.kind_at(ahead))
    }

    pub(crate) fn constant(&mut self) -> Result<Option<Node>, Error> {
        let start = self.at;
        let kind = self.kind();
        if kind == TokenKind::Keyword(Keyword::Null) {
            self.bump();
            return Ok(Some(self.literal(start, Scalar::Null(DataType::Null))));
        }
        if kind == TokenKind::Question {
            self.bump();
            let index = self.positional;
            self.positional += 1;
            return Ok(Some(node(
                self.origin_from(start),
                ExprKind::Parameter {
                    marker: Parameter::Positional { index },
                },
            )));
        }
        if kind == TokenKind::Colon && self.is_word_at(1) {
            self.bump();
            let name = self.simple_identifier()?;
            return Ok(Some(node(
                self.origin_from(start),
                ExprKind::Parameter {
                    marker: Parameter::Named { name },
                },
            )));
        }
        if self.is(Keyword::Interval) && self.interval_follows() {
            return self.interval(start).map(Some);
        }
        if self.options().words.double_quoted_identifiers
            && self.kind_at(1) == TokenKind::DoubleQuoted
            && (self.is_word_at(0) || TYPED.iter().any(|typed| self.is(*typed)))
            && !self.is(Keyword::Interval)
        {
            return Err(self.syntax_error_at(self.token_at(self.at + 1)));
        }
        if let TokenKind::Keyword(keyword) = kind
            && TYPED.contains(&keyword)
            && self.is_string_at(1)
        {
            return self.typed(start, keyword).map(Some);
        }
        if self.is_word_at(0) && self.is_string_at(1) && !self.is(Keyword::Interval) {
            let current = self.token();
            let shown = self.text_of(current).to_string();
            self.bump();
            self.bump();
            return Err(refuse::unsupported_typed_literal(self, start, &shown));
        }
        if NUMBERS.contains(&kind)
            || (kind == TokenKind::Minus && NUMBERS.contains(&self.kind_at(1)))
        {
            return self.number(start).map(Some);
        }
        if kind == TokenKind::Keyword(Keyword::True) || kind == TokenKind::Keyword(Keyword::False) {
            let truth = self.bump().kind == TokenKind::Keyword(Keyword::True);
            return Ok(Some(self.literal(start, Scalar::Boolean(truth))));
        }
        if self.is_string_at(0) {
            let value = self.string_literal()?;
            return Ok(Some(self.literal(start, Scalar::string(value))));
        }
        Ok(None)
    }

    pub(crate) fn literal(&self, start: usize, value: Scalar) -> Node {
        node(self.origin_from(start), ExprKind::Literal { value })
    }

    fn number(&mut self, start: usize) -> Result<Node, Error> {
        let negative = self.eat(TokenKind::Minus);
        let token = self.bump();
        let raw = self.text_of(token);
        let sign = if negative { "-" } else { "" };
        let suffix = if token.kind == TokenKind::BigDecimalNumber {
            2
        } else {
            usize::from(
                [
                    TokenKind::BigintNumber,
                    TokenKind::SmallintNumber,
                    TokenKind::TinyintNumber,
                    TokenKind::DoubleNumber,
                    TokenKind::FloatNumber,
                ]
                .contains(&token.kind),
            )
        };
        let stripped = format!(
            "{sign}{}",
            raw.get(..raw.len() - suffix).unwrap_or_default()
        );
        let value = self.number_value(start, token, &stripped)?;
        let built = self.literal(start, value);
        if token.kind == TokenKind::BigDecimalNumber {
            self.inherits_value(&built.origin);
        }
        Ok(built)
    }

    fn number_value(&self, start: usize, token: Token, text: &str) -> Result<Scalar, Error> {
        let parsed = big_decimal(text).ok_or_else(|| refuse::number_format(text))?;
        let ranged = |low: i128, high: i128, name: &str, low_text: &str, high_text: &str| {
            if parsed.fits(low, high) {
                Ok(())
            } else {
                Err(refuse::numeric_range(
                    self, start, text, low_text, high_text, name,
                ))
            }
        };
        let kind = token.kind;
        if kind == TokenKind::Integer {
            return match parsed.integral() {
                Some(value) if i32::try_from(value).is_ok() => {
                    Ok(Scalar::Integer(i32::try_from(value).unwrap_or_default()))
                }
                Some(value) if i64::try_from(value).is_ok() => {
                    Ok(Scalar::Long(i64::try_from(value).unwrap_or_default()))
                }
                Some(_) | None => Self::decimal(&parsed),
            };
        }
        if kind == TokenKind::TinyintNumber {
            ranged(-128, 127, "tinyint", "-128", "127")?;
            let value = i8::try_from(parsed.integral().unwrap_or_default()).unwrap_or_default();
            return Ok(Scalar::Byte(value));
        }
        if kind == TokenKind::SmallintNumber {
            ranged(-32768, 32767, "smallint", "-32768", "32767")?;
            let value = i16::try_from(parsed.integral().unwrap_or_default()).unwrap_or_default();
            return Ok(Scalar::Short(value));
        }
        if kind == TokenKind::BigintNumber {
            ranged(
                i128::from(i64::MIN),
                i128::from(i64::MAX),
                "bigint",
                "-9223372036854775808",
                "9223372036854775807",
            )?;
            let value = i64::try_from(parsed.integral().unwrap_or_default()).unwrap_or_default();
            return Ok(Scalar::Long(value));
        }
        if kind == TokenKind::FloatNumber {
            return self.float(start, text);
        }
        let double = kind == TokenKind::DoubleNumber
            || (kind == TokenKind::Exponent && !self.options().exponent_as_decimal);
        if double {
            let value: f64 = text.parse().map_err(|_| refuse::number_format(text))?;
            if value.is_infinite() {
                return Err(refuse::numeric_range(
                    self,
                    start,
                    text,
                    "-1.7976931348623157E+308",
                    "1.7976931348623157E+308",
                    "double",
                ));
            }
            return Ok(Scalar::Double(value));
        }
        Self::decimal(&parsed).map_err(|error| {
            if kind == TokenKind::BigDecimalNumber {
                error.with_context(self.fragment(self.span_from(start)))
            } else {
                error
            }
        })
    }

    fn float(&self, start: usize, text: &str) -> Result<Scalar, Error> {
        let wide: f64 = text.parse().map_err(|_| refuse::number_format(text))?;
        if wide.abs() > f64::from(f32::MAX) {
            return Err(refuse::numeric_range(
                self,
                start,
                text,
                "-3.4028234663852886E+38",
                "3.4028234663852886E+38",
                "float",
            ));
        }
        let value: f32 = text.parse().map_err(|_| refuse::number_format(text))?;
        Ok(Scalar::Float(value))
    }

    fn decimal(parsed: &BigDecimal) -> Result<Scalar, Error> {
        let (unscaled, scale, precision) = if parsed.scale < 0 {
            let shift = u32::try_from(-parsed.scale).unwrap_or(u32::MAX);
            let unscaled = 10i128
                .checked_pow(shift)
                .and_then(|factor| parsed.unscaled.checked_mul(factor));
            match unscaled {
                Some(value) => (value, 0, parsed.precision + shift),
                None => (0, 0, parsed.precision + shift),
            }
        } else {
            let scale = u32::try_from(parsed.scale).unwrap_or(0);
            (parsed.unscaled, scale, parsed.precision.max(scale))
        };
        let data_type =
            DecimalType::new(precision, scale).map_err(|error| refuse::types(&error))?;
        DecimalValue::new(unscaled, data_type)
            .map(Scalar::Decimal)
            .map_err(|error| refuse::types(&error))
    }

    fn typed(&mut self, start: usize, keyword: Keyword) -> Result<Node, Error> {
        let type_token = self.bump();
        let value = self.single_string()?;
        let shown = self.text_of(type_token).to_uppercase();
        let invalid = |parser: &Self| refuse::typed_literal(parser, start, &shown, &value);
        let options = *self.options();
        let scalar = if keyword == Keyword::Date {
            match special_date(&value) {
                Some(Special::Epoch) => Scalar::Date(0),
                Some(Special::Clock) => return Err(refuse::clock()),
                None => parse_date(&value)
                    .map(Scalar::Date)
                    .ok_or_else(|| invalid(self))?,
            }
        } else if keyword == Keyword::Time {
            parse_time(&value)
                .and_then(|nanos| {
                    TimePrecision::new(6)
                        .ok()
                        .and_then(|precision| TimeValue::new(nanos, precision).ok())
                })
                .map(Scalar::Time)
                .ok_or_else(|| invalid(self))?
        } else if keyword == Keyword::TimestampNtz {
            self.timestamp_ntz(&value, invalid)?
        } else if keyword == Keyword::Timestamp && options.timestamp_ntz {
            let zoned = special_timestamp(&value).is_none()
                && parse_timestamp(&value)
                    .is_some_and(|stamp| stamp.zone.is_some() || stamp.region);
            if zoned {
                self.timestamp_ltz(&value, invalid)?
            } else {
                self.timestamp_ntz(&value, invalid)?
            }
        } else if keyword == Keyword::Timestamp || keyword == Keyword::TimestampLtz {
            self.timestamp_ltz(&value, invalid)?
        } else if keyword == Keyword::Interval {
            return self.typed_interval(start, &value);
        } else {
            match unhex(&value) {
                Some(bytes) => Scalar::Binary(bytes),
                None => return Err(refuse::typed_literal(self, start, "X", &value)),
            }
        };
        Ok(self.literal(start, scalar))
    }

    fn timestamp_ntz(
        &self,
        value: &str,
        invalid: impl Fn(&Self) -> Error,
    ) -> Result<Scalar, Error> {
        match special_timestamp(value) {
            Some(Special::Epoch) => return Ok(Scalar::TimestampNtz(0)),
            Some(Special::Clock) => return Err(refuse::clock()),
            None => {}
        }
        match parse_timestamp(value) {
            Some(Stamp {
                micros,
                just_time: false,
                ..
            }) => Ok(Scalar::TimestampNtz(micros)),
            Some(_) | None => Err(invalid(self)),
        }
    }

    fn timestamp_ltz(
        &self,
        value: &str,
        invalid: impl Fn(&Self) -> Error,
    ) -> Result<Scalar, Error> {
        match special_timestamp(value) {
            Some(Special::Epoch) => return Ok(Scalar::Timestamp(0)),
            Some(Special::Clock) => return Err(refuse::clock()),
            None => {}
        }
        let Some(stamp) = parse_timestamp(value) else {
            return Err(invalid(self));
        };
        if stamp.just_time {
            return Err(refuse::clock());
        }
        let offset = match stamp.zone {
            Some(Ok(seconds)) => seconds,
            Some(Err(())) => return Err(invalid(self)),
            None if stamp.region => return Err(refuse::zone_rules()),
            None => match self.options().zone_offset_seconds {
                Some(seconds) => seconds,
                None => return Err(refuse::zone_rules()),
            },
        };
        Ok(Scalar::Timestamp(
            stamp.micros - i64::from(offset) * 1_000_000,
        ))
    }
}

enum Special {
    Epoch,
    Clock,
}

fn special_word(value: &str) -> Option<String> {
    let trimmed = value.trim_matches(|c: char| c <= ' ');
    let word: String = trimmed
        .chars()
        .take_while(char::is_ascii_alphabetic)
        .collect::<String>()
        .to_ascii_lowercase();
    (!word.is_empty()).then_some(word)
}

fn special_date(value: &str) -> Option<Special> {
    let trimmed = value.trim_matches(|c: char| c <= ' ').to_ascii_lowercase();
    let word = special_word(value)?;
    let rest = trimmed.get(word.len()..).unwrap_or_default();
    if !rest.is_empty() && !rest.starts_with(' ') {
        return None;
    }
    match word.as_str() {
        "epoch" => Some(Special::Epoch),
        "now" | "today" | "yesterday" | "tomorrow" => Some(Special::Clock),
        _ => None,
    }
}

fn special_timestamp(value: &str) -> Option<Special> {
    special_date(value)
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let digits: Vec<u8> = text
        .chars()
        .map(|c| c.to_digit(16).and_then(|d| u8::try_from(d).ok()))
        .collect::<Option<Vec<u8>>>()?;
    let mut out = Vec::with_capacity(digits.len().div_ceil(2));
    let mut rest = digits.as_slice();
    if rest.len() % 2 == 1 {
        out.push(*rest.first()?);
        rest = rest.get(1..)?;
    }
    for pair in rest.chunks(2) {
        out.push(pair.first()? * 16 + pair.get(1)?);
    }
    Some(out)
}
