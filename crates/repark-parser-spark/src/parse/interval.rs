use repark_error::{Condition, Error};
use repark_types::{
    CalendarIntervalValue, DayTimeField, DayTimeRange, DayTimeValue, Scalar, YearMonthField,
    YearMonthRange, YearMonthValue,
};

use crate::keyword::Keyword;
use crate::parse::refuse;
use crate::parse::{Node, Parser};
use crate::token::TokenKind;

mod legacy;

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;

const MULTI_UNITS: [Keyword; 20] = [
    Keyword::Nanosecond,
    Keyword::Nanoseconds,
    Keyword::Microsecond,
    Keyword::Microseconds,
    Keyword::Millisecond,
    Keyword::Milliseconds,
    Keyword::Second,
    Keyword::Seconds,
    Keyword::Minute,
    Keyword::Minutes,
    Keyword::Hour,
    Keyword::Hours,
    Keyword::Day,
    Keyword::Days,
    Keyword::Week,
    Keyword::Weeks,
    Keyword::Month,
    Keyword::Months,
    Keyword::Year,
    Keyword::Years,
];

const UNIT_WORDS: [(&str, i64); 9] = [
    ("year", 0),
    ("week", 1),
    ("day", 2),
    ("hour", 3),
    ("second", 4),
    ("month", 5),
    ("minute", 6),
    ("millisecond", 7),
    ("microsecond", 8),
];

const TO_UNITS: [Keyword; 6] = [
    Keyword::Second,
    Keyword::Minute,
    Keyword::Hour,
    Keyword::Day,
    Keyword::Month,
    Keyword::Year,
];

pub(crate) struct Calendar {
    pub(crate) months: i32,
    pub(crate) days: i32,
    pub(crate) micros: i64,
}

pub(crate) enum Failure {
    Spark(Condition, Vec<(&'static str, String)>),
    Plain(String),
}

struct Value {
    negative: bool,
    text: Option<String>,
    raw: String,
}

fn year_month_field(word: &str) -> Option<YearMonthField> {
    match word {
        "year" => Some(YearMonthField::Year),
        "month" => Some(YearMonthField::Month),
        _ => None,
    }
}

fn day_time_field(word: &str) -> Option<DayTimeField> {
    match word {
        "day" | "week" => Some(DayTimeField::Day),
        "hour" => Some(DayTimeField::Hour),
        "minute" => Some(DayTimeField::Minute),
        "second" | "millisecond" | "microsecond" => Some(DayTimeField::Second),
        _ => None,
    }
}

fn unit_word(text: &str) -> String {
    let lower = text.to_lowercase();
    lower
        .strip_suffix('s')
        .map_or(lower.clone(), str::to_string)
}

impl Parser<'_> {
    fn is_interval_value_at(&self, ahead: usize) -> (bool, usize) {
        let signed = usize::from(matches!(
            self.kind_at(ahead),
            TokenKind::Plus | TokenKind::Minus
        ));
        let at = ahead + signed;
        let kind = self.kind_at(at);
        if kind == TokenKind::Integer || kind == TokenKind::Decimal {
            return (true, at + 1);
        }
        if self.is_string_at(at) {
            let mut next = at + 1;
            while self.is_string_at(next) {
                next += 1;
            }
            return (true, next);
        }
        (false, at)
    }

    fn is_unit_at(&self, ahead: usize) -> bool {
        MULTI_UNITS.iter().any(|unit| self.is_at(ahead, *unit))
    }

    pub(crate) fn interval_follows(&self) -> bool {
        let (value, next) = self.is_interval_value_at(1);
        value && (self.is_unit_at(next) || TO_UNITS.iter().any(|unit| self.is_at(next, *unit)))
    }

    fn interval_value(&mut self) -> Result<Value, Error> {
        let start = self.at;
        let negative = self.kind() == TokenKind::Minus;
        if negative || self.kind() == TokenKind::Plus {
            self.bump();
        }
        let text = if self.is_string_at(0) {
            Some(self.unescaped_string()?)
        } else {
            self.bump();
            None
        };
        let raw = self.source_from(start).to_string();
        Ok(Value {
            negative,
            text,
            raw,
        })
    }

    fn signed(value: &Value) -> Option<String> {
        value.text.as_ref().map(|text| {
            if !value.negative {
                text.clone()
            } else if let Some(rest) = text.strip_prefix('-') {
                rest.to_string()
            } else {
                format!("-{text}")
            }
        })
    }

    pub(crate) fn interval(&mut self, start: usize) -> Result<Node, Error> {
        self.expect_keyword(Keyword::Interval)?;
        let body = self.at;
        let first = self.interval_value()?;
        if TO_UNITS.iter().any(|unit| self.is(*unit)) && self.is_at(1, Keyword::To) {
            let from = unit_word({
                let taken = self.bump();
                self.text_of(taken)
            });
            self.bump();
            if !TO_UNITS.iter().any(|unit| self.is(*unit)) {
                return Err(self.syntax_error());
            }
            let to = unit_word({
                let taken = self.bump();
                self.text_of(taken)
            });
            let error_start = self.at;
            let (more, next) = self.is_interval_value_at(0);
            if more
                && (self.is_unit_at(next) || TO_UNITS.iter().any(|unit| self.is_at(next, *unit)))
            {
                let _ = self.interval_value()?;
                if TO_UNITS.iter().any(|unit| self.is(*unit))
                    && self.is_at(1, Keyword::To)
                    && TO_UNITS.iter().any(|unit| self.is_at(2, *unit))
                {
                    self.bump();
                    self.bump();
                    self.bump();
                } else {
                    while self.is_unit_at(0) {
                        self.bump();
                        let (more, next) = self.is_interval_value_at(0);
                        if more && self.is_unit_at(next) {
                            let _ = self.interval_value()?;
                        }
                    }
                }
                return Err(self.built_error(error_start, Condition::LegacyMoreThanOneFromTo, &[]));
            }
            return self.unit_to_unit(start, body, &first, &from, &to);
        }
        let mut pairs = Vec::new();
        let mut value = first;
        loop {
            if !self.is_unit_at(0) {
                return Err(self.syntax_error());
            }
            let unit = {
                let taken = self.bump();
                self.text_of(taken)
            }
            .to_string();
            pairs.push((value, unit));
            let (more, next) = self.is_interval_value_at(0);
            if !(more
                && (self.is_unit_at(next) || TO_UNITS.iter().any(|unit| self.is_at(next, *unit))))
            {
                break;
            }
            let mark = self.at;
            value = self.interval_value()?;
            if TO_UNITS.iter().any(|unit| self.is(*unit)) && self.is_at(1, Keyword::To) {
                self.bump();
                self.bump();
                self.bump();
                return Err(self.built_error(mark, Condition::LegacyMoreThanOneFromTo, &[]));
            }
        }
        self.multi_units(start, body, &pairs)
    }

    fn multi_units(
        &self,
        start: usize,
        body: usize,
        pairs: &[(Value, String)],
    ) -> Result<Node, Error> {
        let mut text = String::new();
        for (value, unit) in pairs {
            let shown = match Self::signed(value) {
                Some(signed) => {
                    if value
                        .text
                        .as_deref()
                        .is_some_and(|t| t.chars().any(char::is_alphabetic))
                    {
                        let raw = value.text.clone().unwrap_or_default();
                        return Err(self.built_error(
                            body,
                            Condition::LegacyInvalidIntervalForm,
                            &[("value", raw)],
                        ));
                    }
                    signed
                }
                None => value.raw.clone(),
            };
            text.push(' ');
            text.push_str(&shown);
            text.push(' ');
            text.push_str(unit);
        }
        let calendar = match string_to_interval(&text) {
            Ok(calendar) => calendar,
            Err(Failure::Spark(condition, parameters)) => {
                return Err(refuse::bare(condition, &parameters));
            }
            Err(Failure::Plain(message)) => {
                return Err(Error::internal(message));
            }
        };
        if self.options().calendar_intervals {
            return Ok(self.literal(start, calendar_scalar(&calendar)));
        }
        let units: Vec<String> = pairs.iter().map(|(_, unit)| unit_word(unit)).collect();
        let value = self.ansi_interval(start, &calendar, &units)?;
        Ok(self.literal(start, value))
    }

    pub(crate) fn ansi_interval(
        &self,
        start: usize,
        calendar: &Calendar,
        units: &[String],
    ) -> Result<Scalar, Error> {
        let year_month: Vec<YearMonthField> =
            units.iter().filter_map(|u| year_month_field(u)).collect();
        let day_time: Vec<DayTimeField> = units
            .iter()
            .filter(|u| year_month_field(u).is_none())
            .filter_map(|u| day_time_field(u))
            .collect();
        if !year_month.is_empty() {
            if !day_time.is_empty() {
                let literal = self.source_from(start).to_string();
                return Err(self.built_error(
                    start,
                    Condition::LegacyMixedIntervalUnits,
                    &[("literal", literal)],
                ));
            }
            let low = year_month
                .iter()
                .min()
                .copied()
                .unwrap_or(YearMonthField::Year);
            let high = year_month
                .iter()
                .max()
                .copied()
                .unwrap_or(YearMonthField::Month);
            let range = YearMonthRange::new(low, high).map_err(|e| refuse::types(&e))?;
            return YearMonthValue::new(calendar.months, range)
                .map(Scalar::YearMonthInterval)
                .map_err(|e| refuse::types(&e));
        }
        let micros = duration(calendar).ok_or_else(|| {
            refuse::bare(Condition::IntervalArithmeticOverflowWithoutSuggestion, &[])
        })?;
        let low = day_time.iter().min().copied().unwrap_or(DayTimeField::Day);
        let high = day_time
            .iter()
            .max()
            .copied()
            .unwrap_or(DayTimeField::Second);
        let range = DayTimeRange::new(low, high).map_err(|e| refuse::types(&e))?;
        DayTimeValue::new(micros, range)
            .map(Scalar::DayTimeInterval)
            .map_err(|e| refuse::types(&e))
    }

    fn unit_to_unit(
        &self,
        start: usize,
        body: usize,
        value: &Value,
        from: &str,
        to: &str,
    ) -> Result<Node, Error> {
        let Some(text) = Self::signed(value) else {
            return Err(self.built_error(body, Condition::LegacyFromToValue, &[]));
        };
        let wrap = |failure: Failure| match failure {
            Failure::Spark(condition, parameters) => {
                let parameters: Vec<(&str, String)> = parameters;
                self.built_error(body, condition, &parameters)
            }
            Failure::Plain(message) => {
                self.built_error(body, Condition::LegacyFromToParse, &[("msg", message)])
            }
        };
        if from == "year" && to == "month" {
            let months = year_to_month(&text).map_err(wrap)?;
            let calendar = Calendar {
                months,
                days: 0,
                micros: 0,
            };
            if self.options().calendar_intervals {
                return Ok(self.literal(start, calendar_scalar(&calendar)));
            }
            let range = YearMonthRange::new(YearMonthField::Year, YearMonthField::Month)
                .map_err(|e| refuse::types(&e))?;
            let scalar = YearMonthValue::new(months, range)
                .map(Scalar::YearMonthInterval)
                .map_err(|e| refuse::types(&e))?;
            return Ok(self.literal(start, scalar));
        }
        let (Some(low), Some(high)) = (day_time_field(from), day_time_field(to)) else {
            return Err(self.built_error(
                body,
                Condition::InvalidIntervalFormatUnsupportedFromToExpression,
                &[
                    ("input", text),
                    ("from", from.to_string()),
                    ("to", to.to_string()),
                ],
            ));
        };
        if from == "week" || to == "week" || high <= low || from == "month" || to == "month" {
            return Err(self.built_error(
                body,
                Condition::InvalidIntervalFormatUnsupportedFromToExpression,
                &[
                    ("input", text),
                    ("from", from.to_string()),
                    ("to", to.to_string()),
                ],
            ));
        }
        let calendar = if self.options().legacy_day_time {
            legacy::day_time(&text, low, high).map_err(wrap)?
        } else {
            let micros = day_to_second(&text, low, high).map_err(wrap)?;
            Calendar {
                months: 0,
                days: i32::try_from(micros / MICROS_PER_DAY).unwrap_or_default(),
                micros: micros % MICROS_PER_DAY,
            }
        };
        if self.options().calendar_intervals {
            return Ok(self.literal(start, calendar_scalar(&calendar)));
        }
        let micros = duration(&calendar).ok_or_else(|| {
            refuse::bare(Condition::IntervalArithmeticOverflowWithoutSuggestion, &[])
        })?;
        let range = DayTimeRange::new(low, high).map_err(|e| refuse::types(&e))?;
        let scalar = DayTimeValue::new(micros, range)
            .map(Scalar::DayTimeInterval)
            .map_err(|e| refuse::types(&e))?;
        Ok(self.literal(start, scalar))
    }

    pub(crate) fn typed_interval(&self, start: usize, value: &str) -> Result<Node, Error> {
        let Ok(calendar) = string_to_interval(value) else {
            return Err(refuse::typed_literal(self, start, "INTERVAL", value));
        };
        if self.options().calendar_intervals {
            return Ok(self.literal(start, calendar_scalar(&calendar)));
        }
        let units: Vec<String> = value
            .split(|c: char| c.is_whitespace())
            .map(unit_word)
            .filter(|word| {
                word != "interval"
                    && !word.is_empty()
                    && word.chars().all(|c| c.is_ascii_lowercase())
            })
            .collect();
        let scalar = self.ansi_interval(start, &calendar, &units)?;
        Ok(self.literal(start, scalar))
    }
}

fn calendar_scalar(calendar: &Calendar) -> Scalar {
    Scalar::CalendarInterval(CalendarIntervalValue {
        months: calendar.months,
        days: calendar.days,
        micros: calendar.micros,
    })
}

fn duration(calendar: &Calendar) -> Option<i64> {
    let months = (31 * MICROS_PER_DAY).checked_mul(i64::from(calendar.months))?;
    let days = MICROS_PER_DAY.checked_mul(i64::from(calendar.days))?;
    calendar.micros.checked_add(days.checked_add(months)?)
}

fn spark(condition: Condition, input: &str) -> Failure {
    Failure::Spark(condition, vec![("input", input.to_string())])
}

fn java_words(text: &str) -> Vec<&str> {
    let mut words: Vec<&str> = text
        .split(|c: char| c.is_ascii_whitespace())
        .filter(|word| !word.is_empty())
        .collect();
    if text.starts_with(|c: char| c.is_ascii_whitespace()) {
        words.insert(0, "");
    }
    words
}

fn spark_word(condition: Condition, input: &str, bytes: &[u8], at: usize) -> Failure {
    let text = String::from_utf8_lossy(bytes);
    let all = java_words(&text);
    let right = java_words(text.get(at.min(text.len())..).unwrap_or_default()).len();
    let word = all
        .get(all.len().saturating_sub(right.max(1)))
        .map_or_else(String::new, |word| (*word).to_string());
    Failure::Spark(
        condition,
        vec![
            ("input", input.to_string()),
            ("number", word.clone()),
            ("value", word.clone()),
            ("unit", word),
        ],
    )
}

pub(crate) fn string_to_interval(input: &str) -> Result<Calendar, Failure> {
    let trimmed = input.trim_matches(|c: char| c <= ' ');
    let lower = trimmed.to_lowercase();
    let bytes = lower.as_bytes();
    if bytes.is_empty() {
        return Err(spark(
            Condition::InvalidIntervalFormatUnrecognizedNumber,
            input,
        ));
    }
    let fail = |condition, at| spark_word(condition, input, bytes, at);
    let mut at = 0usize;
    if lower.starts_with("interval") {
        if bytes.len() == 8 {
            return Err(spark(
                Condition::InvalidIntervalFormatUnrecognizedNumber,
                input,
            ));
        }
        if !bytes.get(8).is_some_and(u8::is_ascii_whitespace) {
            return Err(spark(Condition::InvalidIntervalFormatInvalidValue, input));
        }
        at = 9;
    }
    let mut months: i32 = 0;
    let mut days: i32 = 0;
    let mut micros: i64 = 0;
    let overflow = || spark(Condition::InvalidIntervalFormatArithmeticException, input);
    loop {
        while bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
            at += 1;
        }
        if at >= bytes.len() {
            break;
        }
        let mut negative = false;
        match bytes.get(at) {
            Some(b'-') => {
                negative = true;
                at += 1;
            }
            Some(b'+') => at += 1,
            Some(b'0'..=b'9' | b'.') => {}
            Some(_) | None => {
                return Err(fail(Condition::InvalidIntervalFormatUnrecognizedNumber, at));
            }
        }
        while bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
            at += 1;
        }
        let (value, fraction, scale) = interval_number(bytes, &mut at, input)?;
        if !bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
            return Err(fail(Condition::InvalidIntervalFormatInvalidValue, at));
        }
        while bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
            at += 1;
        }
        if at >= bytes.len() {
            return Err(fail(Condition::InvalidIntervalFormatInvalidValue, at));
        }
        if bytes.get(at) != Some(&b's') && scale >= 0 {
            return Err(fail(Condition::InvalidIntervalFormatInvalidFraction, at));
        }
        let (value, fraction) = if negative {
            (-value, -fraction)
        } else {
            (value, fraction)
        };
        let rest = lower.get(at..).unwrap_or_default();
        let Some((word, kind)) = UNIT_WORDS.iter().find(|(word, _)| rest.starts_with(word)) else {
            return Err(fail(Condition::InvalidIntervalFormatInvalidUnit, at));
        };
        apply_unit(*kind, value, fraction, &mut months, &mut days, &mut micros)
            .ok_or_else(overflow)?;
        at += word.len();
        if bytes.get(at) == Some(&b's') {
            at += 1;
        }
        if at < bytes.len() && !bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
            return Err(fail(Condition::InvalidIntervalFormatInvalidUnit, at));
        }
    }
    Ok(Calendar {
        months,
        days,
        micros,
    })
}

fn interval_number(bytes: &[u8], at: &mut usize, input: &str) -> Result<(i64, i64, i64), Failure> {
    let overflow = || spark(Condition::InvalidIntervalFormatArithmeticException, input);
    let mut value: i64 = 0;
    let mut fraction: i64 = 0;
    let mut scale: i64 = -1;
    let point_prefixed = bytes.get(*at) == Some(&b'.');
    let mut digits = 0;
    while let Some(byte) = bytes.get(*at).copied() {
        if byte.is_ascii_digit() {
            value = value
                .checked_mul(10)
                .and_then(|v| v.checked_add(i64::from(byte - b'0')))
                .ok_or_else(overflow)?;
            digits += 1;
            *at += 1;
        } else {
            break;
        }
    }
    if bytes.get(*at) == Some(&b'.') {
        *at += 1;
        scale = 100_000_000;
        let initial = scale;
        while let Some(byte) = bytes.get(*at).copied() {
            if byte.is_ascii_digit() {
                if scale <= 0 {
                    return Err(spark_word(
                        Condition::InvalidIntervalFormatInvalidPrecision,
                        input,
                        bytes,
                        *at,
                    ));
                }
                fraction += i64::from(byte - b'0') * scale;
                scale /= 10;
                *at += 1;
            } else {
                break;
            }
        }
        if point_prefixed && scale == initial {
            return Err(spark_word(
                Condition::InvalidIntervalFormatInvalidValue,
                input,
                bytes,
                *at,
            ));
        }
        fraction /= 1000;
    } else if digits == 0 {
        return Err(spark_word(
            Condition::InvalidIntervalFormatInvalidValue,
            input,
            bytes,
            *at,
        ));
    }
    Ok((value, fraction, scale))
}

fn apply_unit(
    kind: i64,
    value: i64,
    fraction: i64,
    months: &mut i32,
    days: &mut i32,
    micros: &mut i64,
) -> Option<()> {
    let int = |v: i64| i32::try_from(v).ok();
    match kind {
        0 => *months = months.checked_add(int(value.checked_mul(12)?)?)?,
        1 => *days = days.checked_add(int(value.checked_mul(7)?)?)?,
        2 => *days = days.checked_add(int(value)?)?,
        3 => *micros = micros.checked_add(value.checked_mul(MICROS_PER_HOUR)?)?,
        4 => {
            *micros = micros
                .checked_add(value.checked_mul(MICROS_PER_SECOND)?)?
                .checked_add(fraction)?;
        }
        5 => *months = months.checked_add(int(value)?)?,
        6 => *micros = micros.checked_add(value.checked_mul(MICROS_PER_MINUTE)?)?,
        7 => *micros = micros.checked_add(value.checked_mul(1000)?)?,
        _ => *micros = micros.checked_add(value)?,
    }
    Some(())
}

fn sign_of(first: Option<char>, second: Option<char>) -> i64 {
    match (first, second) {
        (Some('-'), Some('-')) => 1,
        (Some('-'), _) | (_, Some('-')) => -1,
        _ => 1,
    }
}

fn split_sign(text: &str) -> (Option<char>, &str) {
    match text.chars().next() {
        Some(c @ ('+' | '|' | '-')) => (Some(c), text.get(1..).unwrap_or_default()),
        _ => (None, text),
    }
}

fn digits(text: &str, low: usize, high: usize) -> bool {
    (low..=high).contains(&text.len()) && text.bytes().all(|b| b.is_ascii_digit())
}

fn ranged(name: &str, text: &str, low: i64, high: i64) -> Result<i64, Failure> {
    let value: i64 = text
        .parse()
        .map_err(|_| Failure::Plain(format!("For input string: \"{text}\"")))?;
    if value < low || value > high {
        return Err(Failure::Plain(format!(
            "requirement failed: {name} {value} outside range [{low}, {high}]"
        )));
    }
    Ok(value)
}

fn year_to_month(input: &str) -> Result<i32, Failure> {
    let trimmed = input.trim_matches(|c: char| c <= ' ');
    let unmatched = || {
        Failure::Spark(
            Condition::InvalidIntervalFormatUnmatchedFormatString,
            vec![
                ("intervalStr", "year-month".to_string()),
                (
                    "supportedFormat",
                    "`[+|-]y-m`, `INTERVAL [+|-]'[+|-]y-m' YEAR TO MONTH`".to_string(),
                ),
                ("typeName", "interval year to month".to_string()),
                ("input", input.to_string()),
            ],
        )
    };
    let (sign, body) = split_sign(trimmed);
    let Some((years, months)) = body.split_once('-') else {
        return Err(unmatched());
    };
    if !digits(years, 1, usize::MAX) || !digits(months, 1, usize::MAX) {
        return Err(unmatched());
    }
    let parse = || -> Result<i32, Failure> {
        let years = ranged("year", years, 0, i64::from(i32::MAX / 12))?;
        let months = ranged("month", months, 0, 11)?;
        i32::try_from(sign_of(sign, None) * (years * 12 + months))
            .map_err(|_| Failure::Plain("integer overflow".to_string()))
    };
    parse().map_err(|failure| match failure {
        Failure::Plain(_) => Failure::Spark(
            Condition::InvalidIntervalFormatIntervalParsing,
            vec![
                ("input", trimmed.to_string()),
                ("interval", "year-month".to_string()),
            ],
        ),
        other @ Failure::Spark(..) => other,
    })
}

fn second_nano(text: &str, low: i64, high: i64) -> Result<i64, Failure> {
    let (whole, fraction) = match text.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (text, None),
    };
    let seconds = if whole.is_empty() && fraction.is_some() {
        0
    } else {
        ranged("second", whole, low, high)? * MICROS_PER_SECOND
    };
    let nanos = match fraction {
        Some(fraction) => {
            let aligned: String = format!("{fraction}000000000")
                .chars()
                .take(9.max(fraction.len()))
                .collect();
            let value = ranged("nanosecond", &aligned, 0, 999_999_999)? / 1000;
            if seconds < 0 || whole.starts_with('-') {
                -value
            } else {
                value
            }
        }
        None => 0,
    };
    Ok(seconds + nanos)
}

fn day_to_second(input: &str, low: DayTimeField, high: DayTimeField) -> Result<i64, Failure> {
    let trimmed = input.trim_matches(|c: char| c <= ' ');
    let unmatched = || {
        let type_name = if low == high {
            format!("interval {}", low.word())
        } else {
            format!("interval {} to {}", low.word(), high.word())
        };
        Failure::Spark(
            Condition::InvalidIntervalFormatUnmatchedFormatStringWithNotice,
            vec![
                ("intervalStr", "day-time".to_string()),
                ("supportedFormat", supported(low, high)),
                ("typeName", type_name),
                ("input", input.to_string()),
            ],
        )
    };
    let (sign, body) = split_sign(trimmed);
    let sign = sign_of(sign, None);
    let (day, clock) = match low {
        DayTimeField::Day => match body.split_once(' ') {
            Some((day, clock)) if digits(day, 1, 9) => (Some(day), clock),
            Some(_) | None => return Err(unmatched()),
        },
        DayTimeField::Hour | DayTimeField::Minute | DayTimeField::Second => (None, body),
    };
    let pieces: Vec<&str> = clock.split(':').collect();
    let expected = match (low, high) {
        (DayTimeField::Day, DayTimeField::Hour) => 1,
        (DayTimeField::Day | DayTimeField::Hour, DayTimeField::Minute)
        | (DayTimeField::Minute, DayTimeField::Second) => 2,
        (DayTimeField::Day | DayTimeField::Hour, DayTimeField::Second) => 3,
        _ => return Err(unmatched()),
    };
    if pieces.len() != expected {
        return Err(unmatched());
    }
    let first_bound = match low {
        DayTimeField::Day => 2,
        DayTimeField::Hour => 10,
        DayTimeField::Minute => 12,
        DayTimeField::Second => 13,
    };
    for (index, piece) in pieces.iter().enumerate() {
        let bound = if index == 0 && low != DayTimeField::Day {
            first_bound
        } else {
            2
        };
        let last = index + 1 == pieces.len() && high == DayTimeField::Second;
        let (whole, fraction) = match piece.split_once('.') {
            Some((whole, fraction)) if last => (whole, Some(fraction)),
            Some(_) => return Err(unmatched()),
            None => (*piece, None),
        };
        if !digits(whole, 1, bound) || fraction.is_some_and(|f| !digits(f, 1, 9)) {
            return Err(unmatched());
        }
    }
    let mut micros: i64 = 0;
    let add = |micros: i64, part: i64| {
        micros
            .checked_add(sign * part)
            .ok_or_else(|| Failure::Plain("long overflow".to_string()))
    };
    if let Some(day) = day {
        micros = add(micros, ranged("day", day, 0, 106_751_991)? * MICROS_PER_DAY)?;
    }
    let mut field = low;
    if low == DayTimeField::Day {
        field = DayTimeField::Hour;
    }
    for piece in &pieces {
        let first = day.is_none() && field == low;
        let part = match field {
            DayTimeField::Hour => {
                let high = if first { 2_562_047_788 } else { 23 };
                ranged("hour", piece, 0, high)? * MICROS_PER_HOUR
            }
            DayTimeField::Minute => {
                let high = if first { 153_722_867_280 } else { 59 };
                ranged("minute", piece, 0, high)? * MICROS_PER_MINUTE
            }
            DayTimeField::Second => second_nano(piece, 0, 59)?,
            DayTimeField::Day => 0,
        };
        micros = add(micros, part)?;
        field = match field {
            DayTimeField::Day => DayTimeField::Hour,
            DayTimeField::Hour => DayTimeField::Minute,
            DayTimeField::Minute | DayTimeField::Second => DayTimeField::Second,
        };
    }
    Ok(micros)
}

fn supported(low: DayTimeField, high: DayTimeField) -> String {
    let pattern = match (low, high) {
        (DayTimeField::Day, DayTimeField::Hour) => "d h",
        (DayTimeField::Day, DayTimeField::Minute) => "d h:m",
        (DayTimeField::Day, DayTimeField::Second) => "d h:m:s.n",
        (DayTimeField::Hour, DayTimeField::Minute) => "h:m",
        (DayTimeField::Hour, DayTimeField::Second) => "h:m:s.n",
        (DayTimeField::Minute, DayTimeField::Second) => "m:s.n",
        _ => "",
    };
    format!(
        "`[+|-]{pattern}`, `INTERVAL [+|-]'[+|-]{pattern}' {} TO {}`",
        low.word().to_uppercase(),
        high.word().to_uppercase()
    )
}
