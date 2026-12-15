mod tree;

use std::sync::Arc;

use repark_error::{Condition, Error};

use crate::collate::Collation;
use crate::columns::Field;
use crate::failure::{integer_out_of_range, out_of_range, refuse};

pub const MAX_DECIMAL_PRECISION: u8 = 38;
pub const DEFAULT_DECIMAL: (u8, u8) = (10, 0);
pub const MAX_TIME_PRECISION: u8 = 6;
pub const DEFAULT_TIME_PRECISION: u8 = 6;
pub const MAX_CHAR_LENGTH: u32 = 2_147_483_647;
pub const GEOMETRY_SRIDS: [i32; 3] = [0, 3857, 4326];
pub const GEOGRAPHY_SRIDS: [i32; 1] = [4326];

pub enum DataType {
    Null,
    Boolean,
    Byte,
    Short,
    Integer,
    Long,
    Float,
    Double,
    Decimal(DecimalType),
    String(Collation),
    Char(CharLength),
    Varchar(CharLength),
    Binary,
    Date,
    Timestamp,
    TimestampNtz,
    TimestampNs,
    TimestampTzNs,
    Time(TimePrecision),
    CalendarInterval,
    YearMonthInterval(YearMonthRange),
    DayTimeInterval(DayTimeRange),
    Array {
        element: Arc<DataType>,
        contains_null: bool,
    },
    Map {
        key: Arc<DataType>,
        value: Arc<DataType>,
        value_contains_null: bool,
    },
    Struct(Vec<Field>),
    Variant,
    Geometry(GeometrySrid),
    Geography(GeographySrid),
}

impl DataType {
    #[must_use]
    pub fn string() -> Self {
        Self::String(Collation::utf8_binary())
    }

    #[must_use]
    pub fn array(element: DataType, contains_null: bool) -> Self {
        Self::Array {
            element: Arc::new(element),
            contains_null,
        }
    }

    #[must_use]
    pub fn map(key: DataType, value: DataType, value_contains_null: bool) -> Self {
        Self::Map {
            key: Arc::new(key),
            value: Arc::new(value),
            value_contains_null,
        }
    }

    pub fn decimal(precision: u32, scale: u32) -> Result<Self, Error> {
        DecimalType::new(precision, scale).map(Self::Decimal)
    }

    pub fn char(length: u64) -> Result<Self, Error> {
        CharLength::new(length).map(Self::Char)
    }

    pub fn varchar(length: u64) -> Result<Self, Error> {
        CharLength::new(length).map(Self::Varchar)
    }

    pub fn time(precision: u32) -> Result<Self, Error> {
        TimePrecision::new(precision).map(Self::Time)
    }

    pub fn year_month(start: YearMonthField, end: YearMonthField) -> Result<Self, Error> {
        YearMonthRange::new(start, end).map(Self::YearMonthInterval)
    }

    pub fn day_time(start: DayTimeField, end: DayTimeField) -> Result<Self, Error> {
        DayTimeRange::new(start, end).map(Self::DayTimeInterval)
    }

    #[must_use]
    pub fn is_nanos(&self) -> bool {
        matches!(self, Self::TimestampNs | Self::TimestampTzNs)
    }

    #[must_use]
    pub fn holds_nanos(&self) -> bool {
        self.distinct_parts().into_iter().any(DataType::is_nanos)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DecimalType {
    precision: u8,
    scale: u8,
}

impl DecimalType {
    pub fn new(precision: u32, scale: u32) -> Result<Self, Error> {
        let max = u32::from(MAX_DECIMAL_PRECISION);
        if scale > precision {
            return Err(refuse(
                Condition::LegacyErrorTemp1228,
                &[
                    ("scale", scale.to_string()),
                    ("precision", precision.to_string()),
                ],
            ));
        }
        if precision > max {
            return Err(refuse(
                Condition::DecimalPrecisionExceedsMaxPrecision,
                &[
                    ("precision", precision.to_string()),
                    ("maxPrecision", max.to_string()),
                ],
            ));
        }
        let narrow = |v: u32| u8::try_from(v).map_err(|_| out_of_range("DECIMAL", &v));
        Ok(Self {
            precision: narrow(precision)?,
            scale: narrow(scale)?,
        })
    }

    #[must_use]
    pub fn precision(self) -> u8 {
        self.precision
    }

    #[must_use]
    pub fn scale(self) -> u8 {
        self.scale
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CharLength(u32);

impl CharLength {
    pub fn new(length: u64) -> Result<Self, Error> {
        u32::try_from(length)
            .ok()
            .filter(|n| *n <= MAX_CHAR_LENGTH)
            .map(Self)
            .ok_or_else(|| integer_out_of_range(&length.to_string()))
    }

    #[must_use]
    pub fn get(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimePrecision(u8);

impl TimePrecision {
    pub fn new(precision: u32) -> Result<Self, Error> {
        u8::try_from(precision)
            .ok()
            .filter(|p| *p <= MAX_TIME_PRECISION)
            .map(Self)
            .ok_or_else(|| {
                refuse(
                    Condition::UnsupportedTimePrecision,
                    &[("precision", precision.to_string())],
                )
            })
    }

    #[must_use]
    pub fn get(self) -> u8 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum YearMonthField {
    Year,
    Month,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DayTimeField {
    Day,
    Hour,
    Minute,
    Second,
}

impl YearMonthField {
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::Year => "year",
            Self::Month => "month",
        }
    }
}

impl DayTimeField {
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Hour => "hour",
            Self::Minute => "minute",
            Self::Second => "second",
        }
    }

    #[must_use]
    pub fn micros(self) -> i64 {
        match self {
            Self::Day => 86_400_000_000,
            Self::Hour => 3_600_000_000,
            Self::Minute => 60_000_000,
            Self::Second => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct YearMonthRange {
    start: YearMonthField,
    end: YearMonthField,
}

impl YearMonthRange {
    pub fn new(start: YearMonthField, end: YearMonthField) -> Result<Self, Error> {
        if end < start {
            return Err(from_to_error(start.word(), end.word()));
        }
        Ok(Self { start, end })
    }

    #[must_use]
    pub fn start(self) -> YearMonthField {
        self.start
    }

    #[must_use]
    pub fn end(self) -> YearMonthField {
        self.end
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DayTimeRange {
    start: DayTimeField,
    end: DayTimeField,
}

impl DayTimeRange {
    pub fn new(start: DayTimeField, end: DayTimeField) -> Result<Self, Error> {
        if end < start {
            return Err(from_to_error(start.word(), end.word()));
        }
        Ok(Self { start, end })
    }

    #[must_use]
    pub fn start(self) -> DayTimeField {
        self.start
    }

    #[must_use]
    pub fn end(self) -> DayTimeField {
        self.end
    }
}

pub(crate) fn from_to_error(from: &str, to: &str) -> Error {
    refuse(
        Condition::InvalidIntervalFormatUnsupportedFromToExpression,
        &[
            ("input", String::new()),
            ("from", from.to_string()),
            ("to", to.to_string()),
        ],
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GeometrySrid(Option<i32>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GeographySrid(Option<i32>);

fn checked_srid(code: i64, allowed: &[i32]) -> Result<i32, Error> {
    i32::try_from(code)
        .ok()
        .filter(|c| allowed.contains(c))
        .ok_or_else(|| refuse(Condition::StInvalidSridValue, &[("srid", code.to_string())]))
}

impl GeometrySrid {
    #[must_use]
    pub fn any() -> Self {
        Self(None)
    }

    pub fn code(code: i64) -> Result<Self, Error> {
        checked_srid(code, &GEOMETRY_SRIDS).map(|c| Self(Some(c)))
    }

    #[must_use]
    pub fn get(self) -> Option<i32> {
        self.0
    }
}

impl GeographySrid {
    #[must_use]
    pub fn any() -> Self {
        Self(None)
    }

    pub fn code(code: i64) -> Result<Self, Error> {
        checked_srid(code, &GEOGRAPHY_SRIDS).map(|c| Self(Some(c)))
    }

    #[must_use]
    pub fn get(self) -> Option<i32> {
        self.0
    }
}

#[cfg(test)]
mod tests;
