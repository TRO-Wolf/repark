use crate::collate::Collation;
use crate::columns::Field;
use crate::failure::{Condition, TypeError};

pub const MAX_DECIMAL_PRECISION: u8 = 38;
pub const DEFAULT_DECIMAL: (u8, u8) = (10, 0);
pub const MAX_TIME_PRECISION: u8 = 6;
pub const DEFAULT_TIME_PRECISION: u8 = 6;
pub const MAX_CHAR_LENGTH: u32 = 2_147_483_647;
pub const GEOMETRY_SRIDS: [i32; 3] = [0, 3857, 4326];
pub const GEOGRAPHY_SRIDS: [i32; 1] = [4326];

#[derive(Debug, Clone)]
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
    Time(TimePrecision),
    CalendarInterval,
    YearMonthInterval(YearMonthRange),
    DayTimeInterval(DayTimeRange),
    Array {
        element: Box<DataType>,
        contains_null: bool,
    },
    Map {
        key: Box<DataType>,
        value: Box<DataType>,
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
            element: Box::new(element),
            contains_null,
        }
    }

    #[must_use]
    pub fn map(key: DataType, value: DataType, value_contains_null: bool) -> Self {
        Self::Map {
            key: Box::new(key),
            value: Box::new(value),
            value_contains_null,
        }
    }

    pub fn decimal(precision: u32, scale: u32) -> Result<Self, TypeError> {
        DecimalType::new(precision, scale).map(Self::Decimal)
    }

    pub fn char(length: u64) -> Result<Self, TypeError> {
        CharLength::new(length).map(Self::Char)
    }

    pub fn varchar(length: u64) -> Result<Self, TypeError> {
        CharLength::new(length).map(Self::Varchar)
    }

    pub fn time(precision: u32) -> Result<Self, TypeError> {
        TimePrecision::new(precision).map(Self::Time)
    }

    pub fn year_month(start: YearMonthField, end: YearMonthField) -> Result<Self, TypeError> {
        YearMonthRange::new(start, end).map(Self::YearMonthInterval)
    }

    pub fn day_time(start: DayTimeField, end: DayTimeField) -> Result<Self, TypeError> {
        DayTimeRange::new(start, end).map(Self::DayTimeInterval)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DecimalType {
    precision: u8,
    scale: u8,
}

impl DecimalType {
    pub fn new(precision: u32, scale: u32) -> Result<Self, TypeError> {
        let max = u32::from(MAX_DECIMAL_PRECISION);
        if precision > max {
            return Err(
                TypeError::new(Condition::DecimalPrecisionExceedsMaxPrecision)
                    .with("precision", precision.to_string())
                    .with("maxPrecision", max.to_string()),
            );
        }
        if scale > precision {
            return Err(TypeError::new(Condition::DecimalScaleExceedsPrecision)
                .with("scale", scale.to_string())
                .with("precision", precision.to_string()));
        }
        let narrow =
            |v: u32| u8::try_from(v).map_err(|_| TypeError::new(Condition::ScalarOutOfRange));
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
    pub fn new(length: u64) -> Result<Self, TypeError> {
        u32::try_from(length)
            .ok()
            .filter(|n| *n <= MAX_CHAR_LENGTH)
            .map(Self)
            .ok_or_else(|| {
                TypeError::new(Condition::IntegerOutOfRange).with("value", length.to_string())
            })
    }

    #[must_use]
    pub fn get(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimePrecision(u8);

impl TimePrecision {
    pub fn new(precision: u32) -> Result<Self, TypeError> {
        u8::try_from(precision)
            .ok()
            .filter(|p| *p <= MAX_TIME_PRECISION)
            .map(Self)
            .ok_or_else(|| {
                TypeError::new(Condition::UnsupportedTimePrecision)
                    .with("precision", precision.to_string())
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
    pub fn new(start: YearMonthField, end: YearMonthField) -> Result<Self, TypeError> {
        if end < start {
            return Err(TypeError::new(Condition::UnsupportedFromToInterval)
                .with("from", start.word())
                .with("to", end.word()));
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
    pub fn new(start: DayTimeField, end: DayTimeField) -> Result<Self, TypeError> {
        if end < start {
            return Err(TypeError::new(Condition::UnsupportedFromToInterval)
                .with("from", start.word())
                .with("to", end.word()));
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GeometrySrid(Option<i32>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GeographySrid(Option<i32>);

fn checked_srid(code: i64, allowed: &[i32]) -> Result<i32, TypeError> {
    i32::try_from(code)
        .ok()
        .filter(|c| allowed.contains(c))
        .ok_or_else(|| TypeError::new(Condition::InvalidSridValue).with("srid", code.to_string()))
}

impl GeometrySrid {
    #[must_use]
    pub fn any() -> Self {
        Self(None)
    }

    pub fn code(code: i64) -> Result<Self, TypeError> {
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

    pub fn code(code: i64) -> Result<Self, TypeError> {
        checked_srid(code, &GEOGRAPHY_SRIDS).map(|c| Self(Some(c)))
    }

    #[must_use]
    pub fn get(self) -> Option<i32> {
        self.0
    }
}

#[cfg(test)]
mod tests;
