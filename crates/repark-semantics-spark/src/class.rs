use repark_types::DataType;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Class {
    Null,
    Boolean,
    Byte,
    Short,
    Int,
    Long,
    Float,
    Double,
    Decimal,
    String,
    Char,
    Varchar,
    Binary,
    Date,
    Timestamp,
    TimestampNtz,
    TimestampNs,
    TimestampTzNs,
    Time,
    CalendarInterval,
    YearMonth,
    DayTime,
    Variant,
    Array,
    Map,
    Struct,
    Geometry,
    Geography,
}

pub const INTEGRAL: &[Class] = &[Class::Byte, Class::Short, Class::Int, Class::Long];
pub const NUMERIC: &[Class] = &[
    Class::Byte,
    Class::Short,
    Class::Int,
    Class::Long,
    Class::Float,
    Class::Double,
    Class::Decimal,
];
pub const EXACT: &[Class] = &[
    Class::Byte,
    Class::Short,
    Class::Int,
    Class::Long,
    Class::Decimal,
];
pub const FLOATING: &[Class] = &[Class::Float, Class::Double];
pub const STRINGS: &[Class] = &[Class::String, Class::Char, Class::Varchar];
pub const INTERVALS: &[Class] = &[Class::YearMonth, Class::DayTime];
pub const ANY: &[Class] = &[
    Class::Null,
    Class::Boolean,
    Class::Byte,
    Class::Short,
    Class::Int,
    Class::Long,
    Class::Float,
    Class::Double,
    Class::Decimal,
    Class::String,
    Class::Char,
    Class::Varchar,
    Class::Binary,
    Class::Date,
    Class::Timestamp,
    Class::TimestampNtz,
    Class::Time,
    Class::CalendarInterval,
    Class::YearMonth,
    Class::DayTime,
    Class::Variant,
    Class::Array,
    Class::Map,
    Class::Struct,
    Class::Geometry,
    Class::Geography,
];

#[must_use]
pub fn class_of(data_type: &DataType) -> Class {
    match data_type {
        DataType::Null => Class::Null,
        DataType::Boolean => Class::Boolean,
        DataType::Byte => Class::Byte,
        DataType::Short => Class::Short,
        DataType::Integer => Class::Int,
        DataType::Long => Class::Long,
        DataType::Float => Class::Float,
        DataType::Double => Class::Double,
        DataType::Decimal(_) => Class::Decimal,
        DataType::String(_) => Class::String,
        DataType::Char(_) => Class::Char,
        DataType::Varchar(_) => Class::Varchar,
        DataType::Binary => Class::Binary,
        DataType::Date => Class::Date,
        DataType::Timestamp => Class::Timestamp,
        DataType::TimestampNtz => Class::TimestampNtz,
        DataType::TimestampNs => Class::TimestampNs,
        DataType::TimestampTzNs => Class::TimestampTzNs,
        DataType::Time(_) => Class::Time,
        DataType::CalendarInterval => Class::CalendarInterval,
        DataType::YearMonthInterval(_) => Class::YearMonth,
        DataType::DayTimeInterval(_) => Class::DayTime,
        DataType::Array { .. } => Class::Array,
        DataType::Map { .. } => Class::Map,
        DataType::Struct(_) => Class::Struct,
        DataType::Variant => Class::Variant,
        DataType::Geometry(_) => Class::Geometry,
        DataType::Geography(_) => Class::Geography,
    }
}

#[must_use]
pub fn numeric_rank(class: Class) -> Option<usize> {
    [
        Class::Byte,
        Class::Short,
        Class::Int,
        Class::Long,
        Class::Float,
        Class::Double,
    ]
    .iter()
    .position(|ranked| *ranked == class)
}

#[must_use]
pub fn ranked(rank: usize) -> Option<DataType> {
    [
        DataType::Byte,
        DataType::Short,
        DataType::Integer,
        DataType::Long,
        DataType::Float,
        DataType::Double,
    ]
    .get(rank)
    .cloned()
}
