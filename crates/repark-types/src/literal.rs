mod jdk_float;
mod same;
mod text;

use crate::collate::Collation;
use crate::columns::Field;
use crate::failure::{Condition, TypeError};
use crate::logical::{
    CharLength, DataType, DayTimeField, DayTimeRange, DecimalType, TimePrecision, YearMonthField,
    YearMonthRange,
};

const NANOS_PER_DAY: i64 = 86_400_000_000_000;

fn out_of_range(what: &str, value: &dyn std::fmt::Display) -> TypeError {
    TypeError::new(Condition::ScalarOutOfRange)
        .with("type", what.to_string())
        .with("value", value.to_string())
}

fn mismatch(expected: &DataType, found: &DataType) -> TypeError {
    TypeError::new(Condition::ScalarTypeMismatch)
        .with("expected", expected.sql())
        .with("found", found.sql())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecimalValue {
    unscaled: i128,
    data_type: DecimalType,
}

impl DecimalValue {
    pub fn new(unscaled: i128, data_type: DecimalType) -> Result<Self, TypeError> {
        let limit = 10i128.pow(u32::from(data_type.precision()));
        if unscaled.unsigned_abs() >= limit.unsigned_abs() {
            return Err(TypeError::new(Condition::NumericValueOutOfRange)
                .with("value", text::decimal_text(unscaled, data_type.scale()))
                .with("precision", data_type.precision().to_string())
                .with("scale", data_type.scale().to_string()));
        }
        Ok(Self {
            unscaled,
            data_type,
        })
    }

    #[must_use]
    pub fn unscaled(self) -> i128 {
        self.unscaled
    }

    #[must_use]
    pub fn data_type(self) -> DecimalType {
        self.data_type
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CharValue {
    text: String,
    length: CharLength,
    padded: bool,
}

impl CharValue {
    pub fn char(text: &str, length: CharLength) -> Result<Self, TypeError> {
        let fitted = fit(text, length)?;
        let count = fitted.chars().count();
        let width = usize::try_from(length.get()).unwrap_or(usize::MAX);
        let pad = " ".repeat(width.saturating_sub(count));
        Ok(Self {
            text: fitted + &pad,
            length,
            padded: true,
        })
    }

    pub fn varchar(text: &str, length: CharLength) -> Result<Self, TypeError> {
        Ok(Self {
            text: fit(text, length)?,
            length,
            padded: false,
        })
    }

    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    #[must_use]
    pub fn length(&self) -> CharLength {
        self.length
    }
}

fn fit(text: &str, length: CharLength) -> Result<String, TypeError> {
    let width = usize::try_from(length.get()).unwrap_or(usize::MAX);
    let mut chars: Vec<char> = text.chars().collect();
    while chars.len() > width && chars.last() == Some(&' ') {
        chars.pop();
    }
    if chars.len() > width {
        return Err(
            TypeError::new(Condition::ExceedLimitLength).with("limit", length.get().to_string())
        );
    }
    Ok(chars.into_iter().collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeValue {
    nanos: i64,
    precision: TimePrecision,
}

impl TimeValue {
    pub fn new(nanos: i64, precision: TimePrecision) -> Result<Self, TypeError> {
        let step = 10i64.pow(9 - u32::from(precision.get()));
        if !(0..NANOS_PER_DAY).contains(&nanos) || nanos % step != 0 {
            return Err(out_of_range(&DataType::Time(precision).sql(), &nanos));
        }
        Ok(Self { nanos, precision })
    }

    #[must_use]
    pub fn nanos(self) -> i64 {
        self.nanos
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct YearMonthValue {
    months: i32,
    range: YearMonthRange,
}

impl YearMonthValue {
    pub fn new(months: i32, range: YearMonthRange) -> Result<Self, TypeError> {
        let whole_years = range.end() == YearMonthField::Year;
        if whole_years && months % 12 != 0 {
            return Err(out_of_range(
                &DataType::YearMonthInterval(range).sql(),
                &months,
            ));
        }
        Ok(Self { months, range })
    }

    pub fn from_parts(
        negative: bool,
        years: u64,
        months: u64,
        range: YearMonthRange,
    ) -> Result<Self, TypeError> {
        let shown = format!("{}{years}-{months}", if negative { "-" } else { "" });
        let both = range.start() == YearMonthField::Year && range.end() == YearMonthField::Month;
        if both && months > 11 {
            return Err(out_of_range(
                &DataType::YearMonthInterval(range).sql(),
                &shown,
            ));
        }
        let total = i128::from(years) * 12 + i128::from(months);
        let signed = if negative { -total } else { total };
        let months = i32::try_from(signed)
            .map_err(|_| out_of_range(&DataType::YearMonthInterval(range).sql(), &shown))?;
        Self::new(months, range)
    }

    #[must_use]
    pub fn months(self) -> i32 {
        self.months
    }

    #[must_use]
    pub fn range(self) -> YearMonthRange {
        self.range
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DayTimeValue {
    micros: i64,
    range: DayTimeRange,
}

impl DayTimeValue {
    pub fn new(micros: i64, range: DayTimeRange) -> Result<Self, TypeError> {
        if micros % range.end().micros() != 0 {
            return Err(out_of_range(
                &DataType::DayTimeInterval(range).sql(),
                &micros,
            ));
        }
        Ok(Self { micros, range })
    }

    pub fn from_parts(
        negative: bool,
        parts: [u64; 4],
        range: DayTimeRange,
    ) -> Result<Self, TypeError> {
        let [days, hours, minutes, micros] = parts;
        let shown = format!(
            "{}{days} {hours}:{minutes}:{micros}",
            if negative { "-" } else { "" }
        );
        let refuse = || out_of_range(&DataType::DayTimeInterval(range).sql(), &shown);
        let start = range.start();
        let bounded = |field: DayTimeField, value: u64, limit: u64| start >= field || value < limit;
        let fits = bounded(DayTimeField::Hour, hours, 24)
            && bounded(DayTimeField::Minute, minutes, 60)
            && bounded(DayTimeField::Second, micros, 60_000_000);
        if !fits {
            return Err(refuse());
        }
        let unit = |f: DayTimeField| i128::from(f.micros());
        let total = i128::from(days) * unit(DayTimeField::Day)
            + i128::from(hours) * unit(DayTimeField::Hour)
            + i128::from(minutes) * unit(DayTimeField::Minute)
            + i128::from(micros);
        let signed = if negative { -total } else { total };
        let micros = i64::try_from(signed).map_err(|_| refuse())?;
        Self::new(micros, range)
    }

    #[must_use]
    pub fn micros(self) -> i64 {
        self.micros
    }

    #[must_use]
    pub fn range(self) -> DayTimeRange {
        self.range
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CalendarIntervalValue {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

#[derive(Debug, Clone)]
pub struct ArrayValue {
    element_type: DataType,
    contains_null: bool,
    elements: Vec<Scalar>,
}

#[derive(Debug, Clone)]
pub struct MapValue {
    key_type: DataType,
    value_type: DataType,
    value_contains_null: bool,
    entries: Vec<(Scalar, Scalar)>,
}

#[derive(Debug, Clone)]
pub struct StructValue {
    fields: Vec<Field>,
    values: Vec<Scalar>,
}

fn check_slot(declared: &DataType, nullable: bool, value: &Scalar) -> Result<(), TypeError> {
    let found = value.data_type();
    if !found.equals_ignore_field_ids(declared) {
        return Err(mismatch(declared, &found));
    }
    if value.is_null() && !nullable {
        return Err(out_of_range(&declared.sql(), &"NULL"));
    }
    Ok(())
}

impl ArrayValue {
    pub fn new(
        element_type: DataType,
        contains_null: bool,
        elements: Vec<Scalar>,
    ) -> Result<Self, TypeError> {
        for element in &elements {
            check_slot(&element_type, contains_null, element)?;
        }
        Ok(Self {
            element_type,
            contains_null,
            elements,
        })
    }

    #[must_use]
    pub fn elements(&self) -> &[Scalar] {
        &self.elements
    }
}

impl MapValue {
    pub fn new(
        key_type: DataType,
        value_type: DataType,
        value_contains_null: bool,
        entries: Vec<(Scalar, Scalar)>,
    ) -> Result<Self, TypeError> {
        for (index, (key, value)) in entries.iter().enumerate() {
            check_slot(&key_type, false, key)?;
            check_slot(&value_type, value_contains_null, value)?;
            if entries[..index]
                .iter()
                .any(|(k, _)| k.equals_null_safe(key))
            {
                return Err(
                    TypeError::new(Condition::ScalarOutOfRange).with("duplicateKey", key.sql())
                );
            }
        }
        Ok(Self {
            key_type,
            value_type,
            value_contains_null,
            entries,
        })
    }

    #[must_use]
    pub fn entries(&self) -> &[(Scalar, Scalar)] {
        &self.entries
    }
}

impl StructValue {
    pub fn new(fields: Vec<Field>, values: Vec<Scalar>) -> Result<Self, TypeError> {
        if fields.len() != values.len() {
            return Err(TypeError::new(Condition::ScalarTypeMismatch)
                .with("expected", fields.len().to_string())
                .with("found", values.len().to_string()));
        }
        for (field, value) in fields.iter().zip(&values) {
            check_slot(field.data_type(), field.nullable(), value)?;
        }
        Ok(Self { fields, values })
    }

    #[must_use]
    pub fn values(&self) -> &[Scalar] {
        &self.values
    }
}

#[derive(Debug, Clone)]
pub enum Scalar {
    Null(DataType),
    Boolean(bool),
    Byte(i8),
    Short(i16),
    Integer(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Decimal(DecimalValue),
    String(String, Collation),
    Char(CharValue),
    Binary(Vec<u8>),
    Date(i32),
    Timestamp(i64),
    TimestampNtz(i64),
    Time(TimeValue),
    CalendarInterval(CalendarIntervalValue),
    YearMonthInterval(YearMonthValue),
    DayTimeInterval(DayTimeValue),
    Array(ArrayValue),
    Map(MapValue),
    Struct(StructValue),
}

impl Scalar {
    #[must_use]
    pub fn string(text: impl Into<String>) -> Self {
        Self::String(text.into(), Collation::utf8_binary())
    }

    pub fn date(year: i64, month: u32, day: u32) -> Result<Self, TypeError> {
        let shown = format!("{year}-{month:02}-{day:02}");
        let leap =
            year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0);
        let last = match month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 if leap => 29,
            2 => 28,
            _ => 0,
        };
        if day == 0 || day > last {
            return Err(out_of_range("DATE", &shown));
        }
        let days = text::days_from_civil(year, i64::from(month), i64::from(day));
        i32::try_from(days)
            .map(Self::Date)
            .map_err(|_| out_of_range("DATE", &shown))
    }

    pub fn integral(data_type: &DataType, value: i128) -> Result<Self, TypeError> {
        let refuse = || out_of_range(&data_type.sql(), &value);
        match data_type {
            DataType::Byte => i8::try_from(value).map(Self::Byte).map_err(|_| refuse()),
            DataType::Short => i16::try_from(value).map(Self::Short).map_err(|_| refuse()),
            DataType::Integer => i32::try_from(value)
                .map(Self::Integer)
                .map_err(|_| refuse()),
            DataType::Long => i64::try_from(value).map(Self::Long).map_err(|_| refuse()),
            DataType::Null
            | DataType::Boolean
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::String(_)
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => Err(mismatch(&DataType::Long, data_type)),
        }
    }

    #[must_use]
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null(_))
    }

    #[must_use]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Null(t) => t.clone(),
            Self::Boolean(_) => DataType::Boolean,
            Self::Byte(_) => DataType::Byte,
            Self::Short(_) => DataType::Short,
            Self::Integer(_) => DataType::Integer,
            Self::Long(_) => DataType::Long,
            Self::Float(_) => DataType::Float,
            Self::Double(_) => DataType::Double,
            Self::Decimal(d) => DataType::Decimal(d.data_type),
            Self::String(_, c) => DataType::String(*c),
            Self::Char(c) if c.padded => DataType::Char(c.length),
            Self::Char(c) => DataType::Varchar(c.length),
            Self::Binary(_) => DataType::Binary,
            Self::Date(_) => DataType::Date,
            Self::Timestamp(_) => DataType::Timestamp,
            Self::TimestampNtz(_) => DataType::TimestampNtz,
            Self::Time(t) => DataType::Time(t.precision),
            Self::CalendarInterval(_) => DataType::CalendarInterval,
            Self::YearMonthInterval(v) => DataType::YearMonthInterval(v.range),
            Self::DayTimeInterval(v) => DataType::DayTimeInterval(v.range),
            Self::Array(a) => DataType::array(a.element_type.clone(), a.contains_null),
            Self::Map(m) => DataType::map(
                m.key_type.clone(),
                m.value_type.clone(),
                m.value_contains_null,
            ),
            Self::Struct(s) => DataType::Struct(s.fields.clone()),
        }
    }

    #[must_use]
    pub fn sql(&self) -> String {
        match self {
            Self::Null(t) => match t {
                DataType::Null
                | DataType::Array { .. }
                | DataType::Map { .. }
                | DataType::Struct(_) => "NULL".to_string(),
                DataType::Boolean
                | DataType::Byte
                | DataType::Short
                | DataType::Integer
                | DataType::Long
                | DataType::Float
                | DataType::Double
                | DataType::Decimal(_)
                | DataType::String(_)
                | DataType::Char(_)
                | DataType::Varchar(_)
                | DataType::Binary
                | DataType::Date
                | DataType::Timestamp
                | DataType::TimestampNtz
                | DataType::Time(_)
                | DataType::CalendarInterval
                | DataType::YearMonthInterval(_)
                | DataType::DayTimeInterval(_)
                | DataType::Variant
                | DataType::Geometry(_)
                | DataType::Geography(_) => format!("CAST(NULL AS {})", t.sql()),
            },
            Self::Boolean(v) => v.to_string(),
            Self::Byte(v) => format!("{v}Y"),
            Self::Short(v) => format!("{v}S"),
            Self::Integer(v) => v.to_string(),
            Self::Long(v) => format!("{v}L"),
            Self::Float(v) => format!("CAST('{}' AS FLOAT)", jdk_float::float_text(*v)),
            Self::Double(v) if v.is_finite() => format!("{}D", jdk_float::double_text(*v)),
            Self::Double(v) => format!("CAST('{}' AS DOUBLE)", jdk_float::double_text(*v)),
            Self::Decimal(d) => {
                format!("{}BD", text::decimal_text(d.unscaled, d.data_type.scale()))
            }
            Self::String(s, _) => text::string_literal(s),
            Self::Char(c) => text::string_literal(&c.text),
            Self::Binary(b) => text::binary_literal(b),
            Self::Date(d) => format!("DATE '{}'", text::date_text(i64::from(*d))),
            Self::Timestamp(t) => format!("TIMESTAMP '{}'", text::timestamp_text(*t)),
            Self::TimestampNtz(t) => format!("TIMESTAMP_NTZ '{}'", text::timestamp_text(*t)),
            Self::Time(t) => format!("TIME '{}'", text::time_text(t.nanos)),
            Self::CalendarInterval(c) => format!(
                "INTERVAL '{}'",
                text::calendar_text(c.months, c.days, c.micros)
            ),
            Self::YearMonthInterval(v) => text::year_month_text(v.months, v.range),
            Self::DayTimeInterval(v) => text::day_time_text(v.micros, v.range),
            Self::Array(a) => format!("ARRAY({})", join_sql(&a.elements)),
            Self::Map(m) => {
                let parts: Vec<String> = m
                    .entries
                    .iter()
                    .map(|(k, v)| format!("{}, {}", k.sql(), v.sql()))
                    .collect();
                format!("MAP({})", parts.join(", "))
            }
            Self::Struct(s) => {
                let parts: Vec<String> = s
                    .fields
                    .iter()
                    .zip(&s.values)
                    .map(|(f, v)| format!("{}, {}", text::string_literal(f.name()), v.sql()))
                    .collect();
                format!("NAMED_STRUCT({})", parts.join(", "))
            }
        }
    }
}

fn join_sql(values: &[Scalar]) -> String {
    values
        .iter()
        .map(Scalar::sql)
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests;
