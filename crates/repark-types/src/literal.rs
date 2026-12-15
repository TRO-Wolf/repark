mod jdk_float;
mod same;
mod text;
mod tree;

use std::borrow::Cow;

use repark_error::{Condition, Error};

use crate::collate::Collation;
use crate::columns::Field;
use crate::failure::{MAX_NESTING, out_of_range, refuse, text_too_long, too_deep};
use crate::logical::{
    CharLength, DataType, DayTimeField, DayTimeRange, DecimalType, TimePrecision, YearMonthField,
    YearMonthRange,
};

pub use same::Equality;

const NANOS_PER_DAY: i64 = 86_400_000_000_000;

fn mismatch(expected: &DataType, found: &DataType) -> Error {
    crate::failure::mismatch(&expected.sql(), &found.sql())
}

fn nested_once<'a>(
    declared: &DataType,
    values: impl Iterator<Item = &'a Scalar>,
) -> Result<usize, Error> {
    let mut values = values;
    let inner = values
        .find_map(Scalar::cached_nesting)
        .unwrap_or_else(|| declared.nesting());
    if inner >= MAX_NESTING {
        return Err(too_deep());
    }
    Ok(inner + 1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecimalValue {
    unscaled: i128,
    data_type: DecimalType,
}

impl DecimalValue {
    pub fn new(unscaled: i128, data_type: DecimalType) -> Result<Self, Error> {
        let limit = 10i128.pow(u32::from(data_type.precision()));
        if unscaled.unsigned_abs() >= limit.unsigned_abs() {
            return Err(refuse(
                Condition::NumericValueOutOfRangeWithSuggestion,
                &[
                    ("value", text::decimal_text(unscaled, data_type.scale())),
                    ("precision", data_type.precision().to_string()),
                    ("scale", data_type.scale().to_string()),
                    ("config", "\"spark.sql.ansi.enabled\"".to_string()),
                ],
            ));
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
    pub fn char(text: &str, length: CharLength) -> Result<Self, Error> {
        let fitted = fit(text, length)?;
        Ok(Self {
            text: fitted.trim_end_matches(' ').to_string(),
            length,
            padded: true,
        })
    }

    pub fn varchar(text: &str, length: CharLength) -> Result<Self, Error> {
        Ok(Self {
            text: fit(text, length)?,
            length,
            padded: false,
        })
    }

    pub(crate) fn padded_bytes(&self) -> usize {
        if !self.padded {
            return self.text.len();
        }
        let width = usize::try_from(self.length.get()).unwrap_or(usize::MAX);
        let count = self.text.chars().count();
        self.text.len().saturating_add(width.saturating_sub(count))
    }

    pub fn text(&self) -> Result<Cow<'_, str>, Error> {
        if !self.padded {
            return Ok(Cow::Borrowed(&self.text));
        }
        let bytes = self.padded_bytes();
        if bytes > repark_error::text::MAX_TEXT_BYTES {
            return Err(text_too_long(&DataType::Char(self.length).sql(), bytes));
        }
        let mut padded = String::with_capacity(bytes);
        padded.push_str(&self.text);
        padded.extend(std::iter::repeat_n(' ', bytes - self.text.len()));
        Ok(Cow::Owned(padded))
    }

    #[must_use]
    pub fn content(&self) -> &str {
        &self.text
    }

    #[must_use]
    pub fn length(&self) -> CharLength {
        self.length
    }
}

fn fit(text: &str, length: CharLength) -> Result<String, Error> {
    let width = usize::try_from(length.get()).unwrap_or(usize::MAX);
    let mut chars: Vec<char> = text.chars().collect();
    while chars.len() > width && chars.last() == Some(&' ') {
        chars.pop();
    }
    if chars.len() > width {
        return Err(refuse(
            Condition::ExceedLimitLength,
            &[("limit", length.get().to_string())],
        ));
    }
    Ok(chars.into_iter().collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeValue {
    nanos: i64,
    precision: TimePrecision,
}

impl TimeValue {
    pub fn new(nanos: i64, precision: TimePrecision) -> Result<Self, Error> {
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
    pub fn new(months: i32, range: YearMonthRange) -> Result<Self, Error> {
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
    ) -> Result<Self, Error> {
        let shown = format!("{}{years}-{months}", if negative { "-" } else { "" });
        let fits = match (range.start(), range.end()) {
            (YearMonthField::Year, YearMonthField::Year) => months == 0,
            (YearMonthField::Month, YearMonthField::Month | YearMonthField::Year) => years == 0,
            (YearMonthField::Year, YearMonthField::Month) => months <= 11,
        };
        if !fits {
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
    pub fn new(micros: i64, range: DayTimeRange) -> Result<Self, Error> {
        if micros % range.end().micros() != 0 {
            return Err(out_of_range(
                &DataType::DayTimeInterval(range).sql(),
                &micros,
            ));
        }
        Ok(Self { micros, range })
    }

    pub fn from_parts(negative: bool, parts: [u64; 4], range: DayTimeRange) -> Result<Self, Error> {
        let [days, hours, minutes, micros] = parts;
        let shown = format!(
            "{}{days} {hours}:{minutes}:{micros}",
            if negative { "-" } else { "" }
        );
        let refuse = || out_of_range(&DataType::DayTimeInterval(range).sql(), &shown);
        let (start, end) = (range.start(), range.end());
        let bounded = |field: DayTimeField, value: u64, limit: u64| {
            if field < start || field > end {
                value == 0
            } else {
                field == start || value < limit
            }
        };
        let fits = bounded(DayTimeField::Day, days, u64::MAX)
            && bounded(DayTimeField::Hour, hours, 24)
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
    nesting: usize,
}

#[derive(Debug, Clone)]
pub struct MapValue {
    key_type: DataType,
    value_type: DataType,
    value_contains_null: bool,
    entries: Vec<(Scalar, Scalar)>,
    nesting: usize,
}

#[derive(Debug, Clone)]
pub struct StructValue {
    fields: Vec<Field>,
    values: Vec<Scalar>,
    nesting: usize,
}

fn conforms(value: &Scalar, declared: &DataType) -> bool {
    match (value, declared) {
        (Scalar::Null(found), _) => found.equals_exact(declared),
        (
            Scalar::Array(a),
            DataType::Array {
                element,
                contains_null,
            },
        ) => a.contains_null == *contains_null && a.element_type.equals_exact(element),
        (
            Scalar::Map(m),
            DataType::Map {
                key,
                value,
                value_contains_null,
            },
        ) => {
            m.value_contains_null == *value_contains_null
                && m.key_type.equals_exact(key)
                && m.value_type.equals_exact(value)
        }
        (Scalar::Struct(s), DataType::Struct(fields)) => {
            s.fields.len() == fields.len()
                && s.fields
                    .iter()
                    .zip(fields)
                    .all(|(found, wanted)| found.equals_exact(wanted))
        }
        (Scalar::Array(_) | Scalar::Map(_) | Scalar::Struct(_), _) => false,
        (
            Scalar::Boolean(_)
            | Scalar::Byte(_)
            | Scalar::Short(_)
            | Scalar::Integer(_)
            | Scalar::Long(_)
            | Scalar::Float(_)
            | Scalar::Double(_)
            | Scalar::Decimal(_)
            | Scalar::String(..)
            | Scalar::Char(_)
            | Scalar::Binary(_)
            | Scalar::Date(_)
            | Scalar::Timestamp(_)
            | Scalar::TimestampNtz(_)
            | Scalar::Time(_)
            | Scalar::CalendarInterval(_)
            | Scalar::YearMonthInterval(_)
            | Scalar::DayTimeInterval(_),
            _,
        ) => value.data_type().equals_exact(declared),
    }
}

fn check_slot(declared: &DataType, nullable: bool, value: &Scalar) -> Result<(), Error> {
    if !conforms(value, declared) {
        return Err(mismatch(declared, &value.data_type()));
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
    ) -> Result<Self, Error> {
        for element in &elements {
            check_slot(&element_type, contains_null, element)?;
        }
        let nesting = nested_once(&element_type, elements.iter())?;
        Ok(Self {
            element_type,
            contains_null,
            elements,
            nesting,
        })
    }

    #[must_use]
    pub fn elements(&self) -> &[Scalar] {
        &self.elements
    }
}

fn check_key_type(key_type: &DataType, entries: &[(Scalar, Scalar)]) -> Result<(), Error> {
    let refused = key_type
        .distinct_parts()
        .into_iter()
        .any(|part| matches!(part, DataType::Map { .. } | DataType::Variant));
    if !refused || entries.is_empty() {
        return Ok(());
    }
    let arguments: Vec<String> = entries
        .iter()
        .flat_map(|(key, value)| [key.sql(), value.sql()])
        .collect();
    Err(refuse(
        Condition::DatatypeMismatchInvalidMapKeyType,
        &[
            ("sqlExpr", format!("\"map({})\"", arguments.join(", "))),
            ("keyType", format!("\"{}\"", key_type.sql())),
        ],
    ))
}

fn normalize_key(key: &mut Scalar) {
    if let Scalar::Float(v) = key {
        *v = f32::from_bits(same::f32_key(*v));
    } else if let Scalar::Double(v) = key {
        *v = f64::from_bits(same::f64_key(*v));
    }
}

impl MapValue {
    pub fn new(
        key_type: DataType,
        value_type: DataType,
        value_contains_null: bool,
        mut entries: Vec<(Scalar, Scalar)>,
    ) -> Result<Self, Error> {
        check_key_type(&key_type, &entries)?;
        for (key, value) in &entries {
            check_slot(&key_type, true, key)?;
            check_slot(&value_type, value_contains_null, value)?;
        }
        same::check_keys(&entries)?;
        for (key, _) in &mut entries {
            normalize_key(key);
        }
        let keys = nested_once(&key_type, entries.iter().map(|(key, _)| key))?;
        let values = nested_once(&value_type, entries.iter().map(|(_, value)| value))?;
        Ok(Self {
            key_type,
            value_type,
            value_contains_null,
            entries,
            nesting: keys.max(values),
        })
    }

    #[must_use]
    pub fn entries(&self) -> &[(Scalar, Scalar)] {
        &self.entries
    }
}

impl StructValue {
    pub fn new(fields: Vec<Field>, values: Vec<Scalar>) -> Result<Self, Error> {
        if fields.len() != values.len() {
            return Err(crate::failure::mismatch(
                &format!("{} fields", fields.len()),
                &format!("{} values", values.len()),
            ));
        }
        let mut nesting = 0;
        for (field, value) in fields.iter().zip(&values) {
            check_slot(field.data_type(), field.nullable(), value)?;
            nesting = nesting.max(nested_once(field.data_type(), std::iter::once(value))?);
        }
        Ok(Self {
            fields,
            values,
            nesting,
        })
    }

    #[must_use]
    pub fn values(&self) -> &[Scalar] {
        &self.values
    }
}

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
    pub(crate) fn nesting(&self) -> usize {
        self.cached_nesting().unwrap_or(0)
    }

    fn cached_nesting(&self) -> Option<usize> {
        match self {
            Self::Array(a) => Some(a.nesting),
            Self::Map(m) => Some(m.nesting),
            Self::Struct(s) => Some(s.nesting),
            Self::Null(_)
            | Self::Boolean(_)
            | Self::Byte(_)
            | Self::Short(_)
            | Self::Integer(_)
            | Self::Long(_)
            | Self::Float(_)
            | Self::Double(_)
            | Self::Decimal(_)
            | Self::String(..)
            | Self::Char(_)
            | Self::Binary(_)
            | Self::Date(_)
            | Self::Timestamp(_)
            | Self::TimestampNtz(_)
            | Self::Time(_)
            | Self::CalendarInterval(_)
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_) => None,
        }
    }

    #[must_use]
    pub fn string(text: impl Into<String>) -> Self {
        Self::String(text.into(), Collation::utf8_binary())
    }

    pub fn date(year: i64, month: u32, day: u32) -> Result<Self, Error> {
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
        let days = text::days_from_civil(i128::from(year), i128::from(month), i128::from(day));
        i32::try_from(days)
            .map(Self::Date)
            .map_err(|_| out_of_range("DATE", &shown))
    }

    pub fn integral(data_type: &DataType, value: i128) -> Result<Self, Error> {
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
            | DataType::TimestampNs
            | DataType::TimestampTzNs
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
    pub fn minimum_decimal(&self) -> Option<DecimalType> {
        let value = match self {
            Self::Short(value) => i128::from(*value),
            Self::Integer(value) => i128::from(*value),
            Self::Long(value) => i128::from(*value),
            Self::Null(_)
            | Self::Boolean(_)
            | Self::Byte(_)
            | Self::Float(_)
            | Self::Double(_)
            | Self::Decimal(_)
            | Self::String(..)
            | Self::Char(_)
            | Self::Binary(_)
            | Self::Date(_)
            | Self::Timestamp(_)
            | Self::TimestampNtz(_)
            | Self::Time(_)
            | Self::CalendarInterval(_)
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_)
            | Self::Array(_)
            | Self::Map(_)
            | Self::Struct(_) => return None,
        };
        let digits = value
            .unsigned_abs()
            .checked_ilog10()
            .map_or(1, |power| power + 1);
        DecimalType::new(digits, 0).ok()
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
}

#[cfg(test)]
mod tests;
