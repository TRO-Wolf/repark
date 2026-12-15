use std::fmt;

use super::{ArrayValue, MapValue, Scalar, StructValue, jdk_float, text};
use crate::logical::DataType;
use crate::zone::Zone;

enum Step<'a> {
    Visit(&'a Scalar),
    Array(&'a ArrayValue),
    Map(&'a MapValue),
    Struct(&'a StructValue),
}

enum Piece<'a> {
    Text(String),
    Fixed(&'static str),
    Value(&'a Scalar),
}

impl Scalar {
    fn has_children(&self) -> bool {
        match self {
            Self::Array(a) => !a.elements.is_empty(),
            Self::Map(m) => !m.entries.is_empty(),
            Self::Struct(s) => !s.values.is_empty(),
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
            | Self::DayTimeInterval(_) => false,
        }
    }

    fn leaf_copy(&self) -> Scalar {
        match self {
            Self::Null(t) => Self::Null(t.clone()),
            Self::Boolean(v) => Self::Boolean(*v),
            Self::Byte(v) => Self::Byte(*v),
            Self::Short(v) => Self::Short(*v),
            Self::Integer(v) => Self::Integer(*v),
            Self::Long(v) => Self::Long(*v),
            Self::Float(v) => Self::Float(*v),
            Self::Double(v) => Self::Double(*v),
            Self::Decimal(v) => Self::Decimal(*v),
            Self::String(v, c) => Self::String(v.clone(), *c),
            Self::Char(v) => Self::Char(v.clone()),
            Self::Binary(v) => Self::Binary(v.clone()),
            Self::Date(v) => Self::Date(*v),
            Self::Timestamp(v) => Self::Timestamp(*v),
            Self::TimestampNtz(v) => Self::TimestampNtz(*v),
            Self::Time(v) => Self::Time(*v),
            Self::CalendarInterval(v) => Self::CalendarInterval(*v),
            Self::YearMonthInterval(v) => Self::YearMonthInterval(*v),
            Self::DayTimeInterval(v) => Self::DayTimeInterval(*v),
            Self::Array(a) => Self::Array(ArrayValue {
                element_type: a.element_type.clone(),
                contains_null: a.contains_null,
                elements: Vec::new(),
                nesting: a.nesting,
            }),
            Self::Map(m) => Self::Map(MapValue {
                key_type: m.key_type.clone(),
                value_type: m.value_type.clone(),
                value_contains_null: m.value_contains_null,
                entries: Vec::new(),
                nesting: m.nesting,
            }),
            Self::Struct(s) => Self::Struct(StructValue {
                fields: s.fields.clone(),
                values: Vec::new(),
                nesting: s.nesting,
            }),
        }
    }

    fn take_children(&mut self, into: &mut Vec<Scalar>) {
        match self {
            Self::Array(a) => into.append(&mut a.elements),
            Self::Map(m) => {
                for (key, value) in std::mem::take(&mut m.entries) {
                    into.push(key);
                    into.push(value);
                }
            }
            Self::Struct(s) => into.append(&mut s.values),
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
            | Self::DayTimeInterval(_) => {}
        }
    }

    fn null_text(data_type: &DataType) -> String {
        match data_type {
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
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => format!("CAST(NULL AS {})", data_type.sql()),
        }
    }

    fn expand<'a>(&'a self, out: &mut Vec<Piece<'a>>, zone: Zone<'_>) {
        let leaf = match self {
            Self::Null(t) => Self::null_text(t),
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
            Self::String(s, c) => text::collated_literal(s, *c),
            Self::Char(c) => {
                let declared = if c.padded {
                    DataType::Char(c.length)
                } else {
                    DataType::Varchar(c.length)
                };
                format!(
                    "CAST({} AS {})",
                    text::string_literal(&c.text),
                    declared.sql()
                )
            }
            Self::Binary(b) => text::binary_literal(b),
            Self::Date(d) => format!("DATE '{}'", text::date_text(i64::from(*d))),
            Self::Timestamp(t) => format!("TIMESTAMP '{}'", text::timestamp_in(*t, zone)),
            Self::TimestampNtz(t) => format!("TIMESTAMP_NTZ '{}'", text::timestamp_text(*t)),
            Self::Time(t) => format!("TIME '{}'", text::time_text(t.nanos)),
            Self::CalendarInterval(c) => format!(
                "INTERVAL '{}'",
                text::calendar_text(c.months, c.days, c.micros)
            ),
            Self::YearMonthInterval(v) => text::year_month_text(v.months, v.range),
            Self::DayTimeInterval(v) => text::day_time_text(v.micros, v.range),
            Self::Array(a) => {
                out.push(Piece::Fixed("ARRAY("));
                for (index, element) in a.elements.iter().enumerate() {
                    if index > 0 {
                        out.push(Piece::Fixed(", "));
                    }
                    out.push(Piece::Value(element));
                }
                out.push(Piece::Fixed(")"));
                return;
            }
            Self::Map(m) => {
                out.push(Piece::Fixed("MAP("));
                for (index, (key, value)) in m.entries.iter().enumerate() {
                    if index > 0 {
                        out.push(Piece::Fixed(", "));
                    }
                    out.push(Piece::Value(key));
                    out.push(Piece::Fixed(", "));
                    out.push(Piece::Value(value));
                }
                out.push(Piece::Fixed(")"));
                return;
            }
            Self::Struct(s) => {
                out.push(Piece::Fixed("NAMED_STRUCT("));
                for (index, (field, value)) in s.fields.iter().zip(&s.values).enumerate() {
                    let lead = if index > 0 { ", " } else { "" };
                    out.push(Piece::Text(format!("{lead}'{}', ", field.name())));
                    out.push(Piece::Value(value));
                }
                out.push(Piece::Fixed(")"));
                return;
            }
        };
        out.push(Piece::Text(leaf));
    }

    #[must_use]
    pub fn sql(&self) -> String {
        self.sql_in(Zone::UTC)
    }

    #[must_use]
    pub fn sql_in(&self, zone: Zone<'_>) -> String {
        let mut written = String::new();
        let mut stack = vec![Piece::Value(self)];
        let mut parts = Vec::new();
        while let Some(piece) = stack.pop() {
            match piece {
                Piece::Text(part) => written.push_str(&part),
                Piece::Fixed(part) => written.push_str(part),
                Piece::Value(value) => {
                    value.expand(&mut parts, zone);
                    stack.extend(parts.drain(..).rev());
                }
            }
        }
        written
    }
}

impl Clone for Scalar {
    fn clone(&self) -> Self {
        let mut steps = vec![Step::Visit(self)];
        let mut built: Vec<Scalar> = Vec::new();
        while let Some(step) = steps.pop() {
            match step {
                Step::Visit(Self::Array(a)) => {
                    steps.push(Step::Array(a));
                    steps.extend(a.elements.iter().rev().map(Step::Visit));
                }
                Step::Visit(Self::Map(m)) => {
                    steps.push(Step::Map(m));
                    for (key, value) in m.entries.iter().rev() {
                        steps.push(Step::Visit(value));
                        steps.push(Step::Visit(key));
                    }
                }
                Step::Visit(Self::Struct(s)) => {
                    steps.push(Step::Struct(s));
                    steps.extend(s.values.iter().rev().map(Step::Visit));
                }
                Step::Visit(leaf) => built.push(leaf.leaf_copy()),
                Step::Array(a) => {
                    let elements = built.split_off(built.len().saturating_sub(a.elements.len()));
                    built.push(Self::Array(ArrayValue {
                        element_type: a.element_type.clone(),
                        contains_null: a.contains_null,
                        elements,
                        nesting: a.nesting,
                    }));
                }
                Step::Map(m) => {
                    let flat = built.split_off(built.len().saturating_sub(2 * m.entries.len()));
                    let mut entries = Vec::with_capacity(m.entries.len());
                    let mut flat = flat.into_iter();
                    while let (Some(key), Some(value)) = (flat.next(), flat.next()) {
                        entries.push((key, value));
                    }
                    built.push(Self::Map(MapValue {
                        key_type: m.key_type.clone(),
                        value_type: m.value_type.clone(),
                        value_contains_null: m.value_contains_null,
                        entries,
                        nesting: m.nesting,
                    }));
                }
                Step::Struct(s) => {
                    let values = built.split_off(built.len().saturating_sub(s.values.len()));
                    built.push(Self::Struct(StructValue {
                        fields: s.fields.clone(),
                        values,
                        nesting: s.nesting,
                    }));
                }
            }
        }
        built.pop().unwrap_or(Self::Boolean(false))
    }
}

impl Drop for Scalar {
    fn drop(&mut self) {
        if !self.has_children() {
            return;
        }
        let mut pending = Vec::new();
        self.take_children(&mut pending);
        while let Some(mut node) = pending.pop() {
            node.take_children(&mut pending);
        }
    }
}

impl fmt::Debug for Scalar {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Scalar({})", self.sql())
    }
}
