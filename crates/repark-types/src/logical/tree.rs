use std::fmt;

use super::DataType;
use crate::columns::Field;

enum Step<'a> {
    Visit(&'a DataType),
    Array(bool),
    Map(bool),
    Struct(&'a [Field]),
}

impl DataType {
    fn has_children(&self) -> bool {
        match self {
            Self::Array { .. } | Self::Map { .. } => true,
            Self::Struct(fields) => !fields.is_empty(),
            Self::Null
            | Self::Boolean
            | Self::Byte
            | Self::Short
            | Self::Integer
            | Self::Long
            | Self::Float
            | Self::Double
            | Self::Decimal(_)
            | Self::String(_)
            | Self::Char(_)
            | Self::Varchar(_)
            | Self::Binary
            | Self::Date
            | Self::Timestamp
            | Self::TimestampNtz
            | Self::Time(_)
            | Self::CalendarInterval
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_)
            | Self::Variant
            | Self::Geometry(_)
            | Self::Geography(_) => false,
        }
    }

    fn leaf_copy(&self) -> DataType {
        match self {
            Self::Null | Self::Array { .. } | Self::Map { .. } | Self::Struct(_) => Self::Null,
            Self::Boolean => Self::Boolean,
            Self::Byte => Self::Byte,
            Self::Short => Self::Short,
            Self::Integer => Self::Integer,
            Self::Long => Self::Long,
            Self::Float => Self::Float,
            Self::Double => Self::Double,
            Self::Decimal(d) => Self::Decimal(*d),
            Self::String(c) => Self::String(*c),
            Self::Char(n) => Self::Char(*n),
            Self::Varchar(n) => Self::Varchar(*n),
            Self::Binary => Self::Binary,
            Self::Date => Self::Date,
            Self::Timestamp => Self::Timestamp,
            Self::TimestampNtz => Self::TimestampNtz,
            Self::Time(p) => Self::Time(*p),
            Self::CalendarInterval => Self::CalendarInterval,
            Self::YearMonthInterval(r) => Self::YearMonthInterval(*r),
            Self::DayTimeInterval(r) => Self::DayTimeInterval(*r),
            Self::Variant => Self::Variant,
            Self::Geometry(s) => Self::Geometry(*s),
            Self::Geography(s) => Self::Geography(*s),
        }
    }

    fn take_children(&mut self, into: &mut Vec<DataType>) {
        match self {
            Self::Array { element, .. } => into.push(std::mem::replace(element, Self::Null)),
            Self::Map { key, value, .. } => {
                into.push(std::mem::replace(key, Self::Null));
                into.push(std::mem::replace(value, Self::Null));
            }
            Self::Struct(fields) => {
                for field in fields.iter_mut() {
                    into.push(std::mem::replace(field.data_type_mut(), Self::Null));
                }
            }
            Self::Null
            | Self::Boolean
            | Self::Byte
            | Self::Short
            | Self::Integer
            | Self::Long
            | Self::Float
            | Self::Double
            | Self::Decimal(_)
            | Self::String(_)
            | Self::Char(_)
            | Self::Varchar(_)
            | Self::Binary
            | Self::Date
            | Self::Timestamp
            | Self::TimestampNtz
            | Self::Time(_)
            | Self::CalendarInterval
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_)
            | Self::Variant
            | Self::Geometry(_)
            | Self::Geography(_) => {}
        }
    }

    #[must_use]
    pub fn nesting(&self) -> usize {
        let mut deepest = 0;
        let mut pending = vec![(self, 0usize)];
        while let Some((node, depth)) = pending.pop() {
            deepest = deepest.max(depth);
            match node {
                Self::Array { element, .. } => pending.push((element, depth + 1)),
                Self::Map { key, value, .. } => {
                    pending.push((key, depth + 1));
                    pending.push((value, depth + 1));
                }
                Self::Struct(fields) => {
                    pending.extend(fields.iter().map(|f| (f.data_type(), depth + 1)));
                }
                Self::Null
                | Self::Boolean
                | Self::Byte
                | Self::Short
                | Self::Integer
                | Self::Long
                | Self::Float
                | Self::Double
                | Self::Decimal(_)
                | Self::String(_)
                | Self::Char(_)
                | Self::Varchar(_)
                | Self::Binary
                | Self::Date
                | Self::Timestamp
                | Self::TimestampNtz
                | Self::Time(_)
                | Self::CalendarInterval
                | Self::YearMonthInterval(_)
                | Self::DayTimeInterval(_)
                | Self::Variant
                | Self::Geometry(_)
                | Self::Geography(_) => {}
            }
        }
        deepest
    }
}

impl Clone for DataType {
    fn clone(&self) -> Self {
        let mut steps = vec![Step::Visit(self)];
        let mut built: Vec<DataType> = Vec::new();
        while let Some(step) = steps.pop() {
            match step {
                Step::Visit(Self::Array {
                    element,
                    contains_null,
                }) => {
                    steps.push(Step::Array(*contains_null));
                    steps.push(Step::Visit(element));
                }
                Step::Visit(Self::Map {
                    key,
                    value,
                    value_contains_null,
                }) => {
                    steps.push(Step::Map(*value_contains_null));
                    steps.push(Step::Visit(value));
                    steps.push(Step::Visit(key));
                }
                Step::Visit(Self::Struct(fields)) => {
                    steps.push(Step::Struct(fields));
                    steps.extend(fields.iter().rev().map(|f| Step::Visit(f.data_type())));
                }
                Step::Visit(leaf) => built.push(leaf.leaf_copy()),
                Step::Array(contains_null) => {
                    let element = built.pop().unwrap_or(Self::Null);
                    built.push(Self::array(element, contains_null));
                }
                Step::Map(value_contains_null) => {
                    let value = built.pop().unwrap_or(Self::Null);
                    let key = built.pop().unwrap_or(Self::Null);
                    built.push(Self::map(key, value, value_contains_null));
                }
                Step::Struct(fields) => {
                    let types = built.split_off(built.len().saturating_sub(fields.len()));
                    let copied = fields
                        .iter()
                        .zip(types)
                        .map(|(field, data_type)| field.with_type(data_type))
                        .collect();
                    built.push(Self::Struct(copied));
                }
            }
        }
        built.pop().unwrap_or(Self::Null)
    }
}

impl Drop for DataType {
    fn drop(&mut self) {
        let deep = match self {
            Self::Array { element, .. } => element.has_children(),
            Self::Map { key, value, .. } => key.has_children() || value.has_children(),
            Self::Struct(fields) => fields.iter().any(|f| f.data_type().has_children()),
            Self::Null
            | Self::Boolean
            | Self::Byte
            | Self::Short
            | Self::Integer
            | Self::Long
            | Self::Float
            | Self::Double
            | Self::Decimal(_)
            | Self::String(_)
            | Self::Char(_)
            | Self::Varchar(_)
            | Self::Binary
            | Self::Date
            | Self::Timestamp
            | Self::TimestampNtz
            | Self::Time(_)
            | Self::CalendarInterval
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_)
            | Self::Variant
            | Self::Geometry(_)
            | Self::Geography(_) => false,
        };
        if !deep {
            return;
        }
        let mut pending = Vec::new();
        self.take_children(&mut pending);
        while let Some(mut node) = pending.pop() {
            node.take_children(&mut pending);
        }
    }
}

impl fmt::Debug for DataType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "DataType({})", self.sql())
    }
}
