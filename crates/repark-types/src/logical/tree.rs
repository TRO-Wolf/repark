use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use super::DataType;
use crate::columns::Field;

enum Walk<'a> {
    Enter(&'a DataType),
    Leave(&'a DataType),
}

impl DataType {
    pub(crate) fn placeholder() -> Arc<DataType> {
        Arc::new(DataType::Null)
    }

    pub(crate) fn children(&self) -> Vec<&DataType> {
        match self {
            Self::Array { element, .. } => vec![element],
            Self::Map { key, value, .. } => vec![key, value],
            Self::Struct(fields) => fields.iter().map(Field::data_type).collect(),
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
            | Self::TimestampNs
            | Self::TimestampTzNs
            | Self::Time(_)
            | Self::CalendarInterval
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_)
            | Self::Variant
            | Self::Geometry(_)
            | Self::Geography(_) => Vec::new(),
        }
    }

    pub(crate) fn distinct_parts(&self) -> Vec<&DataType> {
        let mut seen: HashSet<*const DataType> = HashSet::new();
        let mut found = Vec::new();
        let mut pending = vec![self];
        while let Some(node) = pending.pop() {
            if !seen.insert(std::ptr::from_ref(node)) {
                continue;
            }
            found.push(node);
            pending.extend(node.children());
        }
        found
    }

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
            | Self::TimestampNs
            | Self::TimestampTzNs
            | Self::Time(_)
            | Self::CalendarInterval
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_)
            | Self::Variant
            | Self::Geometry(_)
            | Self::Geography(_) => false,
        }
    }

    fn take_shared(&mut self, into: &mut Vec<Arc<DataType>>) {
        match self {
            Self::Array { element, .. } => {
                into.push(std::mem::replace(element, Self::placeholder()));
            }
            Self::Map { key, value, .. } => {
                into.push(std::mem::replace(key, Self::placeholder()));
                into.push(std::mem::replace(value, Self::placeholder()));
            }
            Self::Struct(fields) => into.extend(fields.iter_mut().map(Field::take_type)),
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
            | Self::TimestampNs
            | Self::TimestampTzNs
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
        let mut depth: HashMap<*const DataType, usize> = HashMap::new();
        let mut pending = vec![Walk::Enter(self)];
        while let Some(step) = pending.pop() {
            match step {
                Walk::Enter(node) => {
                    if depth.contains_key(&std::ptr::from_ref(node)) {
                        continue;
                    }
                    pending.push(Walk::Leave(node));
                    pending.extend(node.children().into_iter().map(Walk::Enter));
                }
                Walk::Leave(node) => {
                    let below = node
                        .children()
                        .into_iter()
                        .filter_map(|child| depth.get(&std::ptr::from_ref(child)))
                        .map(|d| d + 1)
                        .max()
                        .unwrap_or(0);
                    depth.insert(std::ptr::from_ref(node), below);
                }
            }
        }
        depth.get(&std::ptr::from_ref(self)).copied().unwrap_or(0)
    }
}

impl Clone for DataType {
    fn clone(&self) -> Self {
        match self {
            Self::Null => Self::Null,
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
            Self::TimestampNs => Self::TimestampNs,
            Self::TimestampTzNs => Self::TimestampTzNs,
            Self::Time(p) => Self::Time(*p),
            Self::CalendarInterval => Self::CalendarInterval,
            Self::YearMonthInterval(r) => Self::YearMonthInterval(*r),
            Self::DayTimeInterval(r) => Self::DayTimeInterval(*r),
            Self::Array {
                element,
                contains_null,
            } => Self::Array {
                element: Arc::clone(element),
                contains_null: *contains_null,
            },
            Self::Map {
                key,
                value,
                value_contains_null,
            } => Self::Map {
                key: Arc::clone(key),
                value: Arc::clone(value),
                value_contains_null: *value_contains_null,
            },
            Self::Struct(fields) => Self::Struct(fields.clone()),
            Self::Variant => Self::Variant,
            Self::Geometry(s) => Self::Geometry(*s),
            Self::Geography(s) => Self::Geography(*s),
        }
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
            | Self::TimestampNs
            | Self::TimestampTzNs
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
        self.take_shared(&mut pending);
        while let Some(shared) = pending.pop() {
            if let Some(mut node) = Arc::into_inner(shared) {
                node.take_shared(&mut pending);
            }
        }
    }
}

impl fmt::Debug for DataType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "DataType({})", self.sql())
    }
}
