use repark_error::stack::{Depth, descend};
use repark_types::{
    DataType, DayTimeRange, DecimalType, Field, MAX_DECIMAL_PRECISION, YearMonthRange,
};

use crate::casts::force_nullable;
use crate::class::{Class, class_of, numeric_rank, ranked};
use crate::identifiers::same_ignoring_case;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Width {
    Tightest,
    Wider,
    WiderWithoutStrings,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Merge {
    pub ansi: bool,
    pub case_sensitive: bool,
}

impl Merge {
    #[must_use]
    pub fn new(ansi: bool, case_sensitive: bool) -> Merge {
        Merge {
            ansi,
            case_sensitive,
        }
    }

    pub(crate) fn same_name(self, left: &str, right: &str) -> bool {
        if self.case_sensitive {
            left == right
        } else {
            same_ignoring_case(left, right)
        }
    }
}

pub const MINIMUM_ADJUSTED_SCALE: u8 = 6;

#[must_use]
pub fn decimal_of(data_type: &DataType) -> Option<DecimalType> {
    let (precision, scale) = match data_type {
        DataType::Byte => (3, 0),
        DataType::Short => (5, 0),
        DataType::Integer => (10, 0),
        DataType::Long => (20, 0),
        DataType::Float => (14, 7),
        DataType::Double => (30, 15),
        DataType::Decimal(decimal) => return Some(*decimal),
        DataType::Null
        | DataType::Boolean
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
        | DataType::Geography(_) => return None,
    };
    DecimalType::new(precision, scale).ok()
}

#[must_use]
pub fn decimal(precision: i32, scale: i32) -> DataType {
    let max = i32::from(MAX_DECIMAL_PRECISION);
    let (precision, scale) = if precision <= max {
        (precision, scale)
    } else {
        (max, (scale - (precision - max)).max(0))
    };
    u32::try_from(precision)
        .ok()
        .zip(u32::try_from(scale).ok())
        .and_then(|(p, s)| DataType::decimal(p, s).ok())
        .unwrap_or(DataType::Null)
}

#[must_use]
pub fn adjusted(precision: i32, scale: i32) -> DataType {
    let max = i32::from(MAX_DECIMAL_PRECISION);
    if precision <= max {
        return decimal(precision, scale);
    }
    let integral = precision - scale;
    let minimum = scale.min(i32::from(MINIMUM_ADJUSTED_SCALE));
    decimal(max, (max - integral).max(minimum))
}

fn digits(decimal: DecimalType) -> (i32, i32) {
    (i32::from(decimal.precision()), i32::from(decimal.scale()))
}

#[must_use]
pub fn wider_decimal(left: DecimalType, right: DecimalType) -> DataType {
    let ((p1, s1), (p2, s2)) = (digits(left), digits(right));
    let scale = s1.max(s2);
    let range = (p1 - s1).max(p2 - s2);
    decimal(scale + range, scale)
}

#[must_use]
pub fn wider_than(wide: DecimalType, other: &DataType) -> bool {
    match other {
        DataType::Byte | DataType::Short | DataType::Integer | DataType::Long => decimal_of(other)
            .is_some_and(|narrow| {
                let ((p1, s1), (p2, s2)) = (digits(wide), digits(narrow));
                p1 - s1 >= p2 - s2 && s1 >= s2
            }),
        DataType::Decimal(narrow) => {
            let ((p1, s1), (p2, s2)) = (digits(wide), digits(*narrow));
            p1 - s1 >= p2 - s2 && s1 >= s2
        }
        DataType::Null
        | DataType::Boolean
        | DataType::Float
        | DataType::Double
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
        | DataType::Geography(_) => false,
    }
}

fn datetime(left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::Timestamp, DataType::Date | DataType::TimestampNtz)
        | (DataType::Date | DataType::TimestampNtz, DataType::Timestamp) => {
            Some(DataType::Timestamp)
        }
        (DataType::TimestampNtz, DataType::Date) | (DataType::Date, DataType::TimestampNtz) => {
            Some(DataType::TimestampNtz)
        }
        _ => None,
    }
}

fn is_datetime(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date | DataType::Timestamp | DataType::TimestampNtz | DataType::Time(_)
    )
}

fn intervals(left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::DayTimeInterval(a), DataType::DayTimeInterval(b)) => {
            DayTimeRange::new(a.start().min(b.start()), a.end().max(b.end()))
                .ok()
                .map(DataType::DayTimeInterval)
        }
        (DataType::YearMonthInterval(a), DataType::YearMonthInterval(b)) => {
            YearMonthRange::new(a.start().min(b.start()), a.end().max(b.end()))
                .ok()
                .map(DataType::YearMonthInterval)
        }
        _ => None,
    }
}

#[must_use]
pub fn tightest(left: &DataType, right: &DataType, merge: Merge) -> Option<DataType> {
    tightest_at(left, right, merge, Depth::START)
}

fn tightest_at(left: &DataType, right: &DataType, merge: Merge, depth: Depth) -> Option<DataType> {
    if left == right {
        return Some(left.clone());
    }
    match (left, right) {
        (DataType::Null, other) | (other, DataType::Null) => return Some(other.clone()),
        (DataType::String(a), DataType::String(b)) => {
            return (a == b).then(|| left.clone());
        }
        (other, DataType::Decimal(wide)) | (DataType::Decimal(wide), other)
            if !matches!(other, DataType::Decimal(_))
                && numeric_rank(class_of(other)).is_some() =>
        {
            return if wider_than(*wide, other) {
                Some(DataType::Decimal(*wide))
            } else {
                None
            };
        }
        _ => {}
    }
    if let (Some(a), Some(b)) = (numeric_rank(class_of(left)), numeric_rank(class_of(right))) {
        let wider = ranked(a.max(b))?;
        return if merge.ansi && wider == DataType::Float {
            Some(DataType::Double)
        } else {
            Some(wider)
        };
    }
    if is_datetime(left) && is_datetime(right) {
        return datetime(left, right);
    }
    if let Some(found) = intervals(left, right) {
        return Some(found);
    }
    match (left, right) {
        (DataType::Geography(_), DataType::Geography(_)) => {
            Some(DataType::Geography(repark_types::GeographySrid::any()))
        }
        (DataType::Geometry(_), DataType::Geometry(_)) => {
            Some(DataType::Geometry(repark_types::GeometrySrid::any()))
        }
        _ => complex(left, right, Width::Tightest, merge, depth),
    }
}

fn for_decimal(left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::Decimal(a), DataType::Decimal(b)) => Some(wider_decimal(*a, *b)),
        (DataType::Decimal(a), other) | (other, DataType::Decimal(a)) => match class_of(other) {
            Class::Byte | Class::Short | Class::Int | Class::Long => {
                decimal_of(other).map(|b| wider_decimal(b, *a))
            }
            Class::Float | Class::Double => Some(DataType::Double),
            Class::Null
            | Class::Boolean
            | Class::Decimal
            | Class::String
            | Class::Char
            | Class::Varchar
            | Class::Binary
            | Class::Date
            | Class::Timestamp
            | Class::TimestampNtz
            | Class::Time
            | Class::CalendarInterval
            | Class::YearMonth
            | Class::DayTime
            | Class::Variant
            | Class::Array
            | Class::Map
            | Class::Struct
            | Class::Geometry
            | Class::Geography => None,
        },
        _ => None,
    }
}

fn atomic(data_type: &DataType) -> bool {
    !matches!(
        data_type,
        DataType::Null
            | DataType::CalendarInterval
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Geometry(_)
            | DataType::Geography(_)
    )
}

fn promote_string(left: &DataType, right: &DataType, ansi: bool) -> Option<DataType> {
    let (string, other) = match (left, right) {
        (DataType::String(a), DataType::String(b)) => return (a == b).then(|| left.clone()),
        (DataType::String(_), other) => (left, other),
        (other, DataType::String(_)) => (right, other),
        _ => return None,
    };
    if ansi {
        return match class_of(other) {
            Class::Byte | Class::Short | Class::Int | Class::Long => Some(DataType::Long),
            Class::Float | Class::Double | Class::Decimal => Some(DataType::Double),
            Class::Null => Some(string.clone()),
            Class::YearMonth | Class::DayTime => None,
            Class::Boolean
            | Class::String
            | Class::Char
            | Class::Varchar
            | Class::Binary
            | Class::Date
            | Class::Timestamp
            | Class::TimestampNtz
            | Class::Time
            | Class::CalendarInterval
            | Class::Variant
            | Class::Array
            | Class::Map
            | Class::Struct
            | Class::Geometry
            | Class::Geography => atomic(other).then(|| other.clone()),
        };
    }
    let promotes = atomic(other) && !matches!(other, DataType::Binary | DataType::Boolean);
    promotes.then(|| string.clone())
}

#[must_use]
pub fn wider(left: &DataType, right: &DataType, width: Width, merge: Merge) -> Option<DataType> {
    wider_at(left, right, width, merge, Depth::START)
}

fn wider_at(
    left: &DataType,
    right: &DataType,
    width: Width,
    merge: Merge,
    depth: Depth,
) -> Option<DataType> {
    if let Some(found) = tightest_at(left, right, merge, depth) {
        return Some(found);
    }
    if width == Width::Tightest {
        return None;
    }
    for_decimal(left, right)
        .or_else(|| {
            if width == Width::Wider {
                promote_string(left, right, merge.ansi)
            } else {
                None
            }
        })
        .or_else(|| complex(left, right, width, merge, depth))
}

fn element(
    left: &DataType,
    right: &DataType,
    width: Width,
    merge: Merge,
    depth: Depth,
) -> Option<(DataType, bool)> {
    let found = descend(depth, |next| wider_at(left, right, width, merge, next))?;
    let forced = force_nullable(left, &found) || force_nullable(right, &found);
    Some((found, forced))
}

fn complex(
    left: &DataType,
    right: &DataType,
    width: Width,
    merge: Merge,
    depth: Depth,
) -> Option<DataType> {
    match (left, right) {
        (
            DataType::Array {
                element: a,
                contains_null: an,
            },
            DataType::Array {
                element: b,
                contains_null: bn,
            },
        ) => {
            let (found, forced) = element(a, b, width, merge, depth)?;
            Some(DataType::array(found, *an || *bn || forced))
        }
        (
            DataType::Map {
                key: ka,
                value: va,
                value_contains_null: an,
            },
            DataType::Map {
                key: kb,
                value: vb,
                value_contains_null: bn,
            },
        ) => {
            let (key, key_forced) = element(ka, kb, width, merge, depth)?;
            if key_forced {
                return None;
            }
            let (value, forced) = element(va, vb, width, merge, depth)?;
            Some(DataType::map(key, value, *an || *bn || forced))
        }
        (DataType::Struct(a), DataType::Struct(b)) if a.len() == b.len() => {
            let mut fields = Vec::with_capacity(a.len());
            for (fa, fb) in a.iter().zip(b) {
                if !merge.same_name(fa.name(), fb.name()) {
                    return None;
                }
                let (found, forced) = element(fa.data_type(), fb.data_type(), width, merge, depth)?;
                fields.push(Field::new(
                    fa.name(),
                    found,
                    fa.nullable() || fb.nullable() || forced,
                ));
            }
            Some(DataType::Struct(fields))
        }
        _ => None,
    }
}

#[must_use]
pub fn has_string(data_type: &DataType) -> bool {
    let mut current = data_type;
    loop {
        match current {
            DataType::String(_) => return true,
            DataType::Array { element, .. } => current = element,
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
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
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => return false,
        }
    }
}

#[must_use]
pub fn wider_common(types: &[DataType], width: Width, merge: Merge) -> Option<DataType> {
    let ordered: Vec<&DataType> = if merge.ansi || width != Width::Wider {
        types.iter().collect()
    } else {
        let mut strings: Vec<&DataType> = Vec::new();
        for found in types.iter().filter(|t| has_string(t)) {
            if !strings.contains(&found) {
                strings.push(found);
            }
        }
        strings
            .into_iter()
            .chain(types.iter().filter(|t| !has_string(t)))
            .collect()
    };
    let mut current = DataType::Null;
    for next in ordered {
        current = wider(&current, next, width, merge)?;
    }
    Some(current)
}
