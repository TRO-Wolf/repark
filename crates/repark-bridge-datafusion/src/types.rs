use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType as ArrowType, Field as ArrowField, Fields, IntervalUnit, TimeUnit,
};
use datafusion::common::ScalarValue;
use repark_types::{DataType, DayTimeField, Field, Scalar, YearMonthField};

const ZONE: &str = "UTC";

pub(crate) fn arrow(data_type: &DataType) -> Option<ArrowType> {
    Some(match data_type {
        DataType::Null => ArrowType::Null,
        DataType::Boolean => ArrowType::Boolean,
        DataType::Byte => ArrowType::Int8,
        DataType::Short => ArrowType::Int16,
        DataType::Integer => ArrowType::Int32,
        DataType::Long => ArrowType::Int64,
        DataType::Float => ArrowType::Float32,
        DataType::Double => ArrowType::Float64,
        DataType::Decimal(decimal) => {
            ArrowType::Decimal128(decimal.precision(), i8::try_from(decimal.scale()).ok()?)
        }
        DataType::String(_) | DataType::Char(_) | DataType::Varchar(_) => ArrowType::Utf8,
        DataType::Binary => ArrowType::Binary,
        DataType::Date => ArrowType::Date32,
        DataType::Timestamp => ArrowType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(ZONE))),
        DataType::TimestampNtz => ArrowType::Timestamp(TimeUnit::Microsecond, None),
        DataType::TimestampNs => ArrowType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::TimestampTzNs => {
            ArrowType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from(ZONE)))
        }
        DataType::CalendarInterval => ArrowType::Interval(IntervalUnit::MonthDayNano),
        DataType::YearMonthInterval(_) => ArrowType::Interval(IntervalUnit::YearMonth),
        DataType::DayTimeInterval(_) => ArrowType::Duration(TimeUnit::Microsecond),
        DataType::Array {
            element,
            contains_null,
        } => ArrowType::List(Arc::new(ArrowField::new(
            "item",
            arrow(element)?,
            *contains_null,
        ))),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => ArrowType::Map(
            Arc::new(ArrowField::new(
                "entries",
                ArrowType::Struct(Fields::from(vec![
                    ArrowField::new("key", arrow(key)?, false),
                    ArrowField::new("value", arrow(value)?, *value_contains_null),
                ])),
                false,
            )),
            false,
        ),
        DataType::Struct(fields) => ArrowType::Struct(
            fields
                .iter()
                .map(|field| {
                    arrow(field.data_type())
                        .map(|inner| ArrowField::new(field.name(), inner, field.nullable()))
                })
                .collect::<Option<Fields>>()?,
        ),
        DataType::Time(_) | DataType::Variant | DataType::Geometry(_) | DataType::Geography(_) => {
            return None;
        }
    })
}

pub(crate) fn logical(data_type: &ArrowType) -> Option<DataType> {
    Some(match data_type {
        ArrowType::Null => DataType::Null,
        ArrowType::Boolean => DataType::Boolean,
        ArrowType::Int8 => DataType::Byte,
        ArrowType::Int16 => DataType::Short,
        ArrowType::Int32 => DataType::Integer,
        ArrowType::Int64 => DataType::Long,
        ArrowType::Float32 => DataType::Float,
        ArrowType::Float64 => DataType::Double,
        ArrowType::Decimal128(precision, scale) => DataType::Decimal(
            repark_types::DecimalType::new(u32::from(*precision), u32::try_from(*scale).ok()?)
                .ok()?,
        ),
        ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View => DataType::string(),
        ArrowType::Binary | ArrowType::LargeBinary | ArrowType::BinaryView => DataType::Binary,
        ArrowType::Date32 => DataType::Date,
        ArrowType::Timestamp(TimeUnit::Microsecond, None) => DataType::TimestampNtz,
        ArrowType::Timestamp(TimeUnit::Microsecond, Some(_)) => DataType::Timestamp,
        ArrowType::Timestamp(TimeUnit::Nanosecond, None) => DataType::TimestampNs,
        ArrowType::Timestamp(TimeUnit::Nanosecond, Some(_)) => DataType::TimestampTzNs,
        ArrowType::Interval(IntervalUnit::MonthDayNano) => DataType::CalendarInterval,
        ArrowType::Interval(IntervalUnit::YearMonth) => {
            DataType::year_month(YearMonthField::Year, YearMonthField::Month).ok()?
        }
        ArrowType::Duration(TimeUnit::Microsecond) => {
            DataType::day_time(DayTimeField::Day, DayTimeField::Second).ok()?
        }
        ArrowType::List(element) | ArrowType::LargeList(element) => {
            DataType::array(logical(element.data_type())?, element.is_nullable())
        }
        ArrowType::Map(entries, _) => {
            let ArrowType::Struct(pair) = entries.data_type() else {
                return None;
            };
            let [key, value] = pair.iter().collect::<Vec<_>>()[..] else {
                return None;
            };
            DataType::map(
                logical(key.data_type())?,
                logical(value.data_type())?,
                value.is_nullable(),
            )
        }
        ArrowType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    logical(field.data_type())
                        .map(|inner| Field::new(field.name().clone(), inner, field.is_nullable()))
                })
                .collect::<Option<Vec<Field>>>()?,
        ),
        ArrowType::Dictionary(_, values) => logical(values)?,
        ArrowType::UInt8
        | ArrowType::UInt16
        | ArrowType::UInt32
        | ArrowType::UInt64
        | ArrowType::Float16
        | ArrowType::Date64
        | ArrowType::Time32(_)
        | ArrowType::Time64(_)
        | ArrowType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, _)
        | ArrowType::Duration(TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond)
        | ArrowType::Interval(IntervalUnit::DayTime)
        | ArrowType::FixedSizeBinary(_)
        | ArrowType::ListView(_)
        | ArrowType::FixedSizeList(_, _)
        | ArrowType::LargeListView(_)
        | ArrowType::Union(_, _)
        | ArrowType::Decimal32(_, _)
        | ArrowType::Decimal64(_, _)
        | ArrowType::Decimal256(_, _)
        | ArrowType::RunEndEncoded(_, _) => return None,
    })
}

pub(crate) fn plain(data_type: &DataType) -> DataType {
    match data_type {
        DataType::String(_) | DataType::Char(_) | DataType::Varchar(_) => DataType::string(),
        DataType::YearMonthInterval(_) => {
            DataType::year_month(YearMonthField::Year, YearMonthField::Month)
                .unwrap_or_else(|_| data_type.clone())
        }
        DataType::DayTimeInterval(_) => DataType::day_time(DayTimeField::Day, DayTimeField::Second)
            .unwrap_or_else(|_| data_type.clone()),
        DataType::Array {
            element,
            contains_null,
        } => DataType::array(plain(element), *contains_null),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => DataType::map(plain(key), plain(value), *value_contains_null),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| Field::new(field.name(), plain(field.data_type()), field.nullable()))
                .collect(),
        ),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => data_type.clone(),
    }
}

pub(crate) fn renames(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Struct(from), DataType::Struct(to)) => {
            from.iter().zip(to.iter()).any(|(one, other)| {
                one.name() != other.name() || renames(one.data_type(), other.data_type())
            })
        }
        (DataType::Array { element: from, .. }, DataType::Array { element: to, .. }) => {
            renames(from, to)
        }
        _ => false,
    }
}

pub(crate) fn represented(cell: &DataType, column: &DataType) -> bool {
    loose(&plain(cell)) == loose(&plain(column))
}

fn loose(data_type: &DataType) -> DataType {
    if let DataType::Array { element, .. } = data_type {
        return DataType::array(loose(element), true);
    }
    if let DataType::Map { key, value, .. } = data_type {
        return DataType::map(loose(key), loose(value), true);
    }
    if let DataType::Struct(fields) = data_type {
        return DataType::Struct(
            fields
                .iter()
                .map(|field| Field::new(field.name(), loose(field.data_type()), true))
                .collect(),
        );
    }
    data_type.clone()
}

pub(crate) fn tightens(from: &ArrowType, to: &ArrowType) -> bool {
    match (from, to) {
        (ArrowType::List(from), ArrowType::List(to))
        | (ArrowType::Map(from, _), ArrowType::Map(to, _)) => {
            tightens(from.data_type(), to.data_type())
        }
        (ArrowType::Struct(from), ArrowType::Struct(to)) => {
            from.iter().zip(to.iter()).any(|(from, to)| {
                (from.is_nullable() && !to.is_nullable())
                    || tightens(from.data_type(), to.data_type())
            })
        }
        _ => false,
    }
}

pub(crate) fn of_lists(data_type: &DataType) -> bool {
    let DataType::Array { element, .. } = data_type else {
        return false;
    };
    match &**element {
        DataType::Array { .. } => of_lists(element),
        DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::TimestampNs
        | DataType::TimestampTzNs => false,
        DataType::Null
        | DataType::Boolean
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
        | DataType::Geography(_) => true,
    }
}

pub(crate) fn same(found: &ArrowType, expected: &DataType) -> bool {
    logical(found).is_some_and(|seen| plain(&seen) == plain(expected))
}

pub(crate) fn shown(found: &ArrowType) -> String {
    logical(found).map_or_else(|| found.to_string(), |seen| seen.catalog_string())
}

pub(crate) fn scalar(value: &Scalar) -> Option<ScalarValue> {
    Some(match value {
        Scalar::Null(data_type) => ScalarValue::try_from(&arrow(data_type)?).ok()?,
        Scalar::Boolean(value) => ScalarValue::Boolean(Some(*value)),
        Scalar::Byte(value) => ScalarValue::Int8(Some(*value)),
        Scalar::Short(value) => ScalarValue::Int16(Some(*value)),
        Scalar::Integer(value) => ScalarValue::Int32(Some(*value)),
        Scalar::Long(value) => ScalarValue::Int64(Some(*value)),
        Scalar::Float(value) => ScalarValue::Float32(Some(*value)),
        Scalar::Double(value) => ScalarValue::Float64(Some(*value)),
        Scalar::Decimal(value) => {
            let data_type = value.data_type();
            ScalarValue::Decimal128(
                Some(value.unscaled()),
                data_type.precision(),
                i8::try_from(data_type.scale()).ok()?,
            )
        }
        Scalar::String(text, _) => ScalarValue::Utf8(Some(text.clone())),
        Scalar::Binary(bytes) => ScalarValue::Binary(Some(bytes.clone())),
        Scalar::Date(days) => ScalarValue::Date32(Some(*days)),
        Scalar::Timestamp(micros) => {
            ScalarValue::TimestampMicrosecond(Some(*micros), Some(Arc::from(ZONE)))
        }
        Scalar::TimestampNtz(micros) => ScalarValue::TimestampMicrosecond(Some(*micros), None),
        Scalar::Char(_)
        | Scalar::Time(_)
        | Scalar::CalendarInterval(_)
        | Scalar::YearMonthInterval(_)
        | Scalar::DayTimeInterval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Struct(_) => return None,
    })
}
