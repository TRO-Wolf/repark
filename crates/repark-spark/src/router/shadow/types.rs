use datafusion::arrow::datatypes::{DataType as ArrowType, Field as ArrowField, TimeUnit};
use repark_types::{DataType, DayTimeField, Field, Schema};

use crate::type_table::SPARK_TYPE_NAME_MAX_DEPTH;

pub(super) fn schema<'a>(
    fields: impl IntoIterator<Item = &'a ArrowField>,
) -> Result<Schema, String> {
    fields
        .into_iter()
        .map(|field| field_of(field, 0))
        .collect::<Result<Vec<Field>, String>>()
        .map(Schema::new)
}

pub(super) fn logical(data_type: &ArrowType) -> Option<DataType> {
    type_of(data_type, 0).ok()
}

pub(super) fn holds_nanos(data_type: &ArrowType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            ArrowType::Timestamp(TimeUnit::Nanosecond, _) => return true,
            ArrowType::List(element)
            | ArrowType::LargeList(element)
            | ArrowType::ListView(element)
            | ArrowType::LargeListView(element)
            | ArrowType::FixedSizeList(element, _) => pending.push(element.data_type()),
            ArrowType::Map(entries, _) => pending.push(entries.data_type()),
            ArrowType::Struct(fields) => {
                pending.extend(fields.iter().map(|field| field.data_type()));
            }
            ArrowType::Union(fields, _) => {
                pending.extend(fields.iter().map(|(_, field)| field.data_type()));
            }
            ArrowType::Dictionary(_, values) => pending.push(values),
            ArrowType::RunEndEncoded(_, values) => pending.push(values.data_type()),
            _ => {}
        }
    }
    false
}

fn field_of(field: &ArrowField, depth: usize) -> Result<Field, String> {
    type_of(field.data_type(), depth)
        .map(|data_type| Field::new(field.name().clone(), data_type, field.is_nullable()))
}

fn type_of(data_type: &ArrowType, depth: usize) -> Result<DataType, String> {
    if depth >= SPARK_TYPE_NAME_MAX_DEPTH {
        return Err(format!(
            "a type nested deeper than {SPARK_TYPE_NAME_MAX_DEPTH}"
        ));
    }
    let inner = depth + 1;
    Ok(match data_type {
        ArrowType::Null => DataType::Null,
        ArrowType::Boolean => DataType::Boolean,
        ArrowType::Int8 => DataType::Byte,
        ArrowType::Int16 => DataType::Short,
        ArrowType::Int32 | ArrowType::UInt8 | ArrowType::UInt16 | ArrowType::UInt32 => {
            DataType::Integer
        }
        ArrowType::Int64 | ArrowType::UInt64 => DataType::Long,
        ArrowType::Float16 | ArrowType::Float32 => DataType::Float,
        ArrowType::Float64 => DataType::Double,
        ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View => DataType::string(),
        ArrowType::Binary | ArrowType::LargeBinary | ArrowType::BinaryView => DataType::Binary,
        ArrowType::Date32 | ArrowType::Date64 => DataType::Date,
        ArrowType::Timestamp(TimeUnit::Nanosecond, None) => DataType::TimestampNs,
        ArrowType::Timestamp(TimeUnit::Nanosecond, Some(_)) => DataType::TimestampTzNs,
        ArrowType::Timestamp(_, None) => DataType::TimestampNtz,
        ArrowType::Timestamp(_, Some(_)) => DataType::Timestamp,
        ArrowType::Decimal128(precision, scale) | ArrowType::Decimal256(precision, scale) => {
            decimal(*precision, *scale)?
        }
        ArrowType::List(element)
        | ArrowType::LargeList(element)
        | ArrowType::ListView(element)
        | ArrowType::LargeListView(element)
        | ArrowType::FixedSizeList(element, _) => {
            DataType::array(type_of(element.data_type(), inner)?, element.is_nullable())
        }
        ArrowType::Map(entries, _) => match entries.data_type() {
            ArrowType::Struct(pair) if pair.len() == 2 => DataType::map(
                type_of(pair[0].data_type(), inner)?,
                type_of(pair[1].data_type(), inner)?,
                pair[1].is_nullable(),
            ),
            other => return Err(format!("a map whose entries are {other}")),
        },
        ArrowType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| field_of(field, inner))
                .collect::<Result<Vec<Field>, String>>()?,
        ),
        ArrowType::Dictionary(_, values) => type_of(values, depth)?,
        ArrowType::RunEndEncoded(_, values) => type_of(values.data_type(), depth)?,
        ArrowType::Duration(TimeUnit::Microsecond) => {
            DataType::day_time(DayTimeField::Day, DayTimeField::Second)
                .map_err(|error| error.to_string())?
        }
        other => return Err(format!("the column type {other}")),
    })
}

fn decimal(precision: u8, scale: i8) -> Result<DataType, String> {
    let scale = u32::try_from(scale).map_err(|_| format!("a decimal scale of {scale}"))?;
    DataType::decimal(u32::from(precision), scale).map_err(|error| error.to_string())
}
