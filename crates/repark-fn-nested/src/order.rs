use repark_error::Condition;
use repark_function_api::{Argument, Fill, Refusal, quoted_type};
use repark_types::{DataType, Field, Scalar};

pub(crate) fn orderable(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::Map { .. } | DataType::Variant | DataType::CalendarInterval => return false,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Struct(fields) => pending.extend(fields.iter().map(Field::data_type)),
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
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    true
}

pub(crate) fn unordered(function: Fill, data_type: &DataType, call: Fill) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchInvalidOrderingType,
        vec![
            ("functionName", function),
            ("dataType", Fill::Text(quoted_type(&data_type.sql()))),
            ("sqlExpr", call),
        ],
    )
}

pub(crate) fn ordered(data_type: &DataType) -> Result<(), Refusal> {
    if orderable(data_type) {
        Ok(())
    } else {
        Err(unordered(Fill::Function, data_type, Fill::Call))
    }
}

pub(crate) fn map_key(key: &DataType) -> Result<(), Refusal> {
    if crate::create::contains_map_or_variant(key) {
        Err(Refusal::new(
            Condition::DatatypeMismatchInvalidMapKeyType,
            vec![
                ("keyType", Fill::Text(quoted_type(&key.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        ))
    } else {
        Ok(())
    }
}

fn collation_in(data_type: &DataType) -> Option<repark_types::Collation> {
    let mut current = data_type;
    while let DataType::Array { element, .. } = current {
        current = element;
    }
    match current {
        DataType::String(collation) => Some(*collation),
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
        | DataType::Geography(_) => None,
    }
}

pub(crate) fn literal_collated(item: &Argument, container: &DataType) -> DataType {
    if let Some(Scalar::String(_, written)) = &item.value
        && let Some(collation) = collation_in(container)
        && item.foldable
        && written.is_utf8_binary()
        && !collation.is_utf8_binary()
    {
        return DataType::String(collation);
    }
    item.data_type.clone()
}
