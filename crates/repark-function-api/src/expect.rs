use repark_types::DataType;

use crate::failure::quoted_type;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expect {
    Any,
    Exact(DataType),
    String,
    Numeric,
    Integral,
    Fractional,
    Decimal,
    Array,
    Map,
    Struct,
    YearMonthInterval,
    DayTimeInterval,
    AnyTimestamp,
    Time,
    Geometry,
    Geography,
    NumericOrAnsiInterval,
    OneOf(Vec<Expect>),
}

impl Expect {
    #[must_use]
    pub fn accepts(&self, data_type: &DataType) -> bool {
        let mut pending = vec![self];
        while let Some(expect) = pending.pop() {
            let accepted = match expect {
                Expect::OneOf(choices) => {
                    pending.extend(choices.iter());
                    false
                }
                Expect::Any => true,
                Expect::Exact(exact) => exact.equals_ignore_nullability(data_type),
                Expect::String => matches!(data_type, DataType::String(_)),
                Expect::Numeric => {
                    Expect::Integral.accepts(data_type) || Expect::Fractional.accepts(data_type)
                }
                Expect::Integral => matches!(
                    data_type,
                    DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
                ),
                Expect::Fractional => matches!(
                    data_type,
                    DataType::Float | DataType::Double | DataType::Decimal(_)
                ),
                Expect::Decimal => matches!(data_type, DataType::Decimal(_)),
                Expect::Array => matches!(data_type, DataType::Array { .. }),
                Expect::Map => matches!(data_type, DataType::Map { .. }),
                Expect::Struct => matches!(data_type, DataType::Struct(_)),
                Expect::YearMonthInterval => matches!(data_type, DataType::YearMonthInterval(_)),
                Expect::DayTimeInterval => matches!(data_type, DataType::DayTimeInterval(_)),
                Expect::AnyTimestamp => {
                    matches!(data_type, DataType::Timestamp | DataType::TimestampNtz)
                }
                Expect::Time => matches!(data_type, DataType::Time(_)),
                Expect::Geometry => matches!(data_type, DataType::Geometry(_)),
                Expect::Geography => matches!(data_type, DataType::Geography(_)),
                Expect::NumericOrAnsiInterval => {
                    Expect::Numeric.accepts(data_type)
                        || matches!(
                            data_type,
                            DataType::YearMonthInterval(_) | DataType::DayTimeInterval(_)
                        )
                }
            };
            if accepted {
                return true;
            }
        }
        false
    }

    #[must_use]
    pub fn required_text(&self) -> String {
        match self {
            Expect::OneOf(choices) => {
                let parts: Vec<String> = choices.iter().map(Expect::single_text).collect();
                format!("({})", parts.join(" or "))
            }
            Expect::Any
            | Expect::Exact(_)
            | Expect::String
            | Expect::Numeric
            | Expect::Integral
            | Expect::Fractional
            | Expect::Decimal
            | Expect::Array
            | Expect::Map
            | Expect::Struct
            | Expect::YearMonthInterval
            | Expect::DayTimeInterval
            | Expect::AnyTimestamp
            | Expect::Time
            | Expect::Geometry
            | Expect::Geography => self.single_text(),
            Expect::NumericOrAnsiInterval => "\"NUMERIC\" or \"ANSI INTERVAL\"".to_string(),
        }
    }

    fn single_text(&self) -> String {
        let word = match self {
            Expect::Exact(data_type) => return quoted_type(&data_type.sql()),
            Expect::OneOf(_) => "TYPE COLLECTION",
            Expect::NumericOrAnsiInterval => "NUMERIC OR ANSI INTERVAL",
            Expect::Any => "ANY",
            Expect::String => "STRING",
            Expect::Numeric => "NUMERIC",
            Expect::Integral => "INTEGRAL",
            Expect::Fractional => "FRACTIONAL",
            Expect::Decimal => "DECIMAL",
            Expect::Array => "ARRAY",
            Expect::Map => "MAP",
            Expect::Struct => "STRUCT",
            Expect::YearMonthInterval => "INTERVAL YEAR TO MONTH",
            Expect::DayTimeInterval => "INTERVAL DAY TO SECOND",
            Expect::AnyTimestamp => "(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)",
            Expect::Time => "TIME",
            Expect::Geometry => "GEOMETRY",
            Expect::Geography => "GEOGRAPHY",
        };
        quoted_type(word)
    }
}

#[cfg(test)]
mod tests;
