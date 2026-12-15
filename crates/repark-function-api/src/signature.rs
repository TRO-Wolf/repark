use repark_error::{Condition, Error};
use repark_types::{DataType, MAX_NESTING};

use crate::failure::{MAX_ARGUMENTS, invalid, refuse, too_many_arguments};
use crate::id::FunctionId;
use crate::mode::Mode;
use crate::rule::{Argument, Bound, Conversion, Fill, Output, Refusal};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSignature {
    id: FunctionId,
    arguments: Vec<DataType>,
    output: Output,
    mode: Mode,
    can_fail: bool,
}

fn check_depth(levels: usize) -> Result<(), Error> {
    if levels > MAX_NESTING {
        return Err(refuse(
            Condition::ReparkTypeNestingTooDeep,
            &[("limit", MAX_NESTING.to_string())],
        ));
    }
    Ok(())
}

fn plain_type(data_type: &DataType) -> Result<(), Error> {
    let mut stack = vec![(data_type, 0_usize)];
    while let Some((current, depth)) = stack.pop() {
        check_depth(depth)?;
        match current {
            DataType::Array { element, .. } => stack.push((element, depth + 1)),
            DataType::Map { key, value, .. } => {
                stack.push((key, depth + 1));
                stack.push((value, depth + 1));
            }
            DataType::Struct(fields) => {
                for field in fields {
                    if !field.metadata().is_empty() || field.id().is_some() {
                        return Err(invalid(
                            "a signature type carries no field metadata and no field id",
                        ));
                    }
                    stack.push((field.data_type(), depth + 1));
                }
            }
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
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    Ok(())
}

impl ResolvedSignature {
    pub fn new(
        id: FunctionId,
        arguments: Vec<DataType>,
        output: Output,
        mode: Mode,
        can_fail: bool,
    ) -> Result<Self, Error> {
        if arguments.len() > MAX_ARGUMENTS {
            return Err(too_many_arguments());
        }
        for data_type in &arguments {
            plain_type(data_type)?;
        }
        match &output {
            Output::Value { data_type, .. } => plain_type(data_type)?,
            Output::Columns(columns) => {
                if columns.is_empty() {
                    return Err(invalid("a generator returns at least one column"));
                }
                for column in columns {
                    plain_type(&column.data_type)?;
                }
            }
        }
        Ok(Self {
            id,
            arguments,
            output,
            mode,
            can_fail,
        })
    }

    pub(crate) fn from_bound(
        id: FunctionId,
        arguments: &[Argument],
        bound: Bound,
        mode: Mode,
        can_fail: bool,
    ) -> Result<Self, Refusal> {
        if bound.conversions.len() != arguments.len() {
            return Err(Refusal::new(
                Condition::InternalError,
                vec![(
                    "message",
                    Fill::Text(
                        "a rule returned a conversion count unlike its argument count".to_string(),
                    ),
                )],
            ));
        }
        let types = arguments
            .iter()
            .zip(&bound.conversions)
            .map(|(argument, conversion)| match conversion {
                Conversion::Keep => argument.data_type.clone(),
                Conversion::Cast(converted) => converted.data_type.clone(),
            })
            .collect();
        Self::new(id, types, bound.output, mode, can_fail).map_err(|error| {
            Refusal::new(
                error.condition(),
                error
                    .parameters()
                    .map(|(name, value)| (name, Fill::Text(value.to_string())))
                    .collect(),
            )
        })
    }

    #[must_use]
    pub fn id(&self) -> &FunctionId {
        &self.id
    }

    #[must_use]
    pub fn arguments(&self) -> &[DataType] {
        &self.arguments
    }

    #[must_use]
    pub fn output(&self) -> &Output {
        &self.output
    }

    #[must_use]
    pub fn mode(&self) -> &Mode {
        &self.mode
    }

    #[must_use]
    pub fn can_fail(&self) -> bool {
        self.can_fail
    }
}

#[cfg(test)]
mod tests;
