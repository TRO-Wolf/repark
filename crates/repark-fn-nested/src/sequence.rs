use repark_function_api::{Bound, CommonKind, Conversion, Converted, Refusal, RuleInput};
use repark_types::DataType;

use crate::create::not_yet;
use crate::rules::value;

fn interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::CalendarInterval | DataType::YearMonthInterval(_) | DataType::DayTimeInterval(_)
    )
}

fn integral(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
    )
}

fn dated(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date | DataType::Timestamp | DataType::TimestampNtz
    )
}

pub(crate) fn sequence_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let arguments = input.arguments;
    let refused = || {
        not_yet(
            "a sequence that Spark refuses with SEQUENCE_WRONG_INPUT_TYPES, a condition repark-error lacks",
        )
    };
    let stepped = arguments
        .get(2)
        .is_some_and(|step| interval(&step.data_type));
    let coercible: Vec<usize> = if stepped {
        vec![0, 1]
    } else {
        (0..arguments.len()).collect()
    };
    let types: Vec<DataType> = coercible
        .iter()
        .filter_map(|&index| arguments.get(index).map(|a| a.data_type.clone()))
        .collect();
    let Some(first) = types.first() else {
        return Err(refused());
    };
    let same = types.iter().all(|t| t.equals_ignore_nullability(first));
    let common = if same {
        first.clone()
    } else {
        input
            .coercion
            .common(&types, CommonKind::Wider, input.mode)
            .ok_or_else(refused)?
    };
    let valid = if integral(&common) {
        !stepped
    } else if dated(&common) {
        arguments.len() < 3 || stepped
    } else {
        false
    };
    if !valid {
        return Err(refused());
    }
    let mut conversions = vec![Conversion::Keep; arguments.len()];
    let mut nullable = arguments.iter().any(|a| a.nullable);
    if !same {
        for &index in &coercible {
            let Some(argument) = arguments.get(index) else {
                continue;
            };
            let may_be_null = input
                .coercion
                .may_be_null(&argument.data_type, &common, input.mode);
            nullable |= may_be_null;
            if let Some(slot) = conversions.get_mut(index) {
                *slot = Conversion::Cast(Converted::new(common.clone(), may_be_null));
            }
        }
    }
    Ok(Bound {
        conversions,
        output: value(DataType::array(common, false), nullable),
    })
}
