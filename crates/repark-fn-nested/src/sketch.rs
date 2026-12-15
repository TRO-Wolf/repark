use repark_function_api::{
    Bound, Conversion, DataRule, Expect, Nullable, Output, Refusal, ResultType, RuleInput,
    wrong_count,
};
use repark_types::{DataType, Field};

use crate::build::each;
use crate::create::not_yet;

fn is_approx_top_k_item(data_type: &DataType) -> bool {
    match data_type {
        DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz => true,
        DataType::Null
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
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

fn state_item_type(data_type: &DataType) -> Option<DataType> {
    let DataType::Struct(fields) = data_type else {
        return None;
    };
    let [first, second, third, fourth] = fields.as_slice() else {
        return None;
    };
    let valid = *first.data_type() == DataType::Binary
        && *second.data_type() == DataType::Integer
        && is_approx_top_k_item(third.data_type())
        && *fourth.data_type() == DataType::string();
    valid.then(|| third.data_type().clone())
}

pub(crate) fn approx_top_k_estimate_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [state_arg, k_arg] = input.arguments else {
        return Err(wrong_count("[1, 2]", input.arguments.len()));
    };
    let bound = DataRule {
        arguments: each(vec![Expect::Struct, Expect::Exact(DataType::Integer)]),
        result: ResultType::Argument(0),
        nullable: Nullable::Never,
    }
    .resolve(input)?;
    let state_type = match bound.conversions.first() {
        Some(Conversion::Cast(converted)) => converted.data_type.clone(),
        Some(Conversion::Keep) | None => state_arg.data_type.clone(),
    };
    let Some(item) = state_item_type(&state_type) else {
        return Err(not_yet(
            "approx_top_k_estimate over an invalid state struct",
        ));
    };
    if !k_arg.foldable {
        return Err(not_yet("approx_top_k_estimate with a non-literal k"));
    }
    let data_type = DataType::array(
        DataType::Struct(vec![
            Field::new("item", item, true),
            Field::new("count", DataType::Long, false),
        ]),
        false,
    );
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type,
            nullable: false,
        },
    })
}
