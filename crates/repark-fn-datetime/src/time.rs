use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, DataRule, Expect, Fill, Nullable, Output, Refusal, ResultType, RuleInput,
};
use repark_types::{DataType, DecimalType};

use crate::build::each;
use crate::rules::internal;

fn not_yet(construct: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(construct.to_string())),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

fn time6() -> Result<DataType, Refusal> {
    DataType::time(6).map_err(|_| internal("a time type"))
}

fn dated(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date | DataType::Timestamp | DataType::TimestampNtz
    )
}

pub(crate) fn time_part_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(argument) = input.arguments.first()
        && matches!(argument.data_type, DataType::Time(_))
    {
        return Ok(Bound {
            conversions: vec![Conversion::Keep],
            output: Output::Value {
                data_type: DataType::Integer,
                nullable: true,
            },
        });
    }
    DataRule {
        arguments: each(vec![Expect::AnyTimestamp]),
        result: ResultType::Fixed(DataType::Integer),
        nullable: Nullable::Arguments,
    }
    .resolve(input)
}

fn timed(input: &RuleInput<'_>, positions: &[usize]) -> Option<Refusal> {
    positions.iter().find_map(|at| {
        input
            .arguments
            .get(*at)
            .filter(|argument| dated(&argument.data_type))
            .map(|_| not_yet("a DATE or TIMESTAMP given where a TIME is expected"))
    })
}

pub(crate) fn time_diff_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(refusal) = timed(input, &[1, 2]) {
        return Err(refusal);
    }
    DataRule {
        arguments: each(vec![Expect::String, Expect::Time, Expect::Time]),
        result: ResultType::Fixed(DataType::Long),
        nullable: Nullable::Always,
    }
    .resolve(input)
}

pub(crate) fn time_trunc_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(refusal) = timed(input, &[1]) {
        return Err(refusal);
    }
    DataRule {
        arguments: each(vec![Expect::String, Expect::Time]),
        result: ResultType::Argument(1),
        nullable: Nullable::Always,
    }
    .resolve(input)
}

pub(crate) fn make_time_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let seconds = DecimalType::new(16, 6).map_err(|_| internal("a decimal type"))?;
    DataRule {
        arguments: each(vec![
            Expect::Exact(DataType::Integer),
            Expect::Exact(DataType::Integer),
            Expect::Exact(DataType::Decimal(seconds)),
        ]),
        result: ResultType::Fixed(time6()?),
        nullable: Nullable::Always,
    }
    .resolve(input)
}

pub(crate) fn current_time_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if !input.arguments.is_empty() {
        return Err(not_yet(
            "current_time with a precision, which has no cells yet",
        ));
    }
    let precision =
        repark_types::TimePrecision::new(6).map_err(|_| internal("a time precision"))?;
    Ok(Bound {
        conversions: Vec::new(),
        output: Output::Value {
            data_type: DataType::Time(precision),
            nullable: false,
        },
    })
}
