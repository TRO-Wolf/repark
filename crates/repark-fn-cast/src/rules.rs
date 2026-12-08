use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, DataRule, Expect, Facet, Fill, Nullable, Output, Refusal, ResultType,
    RuleInput, Setting, TimestampKind, unexpected_input,
};
use repark_types::DataType;

use crate::build::each;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    Session,
    Ltz,
    Ntz,
    Date,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Cast,
    Try,
}

fn result_of(input: &RuleInput<'_>, target: Target) -> DataType {
    match target {
        Target::Ltz => DataType::Timestamp,
        Target::Ntz => DataType::TimestampNtz,
        Target::Date => DataType::Date,
        Target::Session => match input.mode.get(Facet::TimestampType) {
            Some(Setting::TimestampType(TimestampKind::Ntz)) => DataType::TimestampNtz,
            Some(
                Setting::TimestampType(TimestampKind::Ltz)
                | Setting::Ansi(_)
                | Setting::TimeZone(_)
                | Setting::DecimalPrecisionLoss(_)
                | Setting::LegacySizeOfNull(_)
                | Setting::LegacyStatisticalAggregate(_),
            )
            | None => DataType::Timestamp,
        },
    }
}

fn accepted(result: &DataType, numeric: bool) -> Expect {
    let mut choices = vec![
        Expect::String,
        Expect::Exact(DataType::Date),
        Expect::Exact(DataType::Timestamp),
        Expect::Exact(DataType::TimestampNtz),
    ];
    if numeric && *result == DataType::Timestamp {
        choices.push(Expect::Numeric);
    }
    Expect::OneOf(choices)
}

pub(crate) fn parsed(input: &RuleInput<'_>, target: Target, mode: Mode) -> Result<Bound, Refusal> {
    let result = result_of(input, target);
    let single = input.arguments.len() < 2;
    let mut expected = vec![accepted(&result, true)];
    if !single {
        expected.push(Expect::String);
    }
    let mut bound = DataRule {
        arguments: each(expected),
        result: ResultType::Fixed(result.clone()),
        nullable: Nullable::Arguments,
    }
    .resolve(input)?;
    let first = match bound.conversions.first() {
        Some(Conversion::Cast(converted)) => converted.data_type.clone(),
        Some(Conversion::Keep) | None => input
            .arguments
            .first()
            .map_or(DataType::Null, |argument| argument.data_type.clone()),
    };
    if !single && Expect::Numeric.accepts(&first) {
        return Err(unexpected_input(
            0,
            &accepted(&result, true),
            &first,
            bound.conversions.clone(),
        ));
    }
    let nullable = match (mode, single, input.mode.ansi()) {
        (Mode::Try, false, _) | (Mode::Cast, false, Some(false)) => true,
        (Mode::Cast | Mode::Try, true, _) => {
            let argument = input.arguments.first().is_some_and(|a| a.nullable)
                || matches!(bound.conversions.first(), Some(Conversion::Cast(c)) if c.may_be_null);
            argument || input.coercion.may_be_null(&first, &result, input.mode)
        }
        (Mode::Cast, false, Some(true) | None) => {
            matches!(bound.output, Output::Value { nullable: true, .. })
        }
    };
    if let Output::Value {
        nullable: found, ..
    } = &mut bound.output
    {
        *found = nullable;
    }
    Ok(bound)
}

pub(crate) fn to_timestamp_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    parsed(input, Target::Session, Mode::Cast)
}

pub(crate) fn try_to_timestamp_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    parsed(input, Target::Session, Mode::Try)
}

pub(crate) fn to_timestamp_ltz_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    parsed(input, Target::Ltz, Mode::Cast)
}

pub(crate) fn to_timestamp_ntz_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    parsed(input, Target::Ntz, Mode::Cast)
}

pub(crate) fn to_date_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    parsed(input, Target::Date, Mode::Cast)
}

pub(crate) fn try_to_date_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    parsed(input, Target::Date, Mode::Try)
}

pub(crate) fn internal(message: &str) -> Refusal {
    Refusal::new(
        Condition::InternalError,
        vec![("message", Fill::Text(message.to_string()))],
    )
}

pub(crate) fn to_time_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let count = input.arguments.len().min(2);
    let time = DataType::time(6).map_err(|_| internal("a time type"))?;
    let mut bound = DataRule {
        arguments: crate::build::at(
            repark_function_api::Site::Rule("spark.expects_input_types"),
            vec![Expect::String; count],
        ),
        result: ResultType::Fixed(time),
        nullable: Nullable::Always,
    }
    .resolve(input)?;
    let null_format = input
        .arguments
        .get(1)
        .is_some_and(|a| matches!(a.data_type, DataType::Null));
    if null_format && let Output::Value { data_type, .. } = &mut bound.output {
        *data_type = DataType::string();
    }
    Ok(bound)
}

pub(crate) fn try_to_time_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    to_time_rule(input).map_err(|mut refusal| {
        let slots: Vec<String> = (0..input.arguments.len())
            .map(|at| format!("\u{1}{at}\u{1}"))
            .collect();
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text(format!("\"to_time({})\"", slots.join(", ")));
            }
        }
        refusal
    })
}

fn binary_of(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(format) = input.arguments.get(1) {
        if !format.foldable {
            return Err(Refusal::new(
                Condition::DatatypeMismatchNonFoldableInput,
                vec![
                    ("inputName", Fill::Text("`fmt`".to_string())),
                    ("inputType", Fill::Text("\"STRING\"".to_string())),
                    ("inputExpr", Fill::Argument(1)),
                    ("sqlExpr", Fill::Call),
                ],
            ));
        }
        return Err(Refusal::new(
            Condition::ReparkNotSupportedYet,
            vec![
                (
                    "construct",
                    Fill::Text(
                        "to_binary with a literal format, which has no cells yet".to_string(),
                    ),
                ),
                ("unit", Fill::Text("FN2".to_string())),
            ],
        ));
    }
    DataRule {
        arguments: each(vec![Expect::String]),
        result: ResultType::Fixed(DataType::Binary),
        nullable: Nullable::Always,
    }
    .resolve(input)
}

pub(crate) fn to_binary_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    binary_of(input)
}

pub(crate) fn try_to_binary_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    binary_of(input).map_err(|mut refusal| {
        let slots: Vec<String> = (0..input.arguments.len())
            .map(|at| format!("\u{1}{at}\u{1}"))
            .collect();
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text(format!("\"to_binary({})\"", slots.join(", ")));
            }
        }
        refusal
    })
}
