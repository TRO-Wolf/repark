use repark_function_api::{
    Argument, Bound, Conversion, DataRule, Expect, Nullable, Refusal, ResultType, RuleInput,
};
use repark_types::DataType;

use crate::build::each;
use crate::rules::avg_rule;

fn averaged(input: &RuleInput<'_>, at: usize) -> Result<Bound, Refusal> {
    let checked = DataRule {
        arguments: each(vec![Expect::Numeric, Expect::Numeric]),
        result: ResultType::Fixed(DataType::Double),
        nullable: Nullable::Always,
    }
    .resolve(input)?;
    let chosen: Vec<Argument> = input
        .arguments
        .get(at)
        .zip(checked.conversions.get(at))
        .map(|(argument, conversion)| match conversion {
            Conversion::Cast(converted) => {
                Argument::column(converted.data_type.clone(), argument.nullable)
            }
            Conversion::Keep => Argument::column(argument.data_type.clone(), argument.nullable),
        })
        .into_iter()
        .collect();
    let average = avg_rule(&RuleInput {
        arguments: &chosen,
        mode: input.mode,
        coercion: input.coercion,
    })?;
    Ok(Bound {
        conversions: checked.conversions,
        output: average.output,
    })
}

pub(crate) fn regr_avgx_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    averaged(input, 1)
}

pub(crate) fn regr_avgy_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    averaged(input, 0)
}
