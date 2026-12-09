use repark_error::{Condition, Error};
use repark_function_api::{
    Arguments, Bound, Conversion, DataRule, Declaration, Determinism, Expect, Facet, Failure, Fill,
    FunctionId, Kind, NamedRule, Nullable, Properties, Refusal, ResolveFn, ResultType, RuleInput,
    Signature, Site, TypeRule,
};
use repark_types::DataType;

pub const UNIT_FORMS: [&str; 2] = ["timestampadd", "timestampdiff"];

fn shifted(
    input: &RuleInput<'_>,
    expected: Vec<Expect>,
    result: ResultType,
) -> Result<Bound, Refusal> {
    let Some((_, rest)) = input.arguments.split_first() else {
        return Err(Refusal::new(
            Condition::InternalError,
            vec![(
                "message",
                Fill::Text("a unit form without its unit".to_string()),
            )],
        ));
    };
    if rest
        .iter()
        .any(|argument| matches!(argument.data_type, DataType::Time(_)))
    {
        return Err(Refusal::new(
            Condition::ReparkNotSupportedYet,
            vec![
                (
                    "construct",
                    Fill::Text("a TIME argument of TIMESTAMPADD or TIMESTAMPDIFF".to_string()),
                ),
                ("unit", Fill::Text("GR1-C1".to_string())),
            ],
        ));
    }
    let inner = RuleInput {
        arguments: rest,
        mode: input.mode,
        coercion: input.coercion,
    };
    let rule = DataRule {
        arguments: Arguments::Each {
            expected,
            repeated: None,
            site: Some(Site::Implicit),
        },
        result,
        nullable: Nullable::Arguments,
    };
    match rule.resolve(&inner) {
        Ok(mut bound) => {
            bound.conversions.insert(0, Conversion::Keep);
            Ok(bound)
        }
        Err(mut refusal) => {
            for (_, fill) in &mut refusal.parameters {
                if let Fill::Argument(at) = fill {
                    *at += 1;
                }
            }
            if !refusal.conversions.is_empty() {
                refusal.conversions.insert(0, Conversion::Keep);
            }
            Err(refusal)
        }
    }
}

fn timestamp_add(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    shifted(
        input,
        vec![Expect::Exact(DataType::Long), Expect::AnyTimestamp],
        ResultType::Argument(1),
    )
}

fn timestamp_diff(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    shifted(
        input,
        vec![
            Expect::Exact(DataType::Timestamp),
            Expect::Exact(DataType::Timestamp),
        ],
        ResultType::Fixed(DataType::Long),
    )
}

pub(super) fn declarations() -> Result<Vec<Declaration>, Error> {
    let forms: [(&str, [&str; 3], ResolveFn); 2] = [
        (
            "timestampadd",
            ["unit", "quantity", "timestamp"],
            timestamp_add,
        ),
        (
            "timestampdiff",
            ["unit", "startTimestamp", "endTimestamp"],
            timestamp_diff,
        ),
    ];
    forms
        .into_iter()
        .map(|(name, parameters, resolve)| {
            Declaration::new(
                FunctionId::builtin(name)?,
                &[],
                Kind::Scalar,
                vec![Signature::of(&parameters)],
                TypeRule::Function(NamedRule {
                    name: "spark.unit_form",
                    resolve,
                    variables: None,
                }),
                Properties {
                    determinism: Determinism::Deterministic,
                    failure: Failure::ALWAYS,
                    null_intolerant: true,
                    foldable: true,
                    named_arguments: false,
                    reads: vec![Facet::Ansi, Facet::TimeZone],
                },
            )
        })
        .collect()
}
