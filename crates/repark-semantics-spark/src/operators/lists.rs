use repark_error::{Condition, Error};
use repark_function_api::{
    Bound, CallStyle, Conversion, Converted, Declaration, Determinism, Facet, Failure, Fill,
    FunctionId, Kind, NamedRule, Output, Properties, Refusal, RuleInput, Signature, TypeRule,
    quoted_type,
};
use repark_types::DataType;

use super::steps::ansi;
use crate::casts::force_nullable;
use crate::coercion::implicit_type;
use crate::common::{Width, wider_common};
use repark_function_api::Expect;

fn orderable(data_type: &DataType) -> bool {
    match data_type {
        DataType::Map { .. }
        | DataType::Variant
        | DataType::CalendarInterval
        | DataType::Geometry(_)
        | DataType::Geography(_) => false,
        DataType::Array { element, .. } => orderable(element),
        DataType::Struct(fields) => fields.iter().all(|field| orderable(field.data_type())),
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
        | DataType::Time(_)
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_) => true,
    }
}

fn type_list(types: &[DataType]) -> String {
    let quoted: Vec<String> = types.iter().map(|t| quoted_type(&t.sql())).collect();
    format!("[{}]", quoted.join(", "))
}

fn in_list(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let types: Vec<DataType> = input
        .arguments
        .iter()
        .map(|a| a.data_type.clone())
        .collect();
    let Some((value, list)) = types.split_first() else {
        return Err(Refusal::new(
            Condition::InternalError,
            vec![("message", Fill::Text("IN takes a value".to_string()))],
        ));
    };
    if crate::collation::conflicts(&types) {
        return Err(Refusal::new(
            Condition::IndeterminateCollationInExpression,
            vec![("expr", Fill::Call)],
        ));
    }
    let mut conversions = vec![Conversion::Keep; types.len()];
    let mut found = types.clone();
    if list.iter().any(|item| item != value)
        && let Some(common) = wider_common(&types, Width::Wider, ansi(input))
    {
        conversions = types
            .iter()
            .map(|from| {
                Conversion::Cast(Converted::new(
                    common.clone(),
                    force_nullable(from, &common),
                ))
            })
            .collect();
        found = vec![common; types.len()];
    }
    let first = found.first().cloned().unwrap_or(DataType::Null);
    if found.iter().any(|t| !t.equals_ignore_nullability(&first)) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchDataDiffTypes,
            vec![
                ("functionName", Fill::Text("`in`".to_string())),
                ("dataType", Fill::Text(type_list(&found))),
                ("sqlExpr", Fill::Call),
            ],
        )
        .with_conversions(conversions));
    }
    if !orderable(&first) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchInvalidOrderingType,
            vec![
                ("functionName", Fill::Text("`in`".to_string())),
                ("dataType", Fill::Text(quoted_type(&first.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        )
        .with_conversions(conversions));
    }
    let nullable = input
        .arguments
        .iter()
        .zip(&conversions)
        .any(|(argument, conversion)| match conversion {
            Conversion::Keep => argument.nullable,
            Conversion::Cast(converted) => argument.nullable || converted.may_be_null,
        });
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: DataType::Boolean,
            nullable,
        },
    })
}

fn concat_conversions(
    types: &[DataType],
    arrays: bool,
    ansi: bool,
) -> (Vec<Conversion>, Vec<DataType>) {
    let mut conversions = vec![Conversion::Keep; types.len()];
    let mut found = types.to_vec();
    if arrays {
        let first = types.first().cloned().unwrap_or(DataType::Null);
        if !types
            .iter()
            .all(|t| t.equals_ignore_case_and_nullability(&first))
            && let Some(common) = wider_common(types, Width::Wider, ansi)
        {
            for (at, from) in types.iter().enumerate() {
                if !from.equals_ignore_case_and_nullability(&common) {
                    conversions[at] = Conversion::Cast(Converted::new(
                        common.clone(),
                        force_nullable(from, &common),
                    ));
                    found[at] = common.clone();
                }
            }
        }
    } else if !types.iter().all(|t| matches!(t, DataType::Binary)) {
        let strings: Vec<&DataType> = types
            .iter()
            .filter(|t| matches!(t, DataType::String(_)))
            .collect();
        let text = match strings.as_slice() {
            [first, rest @ ..] if rest.iter().all(|t| t == first) => (*first).clone(),
            [] | [_, ..] => DataType::string(),
        };
        for (at, from) in types.iter().enumerate() {
            if let Some(target) = implicit_type(from, &Expect::Exact(text.clone()), ansi)
                && target != *from
            {
                conversions[at] = Conversion::Cast(Converted::new(
                    target.clone(),
                    force_nullable(from, &target),
                ));
                found[at] = target;
            }
        }
    }
    (conversions, found)
}

fn concat_diff(found: &[DataType], conversions: Vec<Conversion>) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchDataDiffTypes,
        vec![
            ("functionName", Fill::Text("`concat`".to_string())),
            (
                "dataType",
                Fill::Text(format!(
                    "({})",
                    found
                        .iter()
                        .map(|t| quoted_type(&t.sql()))
                        .collect::<Vec<_>>()
                        .join(" or ")
                )),
            ),
            ("sqlExpr", Fill::Call),
        ],
    )
    .with_conversions(conversions)
}

fn concatenated(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let types: Vec<DataType> = input
        .arguments
        .iter()
        .map(|a| a.data_type.clone())
        .collect();
    let ansi = ansi(input);
    let arrays = !types.is_empty() && types.iter().all(|t| matches!(t, DataType::Array { .. }));
    let (conversions, found) = concat_conversions(&types, arrays, ansi);
    if crate::collation::conflicts(&found) {
        return Err(Refusal::new(
            Condition::ReparkNotSupportedYet,
            vec![
                (
                    "construct",
                    Fill::Text("a string of indeterminate collation".to_string()),
                ),
                ("unit", Fill::Text("A2".to_string())),
            ],
        ));
    }
    let first = found.first().cloned().unwrap_or_else(DataType::string);
    let fits = |t: &DataType| {
        matches!(
            t,
            DataType::String(_) | DataType::Binary | DataType::Array { .. }
        )
    };
    if let Some(at) = found.iter().position(|t| !fits(t)) {
        return Err(repark_function_api::unexpected_input(
            at,
            &Expect::OneOf(vec![
                Expect::String,
                Expect::Exact(DataType::Binary),
                Expect::Array,
            ]),
            &found[at],
            conversions,
        ));
    }
    if found
        .iter()
        .any(|t| !t.equals_ignore_case_and_nullability(&first))
    {
        return Err(concat_diff(&found, conversions));
    }
    let nullable = input
        .arguments
        .iter()
        .zip(&conversions)
        .any(|(argument, conversion)| match conversion {
            Conversion::Keep => argument.nullable,
            Conversion::Cast(converted) => argument.nullable || converted.may_be_null,
        });
    let data_type = if arrays {
        wider_common(&found, Width::Wider, ansi).unwrap_or(first)
    } else {
        first
    };
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type,
            nullable,
        },
    })
}

fn trimmed(data_type: &DataType) -> bool {
    matches!(data_type, DataType::String(collation) if collation.name().ends_with("_RTRIM"))
}

fn matched(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let ansi = ansi(input);
    let mut conversions = Vec::with_capacity(input.arguments.len());
    let mut nullable = false;
    for (at, argument) in input.arguments.iter().enumerate() {
        let from = &argument.data_type;
        let accepted = match from {
            DataType::String(collation) if at == 0 => {
                matches!(collation.name().as_str(), "UTF8_BINARY" | "UTF8_LCASE")
            }
            DataType::String(_) => !trimmed(from),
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
        };
        let conversion = match from {
            DataType::String(_) if accepted => Conversion::Keep,
            DataType::String(_) => {
                return Err(repark_function_api::unexpected_input(
                    at,
                    &Expect::String,
                    from,
                    conversions,
                ));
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
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => {
                match implicit_type(from, &Expect::Exact(DataType::string()), ansi) {
                    Some(target) => {
                        let may_be_null = force_nullable(from, &target);
                        Conversion::Cast(Converted::new(target, may_be_null))
                    }
                    None => {
                        return Err(repark_function_api::unexpected_input(
                            at,
                            &Expect::String,
                            from,
                            conversions,
                        ));
                    }
                }
            }
        };
        nullable |= argument.nullable
            || matches!(&conversion, Conversion::Cast(converted) if converted.may_be_null);
        conversions.push(conversion);
    }
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: DataType::Boolean,
            nullable,
        },
    })
}

pub fn like_declaration(
    name: &str,
    display: &str,
    style: CallStyle,
    failure: Failure,
) -> Result<Declaration, Error> {
    Ok(Declaration::new(
        FunctionId::builtin(name)?,
        &[],
        Kind::Scalar,
        vec![Signature::of(&["value", "pattern"])],
        TypeRule::Function(NamedRule {
            name: "spark.like",
            resolve: matched,
            variables: None,
        }),
        Properties {
            determinism: Determinism::Deterministic,
            failure,
            null_intolerant: true,
            foldable: true,
            named_arguments: false,
            reads: vec![Facet::Ansi],
        },
    )?
    .with_display(display, style))
}

pub fn concat_declaration() -> Result<Declaration, Error> {
    Ok(Declaration::new(
        FunctionId::builtin("concat")?,
        &[],
        Kind::Scalar,
        vec![Signature::repeated(&["value"], 0)],
        TypeRule::Function(NamedRule {
            name: "spark.concat",
            resolve: concatenated,
            variables: None,
        }),
        Properties {
            determinism: Determinism::Deterministic,
            failure: Failure::NEVER,
            null_intolerant: true,
            foldable: true,
            named_arguments: false,
            reads: vec![Facet::Ansi],
        },
    )?
    .with_display("concat", CallStyle::Function))
}

pub fn in_declaration() -> Result<Declaration, Error> {
    Ok(Declaration::new(
        FunctionId::builtin("in")?,
        &[],
        Kind::Scalar,
        vec![Signature::repeated(&["value", "list"], 2)],
        TypeRule::Function(NamedRule {
            name: "spark.in",
            resolve: in_list,
            variables: None,
        }),
        Properties {
            determinism: Determinism::Deterministic,
            failure: Failure::NEVER,
            null_intolerant: false,
            foldable: true,
            named_arguments: false,
            reads: vec![Facet::Ansi],
        },
    )?
    .with_display("in", CallStyle::Function))
}
