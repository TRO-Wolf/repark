use repark_error::Condition;
use repark_types::{DataType, MAX_DECIMAL_PRECISION};

use super::{
    Bound, Conversion, Converted, Fill, Output, Refusal, RuleInput, Site, unexpected_input,
    wrong_count,
};
use crate::expect::Expect;
use crate::failure::quoted_type;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommonKind {
    Wider,
    WiderWithoutStringPromotion,
    Tightest,
    Concat,
    Arithmetic,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListStyle {
    Or,
    Brackets,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Arguments {
    Each {
        expected: Vec<Expect>,
        repeated: Option<Expect>,
        site: Option<Site>,
    },
    Common {
        kind: CommonKind,
        style: ListStyle,
    },
    Unchecked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Linear {
    pub precision: i32,
    pub scale: i32,
    pub constant: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResultType {
    Fixed(DataType),
    Argument(usize),
    Element(usize),
    ArrayOf {
        argument: usize,
        contains_null: bool,
    },
    Decimal {
        argument: usize,
        precision: Linear,
        scale: Linear,
    },
    ByType {
        argument: usize,
        cases: Vec<(Expect, ResultType)>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Nullable {
    Never,
    Always,
    Arguments,
    AllArguments,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataRule {
    pub arguments: Arguments,
    pub result: ResultType,
    pub nullable: Nullable,
}

impl Linear {
    #[must_use]
    pub fn of(precision: i32, scale: i32, constant: i32) -> Self {
        Self {
            precision,
            scale,
            constant,
        }
    }

    fn apply(self, precision: u8, scale: u8) -> u32 {
        let value =
            self.precision * i32::from(precision) + self.scale * i32::from(scale) + self.constant;
        u32::try_from(value.clamp(0, i32::from(MAX_DECIMAL_PRECISION))).unwrap_or_default()
    }
}

fn type_list(types: &[DataType], style: ListStyle) -> String {
    let quoted: Vec<String> = types.iter().map(|t| quoted_type(&t.sql())).collect();
    match style {
        ListStyle::Or => format!("({})", quoted.join(" or ")),
        ListStyle::Brackets => format!("[{}]", quoted.join(", ")),
    }
}

fn internal(message: &str) -> Refusal {
    Refusal::new(
        Condition::InternalError,
        vec![("message", Fill::Text(message.to_string()))],
    )
}

impl ResultType {
    fn resolve(&self, types: &[DataType]) -> Result<DataType, Refusal> {
        let mut current = self;
        loop {
            match current {
                ResultType::Fixed(data_type) => return Ok(data_type.clone()),
                ResultType::Argument(index) => {
                    return types
                        .get(*index)
                        .cloned()
                        .ok_or_else(|| internal("the result names a missing argument"));
                }
                ResultType::Element(index) => {
                    return match types.get(*index) {
                        Some(DataType::Array { element, .. }) => Ok(element.as_ref().clone()),
                        Some(_) | None => {
                            Err(internal("the result names an element of a non-array"))
                        }
                    };
                }
                ResultType::ArrayOf {
                    argument,
                    contains_null,
                } => {
                    let element = types
                        .get(*argument)
                        .cloned()
                        .ok_or_else(|| internal("the result names a missing argument"))?;
                    return Ok(DataType::array(element, *contains_null));
                }
                ResultType::Decimal {
                    argument,
                    precision,
                    scale,
                } => {
                    return match types.get(*argument) {
                        Some(DataType::Decimal(decimal)) => {
                            let p = precision.apply(decimal.precision(), decimal.scale());
                            let s = scale.apply(decimal.precision(), decimal.scale());
                            DataType::decimal(p, s.min(p))
                                .map_err(|_| internal("a decimal formula left the decimal range"))
                        }
                        Some(_) | None => Err(internal("the decimal formula reads a non-decimal")),
                    };
                }
                ResultType::ByType { argument, cases } => {
                    let found = types
                        .get(*argument)
                        .ok_or_else(|| internal("the result names a missing argument"))?;
                    current = cases
                        .iter()
                        .find(|(expect, _)| expect.accepts(found))
                        .map(|(_, rule)| rule)
                        .ok_or_else(|| internal("no result case accepts the argument"))?;
                }
            }
        }
    }
}

fn each(
    input: &RuleInput<'_>,
    expected: &[Expect],
    repeated: Option<&Expect>,
    site: Option<Site>,
) -> Result<Vec<Conversion>, Refusal> {
    let arguments = input.arguments;
    let fits = match repeated {
        Some(_) => arguments.len() >= expected.len(),
        None => arguments.len() == expected.len(),
    };
    if !fits {
        let count = match repeated {
            Some(_) => format!("> {}", expected.len().saturating_sub(1)),
            None => expected.len().to_string(),
        };
        return Err(wrong_count(&count, arguments.len()));
    }
    let expects: Vec<&Expect> = (0..arguments.len())
        .filter_map(|index| expected.get(index).or(repeated))
        .collect();
    let conversions: Vec<Conversion> = arguments
        .iter()
        .zip(&expects)
        .map(|(argument, expect)| match site {
            Some(site) if !expect.accepts(&argument.data_type) => input
                .coercion
                .implicit(&argument.data_type, expect, site, input.mode)
                .map_or(Conversion::Keep, Conversion::Cast),
            Some(_) | None => Conversion::Keep,
        })
        .collect();
    for (index, ((argument, expect), conversion)) in
        arguments.iter().zip(&expects).zip(&conversions).enumerate()
    {
        let found = match conversion {
            Conversion::Cast(converted) => &converted.data_type,
            Conversion::Keep => &argument.data_type,
        };
        if !expect.accepts(found) {
            return Err(unexpected_input(index, expect, found, conversions.clone()));
        }
    }
    Ok(conversions)
}

fn common(
    input: &RuleInput<'_>,
    kind: CommonKind,
    style: ListStyle,
) -> Result<Vec<Conversion>, Refusal> {
    let types: Vec<DataType> = input
        .arguments
        .iter()
        .map(|a| a.data_type.clone())
        .collect();
    let Some(common) = input.coercion.common(&types, kind, input.mode) else {
        return Err(Refusal::new(
            Condition::DatatypeMismatchDataDiffTypes,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text(type_list(&types, style))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    };
    Ok(input
        .arguments
        .iter()
        .map(|argument| {
            if argument.data_type == common {
                Conversion::Keep
            } else {
                let may_be_null =
                    input
                        .coercion
                        .may_be_null(&argument.data_type, &common, input.mode);
                Conversion::Cast(Converted::new(common.clone(), may_be_null))
            }
        })
        .collect())
}

impl DataRule {
    pub fn resolve(&self, input: &RuleInput<'_>) -> Result<Bound, Refusal> {
        let arguments = input.arguments;
        let conversions = match &self.arguments {
            Arguments::Each {
                expected,
                repeated,
                site,
            } => each(input, expected, repeated.as_ref(), *site)?,
            Arguments::Common { kind, style } => common(input, *kind, *style)?,
            Arguments::Unchecked => vec![Conversion::Keep; arguments.len()],
        };
        let mut types = Vec::with_capacity(arguments.len());
        let mut any_nullable = false;
        let mut all_nullable = !arguments.is_empty();
        for (argument, conversion) in arguments.iter().zip(&conversions) {
            match conversion {
                Conversion::Cast(converted) => {
                    types.push(converted.data_type.clone());
                    any_nullable |= argument.nullable || converted.may_be_null;
                    all_nullable &= argument.nullable || converted.may_be_null;
                }
                Conversion::Keep => {
                    types.push(argument.data_type.clone());
                    any_nullable |= argument.nullable;
                    all_nullable &= argument.nullable;
                }
            }
        }
        let data_type = self.result.resolve(&types)?;
        let nullable = match self.nullable {
            Nullable::Never => false,
            Nullable::Always => true,
            Nullable::Arguments => any_nullable,
            Nullable::AllArguments => all_nullable,
        };
        Ok(Bound {
            conversions,
            output: Output::Value {
                data_type,
                nullable,
            },
        })
    }
}
