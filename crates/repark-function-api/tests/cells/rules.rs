use repark_error::Condition;
use repark_function_api::{
    Argument, Bound, Column, CommonKind, Conversion, Converted, DataRule, Expect, Facet, Fill,
    Nullable, Output, Refusal, ResultType, RuleInput, Setting, Site, Variable, quoted_type,
    unexpected_input,
};
use repark_types::{DataType, Scalar};

use crate::declare::{each, exact, one_of};

pub fn value(data_type: DataType, nullable: bool) -> Output {
    Output::Value {
        data_type,
        nullable,
    }
}

pub fn keep(input: &RuleInput<'_>) -> Vec<Conversion> {
    vec![Conversion::Keep; input.arguments.len()]
}

pub fn any_nullable(input: &RuleInput<'_>) -> bool {
    input.arguments.iter().any(|argument| argument.nullable)
}

pub fn first_type<'a>(input: &'a RuleInput<'a>) -> Result<&'a DataType, Refusal> {
    input
        .arguments
        .first()
        .map(|argument| &argument.data_type)
        .ok_or_else(|| internal("no argument"))
}

pub fn internal(message: &str) -> Refusal {
    Refusal::new(
        Condition::InternalError,
        vec![("message", Fill::Text(message.to_string()))],
    )
}

pub fn count_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.is_empty() {
        return Err(Refusal::new(
            Condition::WrongNumArgsWithSuggestion,
            vec![
                ("functionName", Fill::Function),
                ("expectedNum", Fill::Text(" >= 1".to_string())),
                ("actualNum", Fill::Text("0".to_string())),
                ("legacyNum", Fill::Text("0".to_string())),
                (
                    "legacyConfKey",
                    Fill::Text("\"spark.sql.legacy.allowParameterlessCount\"".to_string()),
                ),
                ("legacyConfValue", Fill::Text("\"true\"".to_string())),
            ],
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(DataType::Long, false),
    })
}

pub fn orderable(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::Map { .. } | DataType::Variant => return false,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
            }
            _ => {}
        }
    }
    true
}

pub fn extremum_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let found = first_type(input)?;
    if !orderable(found) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchInvalidOrderingType,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text(quoted_type(&found.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(found.clone(), true),
    })
}

pub fn first_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(flag) = input.arguments.get(1) {
        let literal = matches!(flag.value, Some(Scalar::Boolean(_)));
        if !literal {
            return Err(Refusal::new(
                Condition::LegacyErrorTemp1210,
                vec![("funcName", Fill::Text("first".to_string()))],
            ));
        }
    }
    let found = first_type(input)?;
    Ok(Bound {
        conversions: keep(input),
        output: value(found.clone(), true),
    })
}

pub fn size_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let rule = DataRule {
        arguments: each(vec![one_of(vec![Expect::Array, Expect::Map])]),
        result: ResultType::Fixed(DataType::Integer),
        nullable: Nullable::Arguments,
    };
    let mut bound = rule.resolve(input)?;
    let legacy = matches!(
        input.mode.get(Facet::LegacySizeOfNull),
        Some(Setting::LegacySizeOfNull(true))
    ) && input.mode.ansi() == Some(false);
    if legacy && let Output::Value { nullable, .. } = &mut bound.output {
        *nullable = false;
    }
    Ok(bound)
}

pub fn columns_of(collection: &DataType, position: bool) -> Option<Vec<Column>> {
    let mut columns = Vec::new();
    if position {
        columns.push(Column {
            name: "pos".to_string(),
            data_type: DataType::Integer,
            nullable: false,
        });
    }
    match collection {
        DataType::Array {
            element,
            contains_null,
        } => columns.push(Column {
            name: "col".to_string(),
            data_type: element.as_ref().clone(),
            nullable: *contains_null,
        }),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => {
            columns.push(Column {
                name: "key".to_string(),
                data_type: key.as_ref().clone(),
                nullable: false,
            });
            columns.push(Column {
                name: "value".to_string(),
                data_type: value.as_ref().clone(),
                nullable: *value_contains_null,
            });
        }
        _ => return None,
    }
    Some(columns)
}

pub fn explode_with(input: &RuleInput<'_>, position: bool) -> Result<Bound, Refusal> {
    let expect = one_of(vec![Expect::Array, Expect::Map]);
    let found = first_type(input)?;
    let columns = columns_of(found, position)
        .ok_or_else(|| unexpected_input(0, &expect, found, keep(input)))?;
    Ok(Bound {
        conversions: keep(input),
        output: Output::Columns(columns),
    })
}

pub fn explode_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    explode_with(input, false)
}

pub fn posexplode_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    explode_with(input, true)
}

pub fn round_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let rule = DataRule {
        arguments: each(vec![Expect::Numeric, exact(DataType::Integer)]),
        result: ResultType::Argument(0),
        nullable: Nullable::Always,
    };
    let mut bound = rule.resolve(input)?;
    let scale_argument = input.arguments.get(1).ok_or_else(|| internal("no scale"))?;
    let scale = match (&scale_argument.value, scale_argument.foldable) {
        (Some(Scalar::Integer(scale)), _) => *scale,
        (_, true) => 0,
        (_, false) => {
            return Err(Refusal::new(
                Condition::DatatypeMismatchNonFoldableInput,
                vec![
                    ("inputName", Fill::Text("`scale`".to_string())),
                    ("inputType", Fill::Text("\"INT\"".to_string())),
                    ("inputExpr", Fill::Argument(1)),
                    ("sqlExpr", Fill::Call),
                ],
            )
            .with_conversions(bound.conversions));
        }
    };
    if let Output::Value { data_type, .. } = &mut bound.output
        && let DataType::Decimal(decimal) = data_type
    {
        let (p, s) = (i64::from(decimal.precision()), i64::from(decimal.scale()));
        let integral = p - s + 1;
        let (precision, new_scale) = if scale < 0 {
            (integral.max(1 - i64::from(scale)), 0)
        } else {
            let new_scale = s.min(i64::from(scale));
            (integral + new_scale, new_scale)
        };
        let precision = u32::try_from(precision.min(38)).unwrap();
        let new_scale = u32::try_from(new_scale.min(38)).unwrap();
        *data_type = DataType::decimal(precision, new_scale.min(precision)).unwrap();
    }
    Ok(bound)
}

pub fn lag_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let first = first_type(input)?.clone();
    let rule = DataRule {
        arguments: each(vec![
            Expect::Any,
            exact(DataType::Integer),
            one_of(vec![exact(first), exact(DataType::Null)]),
        ]),
        result: ResultType::Argument(0),
        nullable: Nullable::Always,
    };
    rule.resolve(input)
}

pub fn element_variables(input: &RuleInput<'_>, index: usize) -> Result<Vec<Variable>, Refusal> {
    let arity = input
        .arguments
        .get(index)
        .and_then(|argument| argument.lambda)
        .ok_or_else(|| internal("not a lambda"))?;
    let element = match input.arguments.first().map(|argument| &argument.data_type) {
        Some(DataType::Array {
            element,
            contains_null,
        }) => Variable {
            data_type: element.as_ref().clone(),
            nullable: *contains_null,
        },
        _ => Variable {
            data_type: DataType::Null,
            nullable: true,
        },
    };
    let index_variable = Variable {
        data_type: DataType::Integer,
        nullable: false,
    };
    Ok([element, index_variable].into_iter().take(arity).collect())
}

pub fn require_array(input: &RuleInput<'_>) -> Result<(), Refusal> {
    let found = first_type(input)?;
    if Expect::Array.accepts(found) {
        Ok(())
    } else {
        Err(unexpected_input(0, &Expect::Array, found, keep(input)))
    }
}

pub fn transform_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    require_array(input)?;
    let body = input
        .arguments
        .get(1)
        .ok_or_else(|| internal("no lambda"))?;
    let nullable = input
        .arguments
        .first()
        .is_some_and(|argument| argument.nullable);
    Ok(Bound {
        conversions: keep(input),
        output: value(
            DataType::array(body.data_type.clone(), body.nullable),
            nullable,
        ),
    })
}

pub fn filter_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    require_array(input)?;
    let found = first_type(input)?;
    let nullable = input
        .arguments
        .first()
        .is_some_and(|argument| argument.nullable);
    Ok(Bound {
        conversions: keep(input),
        output: value(found.clone(), nullable),
    })
}

pub fn array_contains_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [array, item] = input.arguments else {
        return Err(internal("two arguments"));
    };
    if matches!(array.data_type, DataType::Null) || matches!(item.data_type, DataType::Null) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchNullType,
            vec![("functionName", Fill::Function), ("sqlExpr", Fill::Call)],
        ));
    }
    let DataType::Array {
        element,
        contains_null,
    } = &array.data_type
    else {
        return Err(unexpected_input(
            0,
            &Expect::Array,
            &array.data_type,
            keep(input),
        ));
    };
    let common = input.coercion.common(
        &[element.as_ref().clone(), item.data_type.clone()],
        CommonKind::Tightest,
        input.mode,
    );
    let Some(common) = common else {
        return Err(Refusal::new(
            Condition::DatatypeMismatchArrayFunctionDiffTypes,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text("\"ARRAY\"".to_string())),
                ("leftType", Fill::Text(quoted_type(&array.data_type.sql()))),
                ("rightType", Fill::Text(quoted_type(&item.data_type.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    };
    let array_conversion = if **element == common {
        Conversion::Keep
    } else {
        let target = DataType::array(common.clone(), *contains_null);
        let may_be_null = input
            .coercion
            .may_be_null(&array.data_type, &target, input.mode);
        Conversion::Cast(Converted::new(target, may_be_null))
    };
    let item_conversion = if item.data_type == common {
        Conversion::Keep
    } else {
        let may_be_null = input
            .coercion
            .may_be_null(&item.data_type, &common, input.mode);
        Conversion::Cast(Converted::new(common, may_be_null))
    };
    Ok(Bound {
        conversions: vec![array_conversion, item_conversion],
        output: value(DataType::Boolean, any_nullable(input) || *contains_null),
    })
}

pub fn concat_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let all_binary = !input.arguments.is_empty()
        && input
            .arguments
            .iter()
            .all(|argument| argument.data_type == DataType::Binary);
    if all_binary {
        return Ok(Bound {
            conversions: keep(input),
            output: value(DataType::Binary, any_nullable(input)),
        });
    }
    let mut conversions = Vec::new();
    let mut types = Vec::new();
    let mut nullable = false;
    for argument in input.arguments {
        let conversion = if Expect::String.accepts(&argument.data_type) {
            Conversion::Keep
        } else {
            input
                .coercion
                .implicit(
                    &argument.data_type,
                    &Expect::String,
                    Site::Rule("concat"),
                    input.mode,
                )
                .map_or(Conversion::Keep, Conversion::Cast)
        };
        match &conversion {
            Conversion::Cast(converted) => {
                types.push(converted.data_type.clone());
                nullable |= argument.nullable || converted.may_be_null;
            }
            Conversion::Keep => {
                types.push(argument.data_type.clone());
                nullable |= argument.nullable;
            }
        }
        conversions.push(conversion);
    }
    let first = types.first().cloned().unwrap_or_else(DataType::string);
    if types.iter().all(|t| *t == first) {
        return Ok(Bound {
            conversions,
            output: value(first, nullable),
        });
    }
    let all_arrays = types.iter().all(|t| matches!(t, DataType::Array { .. }));
    let common = if all_arrays {
        input
            .coercion
            .common(&types, CommonKind::Concat, input.mode)
    } else {
        None
    };
    if let Some(common) = common {
        Ok(Bound {
            conversions: types
                .iter()
                .map(|t| {
                    if *t == common {
                        Conversion::Keep
                    } else {
                        Conversion::Cast(Converted::new(common.clone(), false))
                    }
                })
                .collect(),
            output: value(common, nullable),
        })
    } else {
        let quoted: Vec<String> = types.iter().map(|t| quoted_type(&t.sql())).collect();
        Err(Refusal::new(
            Condition::DatatypeMismatchDataDiffTypes,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text(format!("({})", quoted.join(" or ")))),
                ("sqlExpr", Fill::Call),
            ],
        )
        .with_conversions(conversions))
    }
}

pub fn decimal_for(data_type: &DataType) -> Option<(u32, u32)> {
    match data_type {
        DataType::Byte => Some((3, 0)),
        DataType::Short => Some((5, 0)),
        DataType::Integer => Some((10, 0)),
        DataType::Long => Some((20, 0)),
        DataType::Decimal(decimal) => {
            Some((u32::from(decimal.precision()), u32::from(decimal.scale())))
        }
        _ => None,
    }
}

fn decimal_remainder(left: &Argument, right: &Argument) -> Option<Bound> {
    let decimal_side = matches!(left.data_type, DataType::Decimal(_))
        || matches!(right.data_type, DataType::Decimal(_));
    if !decimal_side {
        return None;
    }
    let (p1, s1) = decimal_for(&left.data_type)?;
    let (p2, s2) = decimal_for(&right.data_type)?;
    let widen = |argument: &Argument, p: u32, s: u32| {
        if matches!(argument.data_type, DataType::Decimal(_)) {
            Conversion::Keep
        } else {
            Conversion::Cast(Converted::new(DataType::decimal(p, s).unwrap(), false))
        }
    };
    let scale = s1.max(s2);
    let precision = ((p1 - s1).min(p2 - s2) + scale).min(38);
    Some(Bound {
        conversions: vec![widen(left, p1, s1), widen(right, p2, s2)],
        output: value(
            DataType::decimal(precision, scale.min(precision)).unwrap(),
            true,
        ),
    })
}

pub fn mod_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [left, right] = input.arguments else {
        return Err(internal("two arguments"));
    };
    if let Some(bound) = decimal_remainder(left, right) {
        return Ok(bound);
    }
    let promote = |data_type: &DataType| {
        let promoted = if input.mode.ansi() == Some(false) && Expect::String.accepts(data_type) {
            input.coercion.implicit(
                data_type,
                &Expect::Numeric,
                Site::Rule("arithmetic"),
                input.mode,
            )
        } else {
            None
        };
        promoted.map_or_else(|| data_type.clone(), |converted| converted.data_type)
    };
    let (left_type, right_type) = (promote(&left.data_type), promote(&right.data_type));
    let types = [left_type.clone(), right_type.clone()];
    let Some(common) = input
        .coercion
        .common(&types, CommonKind::Arithmetic, input.mode)
    else {
        return Err(Refusal::new(
            Condition::DatatypeMismatchBinaryOpDiffTypes,
            vec![
                ("left", Fill::Text(quoted_type(&left_type.sql()))),
                ("right", Fill::Text(quoted_type(&right_type.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    };
    let conversions: Vec<Conversion> = input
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
        .collect();
    let numeric = one_of(vec![
        Expect::Numeric,
        Expect::DayTimeInterval,
        Expect::YearMonthInterval,
    ]);
    if !numeric.accepts(&common) {
        let shown: Vec<Conversion> = input
            .arguments
            .iter()
            .zip(conversions)
            .map(|(argument, conversion)| {
                if argument.data_type == DataType::Null {
                    Conversion::Cast(Converted::null_literal(common.clone()))
                } else {
                    conversion
                }
            })
            .collect();
        return Err(Refusal::new(
            Condition::DatatypeMismatchBinaryOpWrongType,
            vec![
                ("inputType", Fill::Text("\"NUMERIC\"".to_string())),
                ("actualDataType", Fill::Text(quoted_type(&common.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        )
        .with_conversions(shown));
    }
    Ok(Bound {
        conversions,
        output: value(common, true),
    })
}
