use repark_error::Condition;
use repark_function_api::{
    Arguments, Bound, CommonKind, Conversion, Converted, DataRule, Expect, Fill, Nullable, Refusal,
    ResultType, RuleInput, Site, quoted_type, unexpected_input,
};
use repark_types::{DataType, Field};

use crate::create::not_yet;
use crate::rules::{internal, keep, value};

fn with_element(input: &RuleInput<'_>) -> Result<(DataType, bool, Vec<Conversion>), Refusal> {
    let [array, item] = input.arguments else {
        return Err(internal("two arguments"));
    };
    let item_type = crate::order::literal_collated(item, &array.data_type);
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
        &[element.as_ref().clone(), item_type.clone()],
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
                (
                    "rightType",
                    Fill::Text(quoted_type(
                        &crate::order::literal_collated(item, &array.data_type).sql(),
                    )),
                ),
                ("sqlExpr", Fill::Call),
            ],
        ));
    };
    let array_conversion = if element.equals_ignore_case_and_nullability(&common) {
        Conversion::Keep
    } else {
        let target = DataType::array(common.clone(), *contains_null);
        let may_be_null = input
            .coercion
            .may_be_null(&array.data_type, &target, input.mode);
        Conversion::Cast(Converted::new(target, may_be_null))
    };
    let item_conversion = if item_type.equals_ignore_case_and_nullability(&common) {
        Conversion::Keep
    } else {
        let may_be_null = input.coercion.may_be_null(&item_type, &common, input.mode);
        Conversion::Cast(Converted::new(common.clone(), may_be_null))
    };
    Ok((
        common,
        *contains_null,
        vec![array_conversion, item_conversion],
    ))
}

pub(crate) fn array_append_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let (common, _, conversions) = with_element(input)?;
    let nullable = input.arguments.first().is_some_and(|a| a.nullable);
    Ok(Bound {
        conversions,
        output: value(as_nullable(&DataType::array(common, true)), nullable),
    })
}

fn as_nullable(data_type: &DataType) -> DataType {
    if let DataType::Array { element, .. } = data_type {
        return DataType::array(as_nullable(element), true);
    }
    if let DataType::Map { key, value, .. } = data_type {
        return DataType::map(as_nullable(key), as_nullable(value), true);
    }
    if let DataType::Struct(fields) = data_type {
        return DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    Field::new(field.name(), as_nullable(field.data_type()), true)
                        .with_metadata_of(field)
                })
                .collect(),
        );
    }
    data_type.clone()
}

fn null_type(input: &RuleInput<'_>) -> Option<Refusal> {
    let array_null = input
        .arguments
        .first()
        .is_some_and(|a| matches!(a.data_type, DataType::Null));
    let literal_null = input
        .arguments
        .get(1)
        .is_some_and(|a| matches!(a.data_type, DataType::Null) && a.value.is_some());
    let not_array = !input
        .arguments
        .first()
        .is_some_and(|a| matches!(a.data_type, DataType::Array { .. }));
    (array_null || (literal_null && not_array)).then(|| {
        Refusal::new(
            Condition::DatatypeMismatchNullType,
            vec![("functionName", Fill::Function), ("sqlExpr", Fill::Call)],
        )
    })
}

pub(crate) fn array_position_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(refusal) = null_type(input) {
        return Err(refusal);
    }
    let (common, _, conversions) = with_element(input)?;
    crate::order::ordered(&common)?;
    let nullable = input.arguments.iter().any(|a| a.nullable);
    Ok(Bound {
        conversions,
        output: value(DataType::Long, nullable),
    })
}

pub(crate) fn slice_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    DataRule {
        arguments: Arguments::Each {
            expected: vec![
                Expect::Array,
                Expect::Exact(DataType::Integer),
                Expect::Exact(DataType::Integer),
            ],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Argument(0),
        nullable: Nullable::Arguments,
    }
    .resolve(input)
}

fn index_conversion(item: &repark_function_api::Argument) -> Option<Conversion> {
    match item.data_type {
        DataType::Integer => Some(Conversion::Keep),
        DataType::Byte | DataType::Short => {
            Some(Conversion::Cast(Converted::new(DataType::Integer, false)))
        }
        DataType::Null
        | DataType::Boolean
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
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => None,
    }
}

fn element_of(input: &RuleInput<'_>, try_form: bool) -> Result<Bound, Refusal> {
    let [array, item] = input.arguments else {
        return Err(internal("two arguments"));
    };
    match &array.data_type {
        DataType::Array {
            element,
            contains_null,
        } => {
            let Some(index) = index_conversion(item) else {
                return Err(unexpected_input(
                    1,
                    &Expect::Exact(DataType::Integer),
                    &item.data_type,
                    keep(input),
                ));
            };
            let literal = item.foldable && !item.nullable;
            let nullable = try_form
                || input.mode.ansi() == Some(false)
                || literal
                || *contains_null
                || array.nullable;
            Ok(Bound {
                conversions: vec![Conversion::Keep, index],
                output: value(element.as_ref().clone(), nullable),
            })
        }
        DataType::Map { .. } => Err(not_yet("element_at over a map")),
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
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => Err(unexpected_input(
            0,
            &Expect::OneOf(vec![Expect::Array, Expect::Map]),
            &array.data_type,
            keep(input),
        )),
    }
}

pub(crate) fn element_at_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    element_of(input, false)
}

pub(crate) fn try_element_at_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    element_of(input, true).map_err(|mut refusal| {
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text("\"element_at(\u{1}0\u{1}, \u{1}1\u{1})\"".to_string());
            }
        }
        refusal
    })
}

pub(crate) fn get_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(first) = input.arguments.first()
        && !matches!(first.data_type, DataType::Array { .. })
    {
        return Err(unexpected_input(
            0,
            &Expect::Array,
            &first.data_type,
            keep(input),
        ));
    }
    DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::Array, Expect::Exact(DataType::Integer)],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Element(0),
        nullable: Nullable::Always,
    }
    .resolve(input)
}

pub(crate) fn array_insert_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [array, position, item] = input.arguments else {
        return Err(internal("three arguments"));
    };
    if !matches!(array.data_type, DataType::Array { .. }) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchArrayFunctionDiffTypes,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text("\"ARRAY\"".to_string())),
                ("leftType", Fill::Text(quoted_type(&array.data_type.sql()))),
                (
                    "rightType",
                    Fill::Text(quoted_type(
                        &crate::order::literal_collated(item, &array.data_type).sql(),
                    )),
                ),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    let Some(index) = index_conversion(position) else {
        return Err(unexpected_input(
            1,
            &Expect::Exact(DataType::Integer),
            &position.data_type,
            keep(input),
        ));
    };
    let pair = [array.clone(), item.clone()];
    let (common, _, conversions) = with_element(&RuleInput {
        arguments: &pair,
        mode: input.mode,
        coercion: input.coercion,
    })
    .map_err(|mut refusal| {
        for (_, fill) in &mut refusal.parameters {
            if let Fill::Argument(at) = fill
                && *at == 1
            {
                *at = 2;
            }
        }
        refusal.conversions = keep(input);
        refusal
    })?;
    let [array_conversion, item_conversion] =
        <[Conversion; 2]>::try_from(conversions).map_err(|_| internal("two conversions"))?;
    Ok(Bound {
        conversions: vec![array_conversion, index, item_conversion],
        output: value(
            as_nullable(&DataType::array(common, true)),
            array.nullable || position.nullable,
        ),
    })
}

pub(crate) fn array_join_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let strings = DataType::array(DataType::string(), true);
    let Some(first) = input.arguments.first() else {
        return Err(internal("an array"));
    };
    let refuse = || {
        unexpected_input(
            0,
            &Expect::Exact(strings.clone()),
            &first.data_type,
            keep(input),
        )
    };
    let delimiter = match input.arguments.get(1).map(|a| &a.data_type) {
        Some(DataType::String(collation)) => DataType::String(*collation),
        Some(_) | None => DataType::string(),
    };
    let mut result = DataType::string();
    let first_conversion = match &first.data_type {
        DataType::Null => {
            result = delimiter.clone();
            Conversion::Cast(Converted::null_literal(DataType::array(delimiter, true)))
        }
        DataType::Array {
            element,
            contains_null,
        } => {
            if let DataType::String(collation) = element.as_ref() {
                result = DataType::String(*collation);
                Conversion::Keep
            } else if let Some(converted) =
                input
                    .coercion
                    .implicit(element, &Expect::String, Site::Implicit, input.mode)
            {
                let target = DataType::array(converted.data_type, *contains_null);
                Conversion::Cast(Converted::new(target, false))
            } else {
                return Err(refuse());
            }
        }
        DataType::Boolean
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
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => return Err(refuse()),
    };
    let mut expected = vec![Expect::Any, Expect::String];
    if input.arguments.len() > 2 {
        expected.push(Expect::String);
    }
    let mut bound = DataRule {
        arguments: Arguments::Each {
            expected,
            repeated: None,
            site: Some(Site::Rule("spark.expects_input_types")),
        },
        result: ResultType::Fixed(result),
        nullable: Nullable::Arguments,
    }
    .resolve(input)?;
    if let Some(conversion) = bound.conversions.first_mut() {
        *conversion = first_conversion;
    }
    Ok(bound)
}

pub(crate) fn array_remove_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [array, item] = input.arguments else {
        return Err(internal("two arguments"));
    };
    let DataType::Array { contains_null, .. } = &array.data_type else {
        return Err(Refusal::new(
            Condition::DatatypeMismatchArrayFunctionDiffTypes,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text("\"ARRAY\"".to_string())),
                ("leftType", Fill::Text(quoted_type(&array.data_type.sql()))),
                (
                    "rightType",
                    Fill::Text(quoted_type(
                        &crate::order::literal_collated(item, &array.data_type).sql(),
                    )),
                ),
                ("sqlExpr", Fill::Call),
            ],
        ));
    };
    let (common, _, conversions) = with_element(input)?;
    crate::order::ordered(&common)?;
    Ok(Bound {
        conversions,
        output: value(
            DataType::array(common, *contains_null),
            array.nullable || item.nullable,
        ),
    })
}
