use repark_function_api::{
    Argument, Bound, CommonKind, Expect, Refusal, RuleInput, Variable, unexpected_input,
};
use repark_types::DataType;

use crate::create::not_yet;
use crate::rules::{internal, keep, value};

fn at<'a>(input: &'a RuleInput<'a>, index: usize) -> Result<&'a Argument, Refusal> {
    input
        .arguments
        .get(index)
        .ok_or_else(|| internal("an argument"))
}

fn array_at<'a>(input: &'a RuleInput<'a>, index: usize) -> Result<(&'a DataType, bool), Refusal> {
    let argument = at(input, index)?;
    if let DataType::Array {
        element,
        contains_null,
    } = &argument.data_type
    {
        return Ok((element.as_ref(), *contains_null));
    }
    Err(unexpected_input(
        index,
        &Expect::Array,
        &argument.data_type,
        keep(input),
    ))
}

fn map_at<'a>(
    input: &'a RuleInput<'a>,
    index: usize,
) -> Result<(&'a DataType, &'a DataType, bool), Refusal> {
    let argument = at(input, index)?;
    if let DataType::Map {
        key,
        value,
        value_contains_null,
    } = &argument.data_type
    {
        return Ok((key.as_ref(), value.as_ref(), *value_contains_null));
    }
    Err(unexpected_input(
        index,
        &Expect::Map,
        &argument.data_type,
        keep(input),
    ))
}

fn lambda_at<'a>(input: &'a RuleInput<'a>, index: usize) -> Result<&'a Argument, Refusal> {
    let argument = at(input, index)?;
    if argument.lambda.is_some() {
        Ok(argument)
    } else {
        Err(not_yet(
            "a higher-order function over an argument that is not a lambda",
        ))
    }
}

fn variable(data_type: &DataType, nullable: bool) -> Variable {
    Variable {
        data_type: data_type.clone(),
        nullable,
    }
}

pub(crate) fn aggregate_variables(
    input: &RuleInput<'_>,
    index: usize,
) -> Result<Vec<Variable>, Refusal> {
    let (element, contains_null) = array_at(input, 0)?;
    let accumulator = variable(&at(input, 1)?.data_type, true);
    match index {
        2 => Ok(vec![accumulator, variable(element, contains_null)]),
        3 => Ok(vec![accumulator]),
        _ => Err(internal("no lambda at this position")),
    }
}

pub(crate) fn aggregate_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let array = at(input, 0)?;
    array_at(input, 0)?;
    let start = &at(input, 1)?.data_type;
    let merge = lambda_at(input, 2)?;
    if matches!(merge.data_type, DataType::Null) && !matches!(start, DataType::Null) {
        return Err(not_yet(
            "aggregate whose merge lambda gives NULL for a typed start",
        ));
    }
    if !start.equals_structurally(&merge.data_type, true) {
        return Err(unexpected_input(
            2,
            &Expect::Exact(start.clone()),
            &merge.data_type,
            keep(input),
        ));
    }
    if input.arguments.len() < 4 {
        return Ok(Bound {
            conversions: keep(input),
            output: value(start.clone(), true),
        });
    }
    let finish = lambda_at(input, 3)?;
    Ok(Bound {
        conversions: keep(input),
        output: value(finish.data_type.clone(), array.nullable || finish.nullable),
    })
}

pub(crate) fn zip_with_variables(
    input: &RuleInput<'_>,
    index: usize,
) -> Result<Vec<Variable>, Refusal> {
    let (left, _) = array_at(input, 0)?;
    let (right, _) = array_at(input, 1)?;
    if index != 2 {
        return Err(internal("no lambda at this position"));
    }
    Ok(vec![variable(left, true), variable(right, true)])
}

pub(crate) fn zip_with_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    array_at(input, 0)?;
    array_at(input, 1)?;
    let body = lambda_at(input, 2)?;
    let nullable = at(input, 0)?.nullable || at(input, 1)?.nullable;
    Ok(Bound {
        conversions: keep(input),
        output: value(
            DataType::array(body.data_type.clone(), body.nullable),
            nullable,
        ),
    })
}

pub(crate) fn entry_variables(
    input: &RuleInput<'_>,
    index: usize,
) -> Result<Vec<Variable>, Refusal> {
    let (key, value_type, value_contains_null) = map_at(input, 0)?;
    if index != 1 {
        return Err(internal("no lambda at this position"));
    }
    Ok(vec![
        variable(key, false),
        variable(value_type, value_contains_null),
    ])
}

pub(crate) fn map_filter_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    map_at(input, 0)?;
    let map = at(input, 0)?;
    let body = lambda_at(input, 1)?;
    if !matches!(body.data_type, DataType::Boolean | DataType::Null) {
        return Err(unexpected_input(
            1,
            &Expect::Exact(DataType::Boolean),
            &body.data_type,
            keep(input),
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(map.data_type.clone(), map.nullable),
    })
}

pub(crate) fn transform_values_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let (key, _, _) = map_at(input, 0)?;
    let body = lambda_at(input, 1)?;
    Ok(Bound {
        conversions: keep(input),
        output: value(
            DataType::map(key.clone(), body.data_type.clone(), body.nullable),
            at(input, 0)?.nullable,
        ),
    })
}

pub(crate) fn transform_keys_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let (_, value_type, value_contains_null) = map_at(input, 0)?;
    let body = lambda_at(input, 1)?;
    crate::order::map_key(&body.data_type)?;
    Ok(Bound {
        conversions: keep(input),
        output: value(
            DataType::map(
                body.data_type.clone(),
                value_type.clone(),
                value_contains_null,
            ),
            at(input, 0)?.nullable,
        ),
    })
}

fn zipped_key(input: &RuleInput<'_>) -> Result<DataType, Refusal> {
    let (left, _, _) = map_at(input, 0)?;
    let (right, _, _) = map_at(input, 1)?;
    let differ = || not_yet("map_zip_with over maps whose key types differ");
    if !left.equals_ignore_nullability(right) {
        return Err(differ());
    }
    input
        .coercion
        .common(
            &[left.clone(), right.clone()],
            CommonKind::Wider,
            input.mode,
        )
        .ok_or_else(differ)
}

pub(crate) fn map_zip_with_variables(
    input: &RuleInput<'_>,
    index: usize,
) -> Result<Vec<Variable>, Refusal> {
    let (first, left, _) = map_at(input, 0)?;
    let (_, right, _) = map_at(input, 1)?;
    if index != 2 {
        return Err(internal("no lambda at this position"));
    }
    let key = zipped_key(input).unwrap_or_else(|_| first.clone());
    Ok(vec![
        variable(&key, false),
        variable(left, true),
        variable(right, true),
    ])
}

pub(crate) fn map_zip_with_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let key = zipped_key(input)?;
    if !crate::order::orderable(&key) {
        return Err(not_yet(
            "map_zip_with over maps whose keys are not orderable",
        ));
    }
    let body = lambda_at(input, 2)?;
    let nullable = at(input, 0)?.nullable || at(input, 1)?.nullable;
    Ok(Bound {
        conversions: keep(input),
        output: value(
            DataType::map(key, body.data_type.clone(), body.nullable),
            nullable,
        ),
    })
}

pub(crate) fn comparator_variables(
    input: &RuleInput<'_>,
    index: usize,
) -> Result<Vec<Variable>, Refusal> {
    let (element, contains_null) = array_at(input, 0)?;
    if index != 1 {
        return Err(internal("no lambda at this position"));
    }
    Ok(vec![
        variable(element, contains_null),
        variable(element, contains_null),
    ])
}

pub(crate) fn comparator_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    array_at(input, 0)?;
    let array = at(input, 0)?;
    let body = lambda_at(input, 1)?;
    if !matches!(body.data_type, DataType::Integer) {
        return Err(not_yet(
            "array_sort with a comparator that does not return INT",
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(array.data_type.clone(), array.nullable),
    })
}
