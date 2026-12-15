use repark_error::Condition;
use repark_function_api::{
    Bound, CommonKind, Conversion, Converted, Expect, Fill, Refusal, RuleInput, quoted_type,
    unexpected_input,
};
use repark_types::{DataType, Field, Scalar};

use crate::rules::{internal, keep, value};

pub(crate) fn not_yet(construct: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(construct.to_string())),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

fn fit(input: &RuleInput<'_>, from: &DataType, to: &DataType) -> Conversion {
    if from.equals_ignore_case_and_nullability(to) {
        Conversion::Keep
    } else {
        Conversion::Cast(Converted::new(
            to.clone(),
            input.coercion.may_be_null(from, to, input.mode),
        ))
    }
}

fn nullable_after(input: &RuleInput<'_>, conversions: &[Conversion], at: usize) -> bool {
    let nullable = input.arguments.get(at).is_some_and(|a| a.nullable);
    match conversions.get(at) {
        Some(Conversion::Cast(converted)) => nullable || converted.may_be_null,
        Some(Conversion::Keep) | None => nullable,
    }
}

fn merged(input: &RuleInput<'_>, all: &[DataType]) -> Option<(DataType, Vec<Conversion>)> {
    let first = all.first().cloned().unwrap_or(DataType::Null);
    if all
        .iter()
        .all(|t| t.equals_ignore_case_and_nullability(&first))
    {
        let common = input
            .coercion
            .common(all, CommonKind::Wider, input.mode)
            .unwrap_or(first);
        return Some((common, vec![Conversion::Keep; all.len()]));
    }
    let common = input.coercion.common(all, CommonKind::Wider, input.mode)?;
    let conversions = all.iter().map(|from| fit(input, from, &common)).collect();
    Some((common, conversions))
}

fn types(input: &RuleInput<'_>) -> Vec<DataType> {
    input
        .arguments
        .iter()
        .map(|argument| argument.data_type.clone())
        .collect()
}

pub(crate) fn array_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let all = types(input);
    let Some((common, conversions)) = merged(input, &all) else {
        let listed: Vec<String> = all.iter().map(|t| quoted_type(&t.sql())).collect();
        return Err(Refusal::new(
            Condition::DatatypeMismatchDataDiffTypes,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text(format!("({})", listed.join(" or ")))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    };
    let contains = (0..conversions.len()).any(|at| nullable_after(input, &conversions, at));
    Ok(Bound {
        conversions,
        output: value(DataType::array(common, contains), false),
    })
}

pub(crate) fn map_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if !input.arguments.len().is_multiple_of(2) {
        return Err(not_yet("a map call with an odd number of arguments"));
    }
    let all = types(input);
    let keys: Vec<DataType> = all.iter().step_by(2).cloned().collect();
    let values: Vec<DataType> = all.iter().skip(1).step_by(2).cloned().collect();
    let Some((key, key_conversions)) = merged(input, &keys) else {
        return Err(not_yet("a map whose keys have no common type"));
    };
    let Some((item, value_conversions)) = merged(input, &values) else {
        let listed: Vec<String> = values.iter().map(|t| quoted_type(&t.sql())).collect();
        return Err(Refusal::new(
            Condition::DatatypeMismatchCreateMapValueDiffTypes,
            vec![
                ("functionName", Fill::Text("`map`".to_string())),
                ("dataType", Fill::Text(format!("[{}]", listed.join(", ")))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    };
    if contains_map_or_variant(&key) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchInvalidMapKeyType,
            vec![
                ("keyType", Fill::Text(quoted_type(&key.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    let mut conversions = Vec::with_capacity(all.len());
    for (k, v) in key_conversions.into_iter().zip(value_conversions) {
        conversions.push(k);
        conversions.push(v);
    }
    let contains = (1..conversions.len())
        .step_by(2)
        .any(|at| nullable_after(input, &conversions, at));
    Ok(Bound {
        conversions,
        output: value(DataType::map(key, item, contains), false),
    })
}

pub(crate) fn named_struct_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if !input.arguments.len().is_multiple_of(2) {
        return Err(not_yet(
            "a named_struct call with an odd number of arguments",
        ));
    }
    let mut fields = Vec::with_capacity(input.arguments.len() / 2);
    for pair in input.arguments.chunks(2) {
        let [name, item] = pair else {
            return Err(internal("a name and a value"));
        };
        let Some(Scalar::String(text, _)) = &name.value else {
            return Err(not_yet(
                "a named_struct field name that is not a string literal",
            ));
        };
        fields.push(Field::new(text, item.data_type.clone(), item.nullable));
    }
    Ok(Bound {
        conversions: vec![Conversion::Keep; input.arguments.len()],
        output: value(DataType::Struct(fields), false),
    })
}

pub(crate) fn arrays_zip_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let mut conversions = Vec::with_capacity(input.arguments.len());
    let mut fields = Vec::with_capacity(input.arguments.len());
    for (at, argument) in input.arguments.iter().enumerate() {
        let name = at.to_string();
        if let DataType::Array { element, .. } = &argument.data_type {
            conversions.push(Conversion::Keep);
            fields.push(Field::new(&name, element.as_ref().clone(), true));
        } else if matches!(argument.data_type, DataType::Null) {
            let null = DataType::array(DataType::Null, true);
            conversions.push(Conversion::Cast(Converted::null_literal(null)));
            fields.push(Field::new(&name, DataType::Null, true));
        } else {
            let found = &argument.data_type;
            return Err(unexpected_input(at, &Expect::Array, found, keep(input)));
        }
    }
    let nullable = input.arguments.iter().any(|argument| argument.nullable);
    Ok(Bound {
        conversions,
        output: value(DataType::array(DataType::Struct(fields), false), nullable),
    })
}

pub(crate) fn contains_map_or_variant(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::Map { .. } | DataType::Variant => return true,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Struct(fields) => pending.extend(fields.iter().map(Field::data_type)),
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
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    false
}
