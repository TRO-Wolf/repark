use repark_error::Condition;
use repark_function_api::{
    Bound, CommonKind, Conversion, Converted, Fill, Refusal, RuleInput, quoted_type,
};
use repark_types::DataType;

use crate::rules::value;

pub(crate) const SLOT: char = '\u{1}';

pub(crate) fn types(input: &RuleInput<'_>) -> Vec<DataType> {
    input
        .arguments
        .iter()
        .map(|argument| argument.data_type.clone())
        .collect()
}

pub(crate) fn fit(input: &RuleInput<'_>, from: &DataType, to: &DataType) -> Conversion {
    if from.equals_ignore_case_and_nullability(to) {
        Conversion::Keep
    } else {
        Conversion::Cast(Converted::new(
            to.clone(),
            input.coercion.may_be_null(from, to, input.mode),
        ))
    }
}

pub(crate) fn listed(types: &[DataType], brackets: bool) -> String {
    let quoted: Vec<String> = types.iter().map(|t| quoted_type(&t.sql())).collect();
    if brackets {
        format!("[{}]", quoted.join(", "))
    } else {
        format!("({})", quoted.join(" or "))
    }
}

pub(crate) fn diff(types: &[DataType], brackets: bool, call: Fill) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchDataDiffTypes,
        vec![
            ("functionName", Fill::Function),
            ("dataType", Fill::Text(listed(types, brackets))),
            ("sqlExpr", call),
        ],
    )
}

pub(crate) fn nullable_after(input: &RuleInput<'_>, conversions: &[Conversion], at: usize) -> bool {
    let nullable = input.arguments.get(at).is_some_and(|a| a.nullable);
    match conversions.get(at) {
        Some(Conversion::Cast(converted)) => nullable || converted.may_be_null,
        Some(Conversion::Keep) | None => nullable,
    }
}

pub(crate) fn merged(
    input: &RuleInput<'_>,
    all: &[DataType],
    kind: CommonKind,
) -> Option<(DataType, Vec<Conversion>)> {
    let first = all.first().cloned().unwrap_or(DataType::Null);
    if all
        .iter()
        .all(|t| t.equals_ignore_case_and_nullability(&first))
    {
        let common = input
            .coercion
            .common(all, kind, input.mode)
            .unwrap_or(first);
        return Some((common, vec![Conversion::Keep; all.len()]));
    }
    let common = input.coercion.common(all, kind, input.mode)?;
    let conversions = all.iter().map(|from| fit(input, from, &common)).collect();
    Some((common, conversions))
}

pub(crate) fn coalesce_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let all = types(input);
    let (common, conversions) =
        merged(input, &all, CommonKind::Wider).ok_or_else(|| diff(&all, false, Fill::Call))?;
    let nullable = (0..conversions.len()).all(|at| nullable_after(input, &conversions, at));
    Ok(Bound {
        conversions,
        output: value(common, nullable),
    })
}

pub(crate) fn orderable(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::Map { .. } | DataType::Variant | DataType::CalendarInterval => return false,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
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
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    true
}

fn extreme(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let all = types(input);
    let (common, conversions) = merged(input, &all, CommonKind::WiderWithoutStringPromotion)
        .ok_or_else(|| diff(&all, true, Fill::Call))?;
    if !orderable(&common) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchInvalidOrderingType,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text(quoted_type(&common.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    let nullable = (0..conversions.len()).all(|at| nullable_after(input, &conversions, at));
    Ok(Bound {
        conversions,
        output: value(common, nullable),
    })
}

pub(crate) fn greatest_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    extreme(input)
}

pub(crate) fn least_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    extreme(input)
}

pub(crate) fn if_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let all = types(input);
    let [condition, left, right] = all.as_slice() else {
        return Err(diff(&all, true, Fill::Call));
    };
    let mut conversions = vec![Conversion::Keep; 3];
    let call = || {
        Fill::Text(format!(
            "\"(IF({SLOT}0{SLOT}, {SLOT}1{SLOT}, {SLOT}2{SLOT}))\""
        ))
    };
    let predicate = |conversions: Vec<Conversion>| {
        Refusal::new(
            Condition::DatatypeMismatchUnexpectedInputType,
            vec![
                ("sqlExpr", call()),
                ("paramIndex", Fill::Text("first".to_string())),
                ("requiredType", Fill::Text("\"BOOLEAN\"".to_string())),
                ("inputSql", Fill::Argument(0)),
                ("inputType", Fill::Text(quoted_type(&condition.sql()))),
            ],
        )
        .with_conversions(conversions)
    };
    let pair = [left.clone(), right.clone()];
    let merged_pair = if left.equals_ignore_case_and_nullability(right) {
        Some(
            input
                .coercion
                .common(&pair, CommonKind::Wider, input.mode)
                .unwrap_or_else(|| left.clone()),
        )
    } else {
        input.coercion.common(&pair, CommonKind::Wider, input.mode)
    };
    match condition {
        DataType::Boolean => {}
        DataType::Null if merged_pair.is_some() => {
            let literal = input.arguments.first().is_some_and(|a| a.value.is_some());
            conversions[0] = Conversion::Cast(if literal {
                Converted::null_literal(DataType::Boolean)
            } else {
                Converted::new(DataType::Boolean, true)
            });
        }
        DataType::Null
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
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => return Err(predicate(vec![Conversion::Keep; 3])),
    }
    let common = if left.equals_ignore_case_and_nullability(right) {
        merged_pair.unwrap_or_else(|| left.clone())
    } else {
        let Some(common) = merged_pair else {
            return Err(diff(&pair, true, call()));
        };
        conversions[1] = fit(input, left, &common);
        conversions[2] = fit(input, right, &common);
        common
    };
    let nullable = nullable_after(input, &conversions, 1) || nullable_after(input, &conversions, 2);
    Ok(Bound {
        conversions,
        output: value(common, nullable),
    })
}

fn named_as(refusal: Refusal, name: &str, count: usize) -> Refusal {
    let mut refusal = refusal;
    let slots: Vec<String> = (0..count).map(|at| format!("{SLOT}{at}{SLOT}")).collect();
    for (_, fill) in &mut refusal.parameters {
        if matches!(fill, Fill::Function) {
            *fill = Fill::Text(format!("`{name}`"));
        } else if matches!(fill, Fill::Call) {
            *fill = Fill::Text(format!("\"{name}({})\"", slots.join(", ")));
        }
    }
    refusal
}

pub(crate) fn nvl_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    coalesce_rule(input).map_err(|refusal| named_as(refusal, "coalesce", input.arguments.len()))
}

pub(crate) fn nvl2_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [_, first, second] = input.arguments else {
        return Err(crate::rules::internal("three arguments"));
    };
    let pair = [first.data_type.clone(), second.data_type.clone()];
    let Some((common, conversions)) = merged(input, &pair, CommonKind::Wider) else {
        return Err(Refusal::new(
            Condition::DatatypeMismatchDataDiffTypes,
            vec![
                ("functionName", Fill::Text("`if`".to_string())),
                ("dataType", Fill::Text(listed(&pair, true))),
                (
                    "sqlExpr",
                    Fill::Text(format!(
                        "\"(IF(({SLOT}0{SLOT} IS NOT NULL), {SLOT}1{SLOT}, {SLOT}2{SLOT}))\""
                    )),
                ),
            ],
        )
        .with_conversions(vec![Conversion::Keep; 3]));
    };
    let mut all = vec![Conversion::Keep];
    all.extend(conversions);
    let nullable = nullable_after(input, &all, 1) || nullable_after(input, &all, 2);
    Ok(Bound {
        conversions: all,
        output: value(common, nullable),
    })
}

pub(crate) fn zeroifnull_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [argument] = input.arguments else {
        return Err(crate::rules::internal("one argument"));
    };
    let pair = [argument.data_type.clone(), DataType::Integer];
    let Some((common, conversions)) = merged(input, &pair, CommonKind::Wider) else {
        return Err(Refusal::new(
            Condition::DatatypeMismatchDataDiffTypes,
            vec![
                ("functionName", Fill::Text("`coalesce`".to_string())),
                ("dataType", Fill::Text(listed(&pair, false))),
                (
                    "sqlExpr",
                    Fill::Text(format!("\"coalesce({SLOT}0{SLOT}, 0)\"")),
                ),
            ],
        )
        .with_conversions(vec![Conversion::Keep]));
    };
    Ok(Bound {
        conversions: conversions.into_iter().take(1).collect(),
        output: value(common, false),
    })
}
