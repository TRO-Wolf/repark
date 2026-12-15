use repark_error::Condition;
use repark_error::stack::{Depth, descend};
use repark_function_api::{
    Bound, Column, Conversion, Converted, Expect, Fill, Output, Refusal, RuleInput, quoted_type,
    unexpected_input, wrong_count,
};
use repark_types::{DataType, Field, Scalar};

use crate::rules::{first_type, keep};

fn as_nullable(data_type: &DataType) -> DataType {
    as_nullable_at(data_type, Depth::START)
}

fn as_nullable_at(data_type: &DataType, depth: Depth) -> DataType {
    let inner = |child: &DataType| descend(depth, |next| as_nullable_at(child, next));
    match data_type {
        DataType::Array { element, .. } => DataType::array(inner(element), true),
        DataType::Map { key, value, .. } => DataType::map(inner(key), inner(value), true),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    Field::new(field.name(), inner(field.data_type()), true).with_metadata_of(field)
                })
                .collect(),
        ),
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
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => data_type.clone(),
    }
}

fn inline_unexpected(input: &RuleInput<'_>, found: &DataType) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchUnexpectedInputType,
        vec![
            ("sqlExpr", Fill::Call),
            ("paramIndex", Fill::Text("first".to_string())),
            ("requiredType", Fill::Text("\"ARRAY<STRUCT>\"".to_string())),
            ("inputSql", Fill::Argument(0)),
            ("inputType", Fill::Text(quoted_type(&found.sql()))),
        ],
    )
    .with_conversions(keep(input))
}

fn inline_with(input: &RuleInput<'_>, outer: bool) -> Result<Bound, Refusal> {
    let found = first_type(input)?;
    let DataType::Array {
        element,
        contains_null,
    } = found
    else {
        return Err(inline_unexpected(input, found));
    };
    let DataType::Struct(fields) = element.as_ref() else {
        return Err(inline_unexpected(input, found));
    };
    if fields.is_empty() {
        return Err(crate::create::not_yet(
            "inline over an array of an empty struct",
        ));
    }
    let columns = fields
        .iter()
        .map(|field| {
            let (data_type, nullable) = if *contains_null {
                (as_nullable(field.data_type()), true)
            } else {
                (field.data_type().clone(), field.nullable() || outer)
            };
            Column {
                name: field.name().to_string(),
                data_type,
                nullable,
            }
        })
        .collect();
    Ok(Bound {
        conversions: keep(input),
        output: Output::Columns(columns),
    })
}

pub(crate) fn inline_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    inline_with(input, false)
}

pub(crate) fn inline_outer_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    inline_with(input, true)
}

fn non_foldable_n(input: &RuleInput<'_>) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchNonFoldableInput,
        vec![
            ("sqlExpr", Fill::Call),
            ("inputName", Fill::Text("`n`".to_string())),
            ("inputType", Fill::Text("\"INT\"".to_string())),
            ("inputExpr", Fill::Argument(0)),
        ],
    )
    .with_conversions(keep(input))
}

fn out_of_range_n(input: &RuleInput<'_>, found: i32) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchValueOutOfRange,
        vec![
            ("sqlExpr", Fill::Call),
            ("exprName", Fill::Text("`n`".to_string())),
            ("valueRange", Fill::Text(format!("(0, {}]", i32::MAX))),
            ("currentValue", Fill::Text(found.to_string())),
        ],
    )
    .with_conversions(keep(input))
}

fn stack_rows(input: &RuleInput<'_>) -> Result<usize, Refusal> {
    let Some(first) = input.arguments.first() else {
        return Err(wrong_count("> 1", 0));
    };
    if first.data_type != DataType::Integer {
        return Err(unexpected_input(
            0,
            &Expect::Exact(DataType::Integer),
            &first.data_type,
            keep(input),
        ));
    }
    if !first.foldable {
        return Err(non_foldable_n(input));
    }
    let rows = if let Some(Scalar::Integer(found)) = &first.value {
        *found
    } else if let Some(Scalar::Null(DataType::Integer)) = &first.value {
        0
    } else {
        return Err(crate::create::not_yet(
            "stack with a foldable row count that is not a literal",
        ));
    };
    if rows < 1 {
        return Err(out_of_range_n(input, rows));
    }
    usize::try_from(rows).map_err(|_| out_of_range_n(input, rows))
}

pub(crate) fn stack_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.len() <= 1 {
        return Err(wrong_count("> 1", input.arguments.len()));
    }
    let rows = stack_rows(input)?;
    let values = input.arguments.get(1..).unwrap_or_default();
    let width = values.len().div_ceil(rows);
    let mut column_types = Vec::with_capacity(width);
    for col in 0..width {
        let first_typed = values
            .iter()
            .skip(col)
            .step_by(width)
            .find(|argument| argument.data_type != DataType::Null)
            .map_or(DataType::Null, |argument| argument.data_type.clone());
        column_types.push(first_typed);
    }
    let mut conversions = Vec::with_capacity(input.arguments.len());
    conversions.push(Conversion::Keep);
    let mut resolved_types = Vec::with_capacity(values.len());
    let null_type = DataType::Null;
    for (index, argument) in values.iter().enumerate() {
        let col = index % width;
        let target = column_types.get(col).unwrap_or(&null_type);
        let untyped_null = matches!(&argument.value, Some(Scalar::Null(DataType::Null)));
        if untyped_null && *target != DataType::Null {
            conversions.push(Conversion::Cast(Converted::null_literal(target.clone())));
            resolved_types.push(target.clone());
        } else {
            conversions.push(Conversion::Keep);
            resolved_types.push(argument.data_type.clone());
        }
    }
    for (index, found) in resolved_types.iter().enumerate() {
        let col = index % width;
        if resolved_types.get(col) != Some(found) {
            return Err(crate::create::not_yet(
                "stack over columns whose types differ, refused with STACK_COLUMN_DIFF_TYPES, a condition repark-error lacks",
            ));
        }
    }
    let columns = (0..width)
        .map(|col| Column {
            name: format!("col{col}"),
            data_type: resolved_types.get(col).cloned().unwrap_or(DataType::Null),
            nullable: true,
        })
        .collect();
    Ok(Bound {
        conversions,
        output: Output::Columns(columns),
    })
}
