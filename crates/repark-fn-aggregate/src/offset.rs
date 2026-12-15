use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, Expect, Fill, Output, Refusal, RuleInput, Site, unexpected_input,
};
use repark_types::{DataType, Scalar};

const SLOT: char = '\u{1}';

fn call_text(name: &str, count: usize) -> Fill {
    let mut parts: Vec<String> = (0..count.min(3))
        .map(|at| format!("{SLOT}{at}{SLOT}"))
        .collect();
    if parts.len() < 2 {
        parts.push("1".to_string());
    }
    if parts.len() < 3 {
        parts.push("NULL".to_string());
    }
    Fill::Text(format!("\"{name}({})\"", parts.join(", ")))
}

fn frame(name: &str) -> Refusal {
    Refusal::new(
        Condition::LegacyErrorTemp1035,
        vec![("prettyName", Fill::Text(name.to_string()))],
    )
}

fn mismatch(input: &RuleInput<'_>, at: usize, expect: &Expect, name: &str) -> Refusal {
    let found = input
        .arguments
        .get(at)
        .map_or(DataType::Null, |a| a.data_type.clone());
    let mut refusal = unexpected_input(
        at,
        expect,
        &found,
        vec![Conversion::Keep; input.arguments.len()],
    );
    for (_, fill) in &mut refusal.parameters {
        if matches!(fill, Fill::Call) {
            *fill = call_text(name, input.arguments.len());
        }
    }
    refusal
}

fn checked_offset(input: &RuleInput<'_>, lag: bool, name: &str) -> Result<Conversion, Refusal> {
    let Some(offset) = input.arguments.get(1) else {
        return Ok(Conversion::Keep);
    };
    if lag
        && offset.foldable
        && offset.value.is_none()
        && matches!(offset.data_type, DataType::String(_))
    {
        return Err(crate::rules::not_yet(
            "a string offset that is foldable but not a literal",
        ));
    }
    if lag && offset.foldable && matches!(offset.value, Some(Scalar::String(..))) {
        return Err(Refusal::new(
            Condition::FailedFunctionCall,
            vec![("funcName", Fill::Text(format!("`{name}`")))],
        ));
    }
    let wanted = Expect::Exact(DataType::Integer);
    match offset.data_type {
        DataType::Integer if offset.foldable => Ok(Conversion::Keep),
        DataType::Integer => {
            let shown = if lag {
                format!("\"(- {SLOT}1{SLOT})\"")
            } else {
                format!("\"{SLOT}1{SLOT}\"")
            };
            Err(Refusal::new(
                Condition::DatatypeMismatchNonFoldableInput,
                vec![
                    ("inputName", Fill::Text("`offset`".to_string())),
                    ("inputType", Fill::Text("\"INT\"".to_string())),
                    ("inputExpr", Fill::Text(shown)),
                    ("sqlExpr", call_text(name, input.arguments.len())),
                ],
            ))
        }
        DataType::Null | DataType::Byte | DataType::Short => Err(frame(name)),
        DataType::Boolean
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
        | DataType::Geography(_) => {
            let castable = input
                .coercion
                .implicit(&offset.data_type, &wanted, Site::Implicit, input.mode)
                .is_some();
            if castable {
                Err(frame(name))
            } else {
                Err(mismatch(input, 1, &wanted, name))
            }
        }
    }
}

pub(crate) fn offset_rule(input: &RuleInput<'_>, lag: bool) -> Result<Bound, Refusal> {
    let name = if lag { "lag" } else { "lead" };
    if let Some(flag) = input.arguments.get(3)
        && !(flag.foldable && matches!(flag.value, Some(Scalar::Boolean(_))))
    {
        return Err(Refusal::new(
            Condition::InvalidParameterValueBoolean,
            vec![
                ("parameter", Fill::Text("`ignoreNulls`".to_string())),
                ("functionName", Fill::Text(format!("`{name}`"))),
                ("invalidValue", Fill::Argument(3)),
            ],
        ));
    }
    let Some(item) = input.arguments.first() else {
        return Ok(Bound {
            conversions: Vec::new(),
            output: Output::Value {
                data_type: DataType::Null,
                nullable: true,
            },
        });
    };
    let offset = checked_offset(input, lag, name)?;
    let mut conversions = vec![Conversion::Keep];
    if input.arguments.len() > 1 {
        conversions.push(offset);
    }
    let flag = input.arguments.get(3).map(|_| Conversion::Keep);
    let mut nullable = true;
    if let Some(default) = input.arguments.get(2) {
        let wanted = Expect::OneOf(vec![
            Expect::Exact(item.data_type.clone()),
            Expect::Exact(DataType::Null),
        ]);
        let conversion =
            if default.data_type == item.data_type || default.data_type == DataType::Null {
                Conversion::Keep
            } else {
                match input.coercion.implicit(
                    &default.data_type,
                    &Expect::Exact(item.data_type.clone()),
                    Site::Implicit,
                    input.mode,
                ) {
                    Some(converted) => Conversion::Cast(converted),
                    None => return Err(mismatch(input, 2, &wanted, name)),
                }
            };
        let default_nullable = default.nullable
            || matches!(&conversion, Conversion::Cast(converted) if converted.may_be_null);
        nullable = item.nullable || default_nullable;
        conversions.push(conversion);
    }
    conversions.extend(flag);
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: item.data_type.clone(),
            nullable,
        },
    })
}
