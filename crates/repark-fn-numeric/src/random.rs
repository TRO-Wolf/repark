use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, Converted, Expect, Fill, Refusal, RuleInput, quoted_type, unexpected_input,
};
use repark_types::DataType;

use crate::rules::value;

pub(crate) fn non_foldable(index: usize, name: &str, kind: &str) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchNonFoldableInput,
        vec![
            ("inputName", Fill::Text(format!("`{name}`"))),
            ("inputType", Fill::Text(kind.to_string())),
            ("inputExpr", Fill::Argument(index)),
            ("sqlExpr", Fill::Call),
        ],
    )
}

pub(crate) fn seeded(input: &RuleInput<'_>, index: usize) -> Result<Conversion, Refusal> {
    let Some(seed) = input.arguments.get(index) else {
        return Ok(Conversion::Keep);
    };
    match seed.data_type {
        DataType::Null => Ok(Conversion::Cast(Converted::null_literal(DataType::Integer))),
        DataType::Integer | DataType::Long if seed.foldable => Ok(Conversion::Keep),
        DataType::Integer | DataType::Long => Err(non_foldable(index, "seed", "integer")),
        DataType::Boolean
        | DataType::Byte
        | DataType::Short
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
        | DataType::Geography(_) => Err(unexpected_input(
            index,
            &Expect::OneOf(vec![
                Expect::Exact(DataType::Integer),
                Expect::Exact(DataType::Long),
            ]),
            &seed.data_type,
            vec![Conversion::Keep; input.arguments.len()],
        )),
    }
}

fn rank(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Byte => Some(1),
        DataType::Short => Some(2),
        DataType::Integer => Some(3),
        DataType::Long => Some(4),
        DataType::Null
        | DataType::Boolean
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

fn bounded(low: &DataType, high: &DataType) -> DataType {
    if let (Some(left), Some(right)) = (rank(low), rank(high)) {
        return if left >= right {
            low.clone()
        } else {
            high.clone()
        };
    }
    let either = |wanted: &DataType| low == wanted || high == wanted;
    if either(&DataType::Double) {
        DataType::Double
    } else if either(&DataType::Float) {
        DataType::Float
    } else if let DataType::Decimal(_) = low {
        low.clone()
    } else if let DataType::Decimal(_) = high {
        high.clone()
    } else {
        DataType::Double
    }
}

pub(crate) fn uniform_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let mut conversions = Vec::new();
    let mut bounds = Vec::new();
    for (index, name) in ["min", "max"].into_iter().enumerate() {
        let Some(argument) = input.arguments.get(index) else {
            return Err(crate::rules::internal("a minimum and a maximum"));
        };
        if argument.data_type == DataType::Null {
            conversions.push(Conversion::Cast(Converted::null_literal(DataType::Double)));
            bounds.push(DataType::Double);
            continue;
        }
        if !Expect::Numeric.accepts(&argument.data_type) {
            return Err(unexpected_input(
                index,
                &Expect::Numeric,
                &argument.data_type,
                vec![Conversion::Keep; input.arguments.len()],
            ));
        }
        if !argument.foldable {
            return Err(non_foldable(index, name, "integer or floating-point"));
        }
        conversions.push(Conversion::Keep);
        bounds.push(argument.data_type.clone());
    }
    if input.arguments.len() > 2 {
        conversions.push(seeded(input, 2)?);
    }
    let result = match bounds.as_slice() {
        [low, high] => bounded(low, high),
        _ => DataType::Double,
    };
    Ok(Bound {
        conversions,
        output: value(result, false),
    })
}

pub(crate) fn rand_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let mut conversions = Vec::new();
    if let Some(seed) = input.arguments.first() {
        match seed.data_type {
            DataType::Null => {
                conversions.push(Conversion::Cast(Converted::null_literal(DataType::Integer)));
            }
            DataType::Integer | DataType::Long if seed.foldable => {
                conversions.push(Conversion::Keep);
            }
            DataType::Integer | DataType::Long => {
                return Err(Refusal::new(
                    Condition::ReparkNotSupportedYet,
                    vec![
                        (
                            "construct",
                            Fill::Text("a seed that is not a literal, refused with SEED_EXPRESSION_IS_UNFOLDABLE, a condition repark-error lacks".to_string()),
                        ),
                        ("unit", Fill::Text("FN2".to_string())),
                    ],
                ));
            }
            DataType::Boolean
            | DataType::Byte
            | DataType::Short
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
                return Err(unexpected_input(
                    0,
                    &Expect::OneOf(vec![
                        Expect::Exact(DataType::Integer),
                        Expect::Exact(DataType::Long),
                    ]),
                    &seed.data_type,
                    vec![Conversion::Keep; input.arguments.len()],
                ));
            }
        }
    }
    Ok(Bound {
        conversions,
        output: value(DataType::Double, false),
    })
}

fn raised_message(input: &RuleInput<'_>, at: usize) -> Result<(), Refusal> {
    let Some(message) = input.arguments.get(at) else {
        return Ok(());
    };
    let legacy = input.mode.ansi() == Some(false);
    let refused = match message.data_type {
        DataType::Array { .. } | DataType::Map { .. } | DataType::Struct(_) => true,
        DataType::CalendarInterval => legacy,
        DataType::Variant if legacy => {
            return Err(Refusal::new(
                Condition::ReparkNotSupportedYet,
                vec![
                    (
                        "construct",
                        Fill::Text("a VARIANT error message under legacy mode, which Spark refuses as a cast".to_string()),
                    ),
                    ("unit", Fill::Text("FN2".to_string())),
                ],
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
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => false,
    };
    if !refused {
        return Ok(());
    }
    let slot = format!("\u{1}{at}\u{1}");
    let wrapped = DataType::map(DataType::string(), message.data_type.clone(), true);
    Err(Refusal::new(
        Condition::DatatypeMismatchUnexpectedInputType,
        vec![
            ("paramIndex", Fill::Text("second".to_string())),
            (
                "requiredType",
                Fill::Text("\"MAP<STRING, STRING>\"".to_string()),
            ),
            (
                "inputSql",
                Fill::Text(format!("\"map(errorMessage, {slot})\"")),
            ),
            ("inputType", Fill::Text(quoted_type(&wrapped.sql()))),
            (
                "sqlExpr",
                Fill::Text(format!(
                    "\"raise_error(USER_RAISED_EXCEPTION, map(errorMessage, {slot}))\""
                )),
            ),
        ],
    )
    .with_conversions(vec![Conversion::Keep; input.arguments.len()]))
}

pub(crate) fn assert_true_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let Some(condition) = input.arguments.first() else {
        return Err(crate::rules::internal("a condition"));
    };
    let first = match condition.data_type {
        DataType::Boolean => Conversion::Keep,
        DataType::Null if condition.value.is_some() => {
            Conversion::Cast(Converted::null_literal(DataType::Boolean))
        }
        DataType::Null => Conversion::Cast(Converted::new(DataType::Boolean, true)),
        DataType::Byte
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
        | DataType::Geography(_) => {
            let message = if input.arguments.len() > 1 {
                "\u{1}1\u{1}".to_string()
            } else {
                "'\u{1}0\u{1}' is not true!".to_string()
            };
            let mut refusal = unexpected_input(
                0,
                &Expect::Exact(DataType::Boolean),
                &condition.data_type,
                vec![Conversion::Keep; input.arguments.len()],
            );
            for (_, fill) in &mut refusal.parameters {
                if matches!(fill, Fill::Call) {
                    *fill = Fill::Text(format!(
                        "\"(IF(\u{1}0\u{1}, NULL, raise_error(USER_RAISED_EXCEPTION, map(errorMessage, {message}))))\""
                    ));
                }
            }
            return Err(refusal);
        }
    };
    raised_message(input, 1)?;
    let mut conversions = vec![first];
    if input.arguments.len() > 1 {
        conversions.push(Conversion::Keep);
    }
    Ok(Bound {
        conversions,
        output: value(DataType::Null, true),
    })
}
