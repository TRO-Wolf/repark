use repark_error::Condition;
use repark_function_api::{
    Argument, Bound, Conversion, DataRule, Expect, Fill, Nullable, Output, Refusal, ResultType,
    RuleInput,
};
use repark_types::{DataType, Scalar};

use crate::build::each;

pub(crate) fn value(data_type: DataType, nullable: bool) -> Output {
    Output::Value {
        data_type,
        nullable,
    }
}

pub(crate) fn internal(message: &str) -> Refusal {
    Refusal::new(
        Condition::InternalError,
        vec![("message", Fill::Text(message.to_string()))],
    )
}

pub(crate) fn integral_value(argument: &Argument) -> Option<i64> {
    match argument.value.as_ref()? {
        Scalar::Byte(value) => Some(i64::from(*value)),
        Scalar::Short(value) => Some(i64::from(*value)),
        Scalar::Integer(value) => Some(i64::from(*value)),
        Scalar::Long(value) => Some(*value),
        Scalar::Null(_)
        | Scalar::Boolean(_)
        | Scalar::Float(_)
        | Scalar::Double(_)
        | Scalar::Decimal(_)
        | Scalar::String(..)
        | Scalar::Char(_)
        | Scalar::Binary(_)
        | Scalar::Date(_)
        | Scalar::Timestamp(_)
        | Scalar::TimestampNtz(_)
        | Scalar::Time(_)
        | Scalar::CalendarInterval(_)
        | Scalar::YearMonthInterval(_)
        | Scalar::DayTimeInterval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Struct(_) => None,
    }
}

pub(crate) fn non_foldable(name: &str, input_type: &str, at: usize) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchNonFoldableInput,
        vec![
            ("inputName", Fill::Text(format!("`{name}`"))),
            ("inputType", Fill::Text(format!("\"{input_type}\""))),
            ("inputExpr", Fill::Argument(at)),
            ("sqlExpr", Fill::Call),
        ],
    )
}

pub(crate) fn rounded(data_type: &DataType, scale: i64) -> Result<DataType, Refusal> {
    let DataType::Decimal(decimal) = data_type else {
        return Ok(data_type.clone());
    };
    let (p, s) = (i64::from(decimal.precision()), i64::from(decimal.scale()));
    let integral = p - s + 1;
    let (precision, new_scale) = if scale < 0 {
        (integral.max(1 - scale), 0)
    } else {
        let new_scale = s.min(scale);
        (integral + new_scale, new_scale)
    };
    let precision = u32::try_from(precision.clamp(1, 38)).unwrap_or(38);
    let new_scale = u32::try_from(new_scale.clamp(0, 38)).unwrap_or(0);
    DataType::decimal(precision, new_scale.min(precision))
        .map_err(|_| internal("a rounded decimal left the decimal range"))
}

fn completed(refusal: Refusal, name: &str, count: usize) -> Refusal {
    if count != 1 {
        return refusal;
    }
    let mut refusal = refusal;
    for (_, fill) in &mut refusal.parameters {
        if matches!(fill, Fill::Call) {
            *fill = Fill::Text(format!("\"{name}(\u{1}0\u{1}, 0)\""));
        }
    }
    refusal
}

pub(crate) fn round_like(input: &RuleInput<'_>, name: &str) -> Result<Bound, Refusal> {
    let expected = [Expect::Numeric, Expect::Exact(DataType::Integer)];
    let count = input.arguments.len().min(expected.len());
    let rule = DataRule {
        arguments: each(expected.get(..count).unwrap_or_default().to_vec()),
        result: ResultType::Argument(0),
        nullable: Nullable::Always,
    };
    let mut bound = rule
        .resolve(input)
        .map_err(|refusal| completed(refusal, name, input.arguments.len()))?;
    let scale = match input.arguments.get(1) {
        None => 0,
        Some(argument) if argument.foldable => integral_value(argument).unwrap_or(0),
        Some(_) => {
            return Err(non_foldable("scale", "INT", 1).with_conversions(bound.conversions));
        }
    };
    if let Output::Value { data_type, .. } = &mut bound.output {
        *data_type = rounded(data_type, scale)?;
    }
    Ok(bound)
}

pub(crate) fn round_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    round_like(input, "round")
}

pub(crate) fn bround_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    round_like(input, "bround")
}

fn floored(input: &RuleInput<'_>, node: &str) -> Result<Bound, Refusal> {
    if let Some(scale) = input.arguments.get(1) {
        let literal = scale.foldable
            && scale.data_type == DataType::Integer
            && !matches!(scale.value, Some(Scalar::Null(_)));
        if !literal {
            return Err(Refusal::new(
                Condition::NonFoldableArgument,
                vec![
                    ("funcName", Fill::Function),
                    ("paramName", Fill::Text("`scale`".to_string())),
                    ("paramType", Fill::Text("\"INT\"".to_string())),
                ],
            ));
        }
        let rule = DataRule {
            arguments: each(vec![Expect::Decimal, Expect::Exact(DataType::Integer)]),
            result: ResultType::Argument(0),
            nullable: Nullable::Always,
        };
        let mut bound = rule.resolve(input).map_err(|mut refusal| {
            for (_, fill) in &mut refusal.parameters {
                if matches!(fill, Fill::Call) {
                    *fill = Fill::Text(format!("\"{node}(\u{1}0\u{1}, \u{1}1\u{1})\""));
                }
            }
            refusal
        })?;
        let value = integral_value(scale).unwrap_or(0);
        if let Output::Value { data_type, .. } = &mut bound.output {
            *data_type = rounded(data_type, value)?;
        }
        return Ok(bound);
    }
    let rule = DataRule {
        arguments: each(vec![Expect::OneOf(vec![
            Expect::Exact(DataType::Double),
            Expect::Decimal,
            Expect::Exact(DataType::Long),
        ])]),
        result: ResultType::ByType {
            argument: 0,
            cases: vec![
                (Expect::Decimal, ResultType::Argument(0)),
                (Expect::Any, ResultType::Fixed(DataType::Long)),
            ],
        },
        nullable: Nullable::Always,
    };
    let mut bound = rule.resolve(input)?;
    if let Output::Value { data_type, .. } = &mut bound.output
        && let DataType::Decimal(decimal) = data_type
        && decimal.scale() > 0
    {
        let precision = u32::from(decimal.precision()) - u32::from(decimal.scale()) + 1;
        *data_type = DataType::decimal(precision.min(38), 0)
            .map_err(|_| internal("a decimal left the decimal range"))?;
    }
    Ok(bound)
}

pub(crate) fn hex_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    DataRule {
        arguments: each(vec![Expect::OneOf(vec![
            Expect::Exact(DataType::Long),
            Expect::Exact(DataType::Binary),
            Expect::String,
        ])]),
        result: ResultType::ByType {
            argument: 0,
            cases: vec![
                (Expect::String, ResultType::Argument(0)),
                (Expect::Any, ResultType::Fixed(DataType::string())),
            ],
        },
        nullable: Nullable::Arguments,
    }
    .resolve(input)
}

pub(crate) fn log_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let count = input.arguments.len().min(2);
    DataRule {
        arguments: each(vec![Expect::Exact(DataType::Double); count]),
        result: ResultType::Fixed(DataType::Double),
        nullable: Nullable::Always,
    }
    .resolve(input)
    .map_err(|mut refusal| {
        if count == 1 {
            for (key, fill) in &mut refusal.parameters {
                if *key == "paramIndex" {
                    *fill = Fill::Text("second".to_string());
                } else if matches!(fill, Fill::Call) {
                    *fill = Fill::Text("\"LOG(E(), \u{1}0\u{1})\"".to_string());
                }
            }
        }
        refusal
    })
}

pub(crate) fn floor_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    floored(input, "floor")
}

pub(crate) fn ceil_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    floored(input, "ceil")
}

pub(crate) fn width_bucket_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let bucketed = Expect::OneOf(vec![
        Expect::Exact(DataType::Double),
        Expect::YearMonthInterval,
        Expect::DayTimeInterval,
    ]);
    let bound = DataRule {
        arguments: each(vec![
            bucketed.clone(),
            bucketed.clone(),
            bucketed,
            Expect::Exact(DataType::Long),
        ]),
        result: ResultType::Fixed(DataType::Long),
        nullable: Nullable::Always,
    }
    .resolve(input)?;
    let types: Vec<DataType> = input
        .arguments
        .iter()
        .zip(&bound.conversions)
        .take(3)
        .map(|(argument, conversion)| match conversion {
            Conversion::Cast(converted) => converted.data_type.clone(),
            Conversion::Keep => argument.data_type.clone(),
        })
        .collect();
    let class = |t: &DataType| match t {
        DataType::YearMonthInterval(_) => 1,
        DataType::DayTimeInterval(_) => 2,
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
        | DataType::CalendarInterval
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => 0,
    };
    let first = types.first().map_or(0, class);
    if types.iter().any(|t| class(t) != first) {
        return Err(
            crate::common::diff(&types, false, Fill::Call).with_conversions(bound.conversions)
        );
    }
    Ok(bound)
}
