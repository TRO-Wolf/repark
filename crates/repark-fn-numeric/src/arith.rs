use repark_error::Condition;
use repark_function_api::{
    Argument, Bound, CommonKind, Conversion, Converted, Fill, Refusal, RuleInput, quoted_type,
};
use repark_types::{DataType, DecimalType, MAX_DECIMAL_PRECISION};

use crate::rules::{internal, value};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    Pmod,
}

impl Op {
    fn symbol(self) -> &'static str {
        match self {
            Op::Add => "+",
            Op::Subtract => "-",
            Op::Multiply => "*",
            Op::Divide => "/",
            Op::Remainder | Op::Pmod => "%",
        }
    }

    fn call(self) -> Fill {
        match self {
            Op::Pmod => Fill::Call,
            Op::Add | Op::Subtract | Op::Multiply | Op::Divide | Op::Remainder => {
                Fill::Text(format!("\"(\u{1}0\u{1} {} \u{1}1\u{1})\"", self.symbol()))
            }
        }
    }
}

fn not_yet(construct: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(construct.to_string())),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

fn decimal_of(data_type: &DataType) -> Option<(u32, u32)> {
    match data_type {
        DataType::Decimal(decimal) => {
            Some((u32::from(decimal.precision()), u32::from(decimal.scale())))
        }
        DataType::Byte => Some((3, 0)),
        DataType::Short => Some((5, 0)),
        DataType::Integer => Some((10, 0)),
        DataType::Long => Some((20, 0)),
        DataType::Null
        | DataType::Boolean
        | DataType::Float
        | DataType::Double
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

fn sized(argument: &Argument) -> Option<(u32, u32)> {
    match argument
        .value
        .as_ref()
        .and_then(repark_types::Scalar::minimum_decimal)
    {
        Some(decimal) => Some((u32::from(decimal.precision()), u32::from(decimal.scale()))),
        None => decimal_of(&argument.data_type),
    }
}

fn wrong_type(op: Op, actual: &DataType) -> Refusal {
    let accepted = match op {
        Op::Add | Op::Subtract => {
            "(\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL\")"
        }
        Op::Multiply | Op::Remainder | Op::Pmod => "\"NUMERIC\"",
        Op::Divide => "(\"DOUBLE\" or \"DECIMAL\")",
    };
    Refusal::new(
        Condition::DatatypeMismatchBinaryOpWrongType,
        vec![
            ("actualDataType", Fill::Text(quoted_type(&actual.sql()))),
            ("inputType", Fill::Text(accepted.to_string())),
            ("sqlExpr", op.call()),
        ],
    )
    .with_conversions(vec![Conversion::Keep; 2])
}

fn bounded(precision: u32, scale: u32) -> Result<DataType, Refusal> {
    let most = u32::from(MAX_DECIMAL_PRECISION);
    let (precision, scale) = if precision <= most {
        (precision, scale)
    } else {
        let whole = precision.saturating_sub(scale);
        let least = scale.min(6);
        (most, most.saturating_sub(whole).max(least))
    };
    DecimalType::new(precision, scale)
        .map(DataType::Decimal)
        .map_err(|_| internal("a decimal type"))
}

fn decimal_result(op: Op, left: (u32, u32), right: (u32, u32)) -> Result<DataType, Refusal> {
    let ((p1, s1), (p2, s2)) = (left, right);
    let (precision, scale) = match op {
        Op::Add | Op::Subtract => {
            let scale = s1.max(s2);
            ((p1 - s1).max(p2 - s2) + scale + 1, scale)
        }
        Op::Multiply => (p1 + p2 + 1, s1 + s2),
        Op::Divide => {
            let scale = (s1 + p2 + 1).max(6);
            (p1 - s1 + s2 + scale, scale)
        }
        Op::Remainder | Op::Pmod => {
            let scale = s1.max(s2);
            ((p1 - s1).min(p2 - s2) + scale, scale)
        }
    };
    bounded(precision, scale)
}

fn temporal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
    )
}

fn operand(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::String(_)
    )
}

fn cast_to(input: &RuleInput<'_>, from: &DataType, target: &DataType) -> Conversion {
    if from.equals_ignore_case_and_nullability(target) {
        Conversion::Keep
    } else {
        let may_be_null = input.coercion.may_be_null(from, target, input.mode);
        Conversion::Cast(Converted::new(target.clone(), may_be_null))
    }
}

pub(crate) fn arithmetic(input: &RuleInput<'_>, op: Op) -> Result<Bound, Refusal> {
    let [left, right] = input.arguments else {
        return Err(internal("two operands"));
    };
    let (l, r) = (&left.data_type, &right.data_type);
    if temporal(l) || temporal(r) {
        return Err(not_yet(
            "try arithmetic over dates, times or intervals, which the dialect's operators type",
        ));
    }
    let diff = || {
        Refusal::new(
            Condition::DatatypeMismatchBinaryOpDiffTypes,
            vec![
                ("left", Fill::Text(quoted_type(&l.sql()))),
                ("right", Fill::Text(quoted_type(&r.sql()))),
                ("sqlExpr", op.call()),
            ],
        )
        .with_conversions(vec![Conversion::Keep; 2])
    };
    if !operand(l) || !operand(r) {
        return Err(diff());
    }
    let ansi = input.mode.ansi() != Some(false);
    if matches!(l, DataType::Null) || matches!(r, DataType::Null) {
        return with_null(input, op, ansi);
    }
    let strings = matches!(l, DataType::String(_)) || matches!(r, DataType::String(_));
    if ansi && strings && op == Op::Divide {
        return Err(not_yet(
            "a division whose string operand Spark converts twice, which one conversion cannot hold",
        ));
    }
    if ansi && matches!(l, DataType::String(_)) && l == r {
        return Err(wrong_type(op, l));
    }
    let decimals = matches!(l, DataType::Decimal(_)) || matches!(r, DataType::Decimal(_));
    if decimals && let (Some(a), Some(b)) = (sized(left), sized(right)) {
        let to_decimal =
            |from: &DataType, (precision, scale): (u32, u32)| -> Result<Conversion, Refusal> {
                if matches!(from, DataType::Decimal(_)) {
                    return Ok(Conversion::Keep);
                }
                let target = bounded(precision, scale)?;
                Ok(cast_to(input, from, &target))
            };
        return Ok(Bound {
            conversions: vec![to_decimal(l, a)?, to_decimal(r, b)?],
            output: value(decimal_result(op, a, b)?, true),
        });
    }
    let common = if !ansi && strings {
        DataType::Double
    } else {
        input
            .coercion
            .common(&[l.clone(), r.clone()], CommonKind::Arithmetic, input.mode)
            .ok_or_else(diff)?
    };
    if op == Op::Divide && !matches!(common, DataType::Decimal(_)) {
        return Ok(Bound {
            conversions: halves(input, l, r),
            output: value(DataType::Double, true),
        });
    }
    Ok(Bound {
        conversions: vec![cast_to(input, l, &common), cast_to(input, r, &common)],
        output: value(common, true),
    })
}

fn halves(input: &RuleInput<'_>, left: &DataType, right: &DataType) -> Vec<Conversion> {
    if matches!(left, DataType::Double) {
        return vec![Conversion::Keep, cast_to(input, right, &DataType::Double)];
    }
    let decimal = matches!(left, DataType::Decimal(_)) || matches!(right, DataType::Decimal(_));
    [left, right]
        .into_iter()
        .map(|from| {
            if decimal {
                return cast_to(input, from, &DataType::Double);
            }
            let may_be_null = input
                .coercion
                .may_be_null(from, &DataType::Double, input.mode);
            Conversion::Cast(Converted::new(DataType::Double, may_be_null))
        })
        .collect()
}

fn with_null(input: &RuleInput<'_>, op: Op, ansi: bool) -> Result<Bound, Refusal> {
    let [left, right] = input.arguments else {
        return Err(internal("two operands"));
    };
    let (other, at) = if matches!(left.data_type, DataType::Null) {
        (&right.data_type, 1)
    } else {
        (&left.data_type, 0)
    };
    if matches!(other, DataType::String(_)) && ansi {
        return Err(wrong_type(op, other));
    }
    if op == Op::Divide && !(at == 0 && matches!(other, DataType::Decimal(_))) {
        return Ok(Bound {
            conversions: halves(input, &left.data_type, &right.data_type),
            output: value(DataType::Double, true),
        });
    }
    if matches!(other, DataType::Null) {
        let literal = Conversion::Cast(Converted::null_literal(DataType::Double));
        return Ok(Bound {
            conversions: vec![literal.clone(), literal],
            output: value(DataType::Double, true),
        });
    }
    if matches!(other, DataType::String(_)) {
        let double = DataType::Double;
        return Ok(Bound {
            conversions: vec![
                cast_to(input, &left.data_type, &double),
                cast_to(input, &right.data_type, &double),
            ],
            output: value(double, true),
        });
    }
    let target = other.clone();
    let result = match decimal_of(&target).filter(|_| matches!(target, DataType::Decimal(_))) {
        Some(shape) => decimal_result(op, shape, shape)?,
        None => target.clone(),
    };
    let mut conversions = vec![Conversion::Keep; 2];
    if let Some(slot) = conversions.get_mut(1 - at) {
        *slot = Conversion::Cast(Converted::new(target.clone(), false));
    }
    if let Some(slot) = conversions.get_mut(at) {
        *slot = cast_to(input, other, &target);
    }
    Ok(Bound {
        conversions,
        output: value(result, true),
    })
}

pub(crate) fn try_add_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    arithmetic(input, Op::Add)
}

pub(crate) fn try_subtract_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    arithmetic(input, Op::Subtract)
}

pub(crate) fn try_multiply_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    arithmetic(input, Op::Multiply)
}

pub(crate) fn try_divide_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    arithmetic(input, Op::Divide)
}

pub(crate) fn try_mod_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    arithmetic(input, Op::Remainder)
}

pub(crate) fn pmod_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    arithmetic(input, Op::Pmod)
}

pub(crate) fn mod_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    arithmetic(input, Op::Pmod)
}
