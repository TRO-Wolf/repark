use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, DataRule, Expect, Fill, Nullable, Output, Refusal, ResultType, RuleInput,
};
use repark_types::{DataType, Scalar};

use crate::build::each;
use crate::rules::not_yet;

pub(crate) const SLOT: char = '\u{1}';
const ACCURACY: &str = "10000";

pub(crate) enum Read<T> {
    Null,
    Value(T),
    Unread,
}

pub(crate) fn sql_text(name: &str, count: usize, defaults: &[&str]) -> Fill {
    Fill::Text(format!("\"{}\"", call_sql(name, count, defaults)))
}

fn call_sql(name: &str, count: usize, defaults: &[&str]) -> String {
    let mut parts: Vec<String> = (0..count).map(|at| format!("{SLOT}{at}{SLOT}")).collect();
    let missing = (defaults.len() + 2)
        .saturating_sub(count)
        .min(defaults.len());
    parts.extend(
        defaults
            .iter()
            .skip(defaults.len() - missing)
            .map(|default| (*default).to_string()),
    );
    format!("{name}({})", parts.join(", "))
}

pub(crate) fn shown(mut refusal: Refusal, text: &Fill) -> Refusal {
    for (_, fill) in &mut refusal.parameters {
        if matches!(fill, Fill::Call) {
            *fill = text.clone();
        }
    }
    refusal
}

pub(crate) fn out_of_range(name: &str, range: &str, value: String) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchValueOutOfRange,
        vec![
            ("exprName", Fill::Text(name.to_string())),
            ("valueRange", Fill::Text(range.to_string())),
            ("currentValue", Fill::Text(value)),
            ("sqlExpr", Fill::Call),
        ],
    )
}

pub(crate) fn unexpected_null(name: &str) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchUnexpectedNull,
        vec![
            ("exprName", Fill::Text(name.to_string())),
            ("sqlExpr", Fill::Call),
        ],
    )
}

fn integral(scalar: Option<&Scalar>) -> Read<i64> {
    match scalar {
        Some(Scalar::Null(_)) => Read::Null,
        Some(Scalar::Byte(value)) => Read::Value(i64::from(*value)),
        Some(Scalar::Short(value)) => Read::Value(i64::from(*value)),
        Some(Scalar::Integer(value)) => Read::Value(i64::from(*value)),
        Some(Scalar::Long(value)) => Read::Value(*value),
        Some(_) | None => Read::Unread,
    }
}

fn narrow(read: Read<i64>) -> Read<i64> {
    match read {
        Read::Value(value) if i32::try_from(value).is_err() => Read::Unread,
        other @ (Read::Null | Read::Value(_) | Read::Unread) => other,
    }
}

fn fraction(scalar: &Scalar) -> Option<f64> {
    let value = match scalar {
        Scalar::Double(value) => *value,
        Scalar::Float(value) => f64::from(*value),
        Scalar::Decimal(value) => {
            let scale = i32::from(value.data_type().scale());
            let unscaled = i64::try_from(value.unscaled()).ok()?;
            #[expect(clippy::cast_precision_loss, reason = "a percentage literal is short")]
            let whole = unscaled as f64;
            whole / 10f64.powi(scale)
        }
        Scalar::String(text, _) => {
            let trimmed = text.trim_matches(|character: char| character <= ' ');
            let digits = trimmed.strip_prefix(['-', '+']).unwrap_or(trimmed);
            let (whole, part) = digits.split_once('.').unwrap_or((digits, "0"));
            let plain = [whole, part].iter().all(|run| {
                !run.is_empty() && run.chars().all(|character| character.is_ascii_digit())
            });
            if !plain {
                return None;
            }
            trimmed.parse::<f64>().ok()?
        }
        Scalar::Byte(_) | Scalar::Short(_) | Scalar::Integer(_) | Scalar::Long(_) => {
            let Read::Value(value) = integral(Some(scalar)) else {
                return None;
            };
            #[expect(clippy::cast_precision_loss, reason = "a percentage literal is short")]
            let whole = value as f64;
            whole
        }
        Scalar::Null(_)
        | Scalar::Boolean(_)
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
        | Scalar::Struct(_) => return None,
    };
    let plain = value == 0.0 || (1e-3..1e7).contains(&value.abs());
    plain.then_some(value)
}

pub(crate) fn fractions(scalar: Option<&Scalar>) -> Read<Vec<f64>> {
    match scalar {
        Some(Scalar::Null(_)) => Read::Null,
        Some(Scalar::Array(array)) => {
            let mut values = Vec::new();
            for element in array.elements() {
                if element.is_null() {
                    values.push(0.0);
                    continue;
                }
                match fraction(element) {
                    Some(value) => values.push(value),
                    None => return Read::Unread,
                }
            }
            Read::Value(values)
        }
        Some(single) => fraction(single).map_or(Read::Unread, |value| Read::Value(vec![value])),
        None => Read::Unread,
    }
}

pub(crate) fn converted(bound: &Bound, input: &RuleInput<'_>, at: usize) -> DataType {
    match bound.conversions.get(at) {
        Some(Conversion::Cast(cast)) => cast.data_type.clone(),
        Some(Conversion::Keep) | None => input
            .arguments
            .get(at)
            .map_or(DataType::Null, |argument| argument.data_type.clone()),
    }
}

fn measured() -> Expect {
    Expect::OneOf(vec![
        Expect::Numeric,
        Expect::Exact(DataType::Date),
        Expect::Exact(DataType::Timestamp),
        Expect::Exact(DataType::TimestampNtz),
        Expect::YearMonthInterval,
        Expect::DayTimeInterval,
    ])
}

fn checked(input: &RuleInput<'_>, expected: Vec<Expect>, text: &Fill) -> Result<Bound, Refusal> {
    let count = input.arguments.len();
    DataRule {
        arguments: each(expected.into_iter().take(count).collect()),
        result: ResultType::Argument(0),
        nullable: Nullable::Always,
    }
    .resolve(input)
    .map_err(|refusal| shown(refusal, text))
}

pub(crate) fn java_double(value: f64) -> String {
    let text = format!("{value:?}");
    if text.contains('.') {
        format!("{text}D")
    } else {
        format!("{text}.0D")
    }
}

pub(crate) fn percentile_approx_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let count = input.arguments.len();
    let text = sql_text("percentile_approx", count, &[ACCURACY]);
    let expected = vec![
        measured(),
        Expect::OneOf(vec![
            Expect::Exact(DataType::Double),
            Expect::Exact(DataType::array(DataType::Double, false)),
        ]),
        Expect::Integral,
    ];
    let bound = checked(input, expected, &text)?;
    let (Some(percentage), accuracy) = (input.arguments.get(1), input.arguments.get(2)) else {
        return Err(not_yet("percentile_approx without a percentage"));
    };
    if !percentage.foldable || accuracy.is_some_and(|accuracy| !accuracy.foldable) {
        return Err(not_yet(
            "a percentage or accuracy that is no literal, whose foldability the call does not carry",
        ));
    }
    let accuracy = match accuracy {
        None => Read::Value(10_000),
        Some(accuracy) => integral(accuracy.value.as_ref()),
    };
    match accuracy {
        Read::Unread => return Err(not_yet("an accuracy literal of another type")),
        Read::Null => return Err(shown(unexpected_null("accuracy"), &text)),
        Read::Value(value) if value <= 0 || value > i64::from(i32::MAX) => {
            let refusal = out_of_range("accuracy", "(0, 2147483647]", format!("{value}L"));
            return Err(shown(refusal, &text));
        }
        Read::Value(_) => {}
    }
    let values = match fractions(percentage.value.as_ref()) {
        Read::Unread => return Err(not_yet("a percentage literal of another type")),
        Read::Null => return Err(shown(unexpected_null("percentage"), &text)),
        Read::Value(values) => values,
    };
    if values.iter().any(|value| !(0.0..=1.0).contains(value)) {
        let shown_values: Vec<String> = values.iter().map(|value| java_double(*value)).collect();
        let refusal = out_of_range("percentage", "[0.0, 1.0]", shown_values.join(","));
        return Err(shown(refusal, &text));
    }
    let measured = converted(&bound, input, 0);
    let data_type = match converted(&bound, input, 1) {
        DataType::Array { .. } => DataType::array(measured, false),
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
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => measured,
    };
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type,
            nullable: true,
        },
    })
}

pub(crate) fn histogram_numeric_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let count = input.arguments.len();
    let text = sql_text("histogram_numeric", count, &[]);
    let expected = vec![measured(), Expect::Exact(DataType::Integer)];
    let bound = checked(input, expected, &text)?;
    let Some(bins) = input.arguments.get(1) else {
        return Err(not_yet("histogram_numeric without a bin count"));
    };
    if !bins.foldable {
        return Err(not_yet(
            "a bin count that is no literal, whose foldability the call does not carry",
        ));
    }
    match narrow(integral(bins.value.as_ref())) {
        Read::Unread => return Err(not_yet("a bin count literal of another type")),
        Read::Null => return Err(shown(unexpected_null("nb"), &text)),
        Read::Value(value) if value < 2 => {
            let refusal = out_of_range("nb", "[2, 2147483647]", value.to_string());
            return Err(shown(refusal, &text));
        }
        Read::Value(_) => {}
    }
    let measured = converted(&bound, input, 0);
    let fields = vec![
        repark_types::Field::new("x", measured, true),
        repark_types::Field::new("y", DataType::Double, true),
    ];
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type: DataType::array(DataType::Struct(fields), true),
            nullable: true,
        },
    })
}

pub(crate) fn nth_value_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let count = input.arguments.len();
    let ignore_nulls = input
        .arguments
        .get(2)
        .is_some_and(|flag| flag.value == Some(Scalar::Boolean(true)));
    let suffix = if ignore_nulls { " ignore nulls" } else { "" };
    let text = Fill::Text(format!(
        "\"{}{suffix}\"",
        call_sql("nth_value", count.min(2), &[])
    ));
    if let Some(flag) = input.arguments.get(2)
        && !matches!(flag.value, Some(Scalar::Boolean(_)))
    {
        return Err(Refusal::new(
            Condition::InvalidParameterValueBoolean,
            vec![
                ("functionName", Fill::Text("`nth_value`".to_string())),
                ("invalidValue", Fill::Argument(2)),
                ("parameter", Fill::Text("`ignoreNulls`".to_string())),
            ],
        ));
    }
    let expected = vec![
        Expect::Any,
        Expect::Exact(DataType::Integer),
        Expect::Exact(DataType::Boolean),
    ];
    let bound = checked(input, expected, &text)?;
    let Some(offset) = input.arguments.get(1) else {
        return Err(not_yet("nth_value without an offset"));
    };
    if !offset.foldable {
        return Err(not_yet(
            "an offset that is no literal, whose foldability the call does not carry",
        ));
    }
    let read = match narrow(integral(offset.value.as_ref())) {
        Read::Null => Read::Value(0),
        other @ (Read::Value(_) | Read::Unread) => other,
    };
    match read {
        Read::Unread | Read::Null => return Err(not_yet("an offset literal of another type")),
        Read::Value(value) if value <= 0 => {
            let refusal = out_of_range("offset", "(0, 9223372036854775807]", format!("{value}L"));
            return Err(shown(refusal, &text));
        }
        Read::Value(_) => {}
    }
    let data_type = converted(&bound, input, 0);
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type,
            nullable: true,
        },
    })
}
