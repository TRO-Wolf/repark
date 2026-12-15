use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, Converted, DataRule, Expect, Fill, Linear, Nullable, Output, Refusal,
    ResultType, RuleInput, quoted_type,
};
use repark_types::{DataType, DayTimeField, Scalar, YearMonthField};

use crate::build::each;

fn value(data_type: DataType, nullable: bool) -> Output {
    Output::Value {
        data_type,
        nullable,
    }
}

fn keep(input: &RuleInput<'_>) -> Vec<Conversion> {
    vec![Conversion::Keep; input.arguments.len()]
}

fn internal(message: &str) -> Refusal {
    Refusal::new(
        Condition::InternalError,
        vec![("message", Fill::Text(message.to_string()))],
    )
}

fn first_type<'a>(input: &'a RuleInput<'a>) -> Result<&'a DataType, Refusal> {
    input
        .arguments
        .first()
        .map(|argument| &argument.data_type)
        .ok_or_else(|| internal("no argument"))
}

pub(crate) fn count_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.is_empty() {
        return Err(Refusal::new(
            Condition::WrongNumArgsWithSuggestion,
            vec![
                ("functionName", Fill::Function),
                ("expectedNum", Fill::Text(" >= 1".to_string())),
                ("actualNum", Fill::Text("0".to_string())),
                ("legacyNum", Fill::Text("0".to_string())),
                (
                    "legacyConfKey",
                    Fill::Text("\"spark.sql.legacy.allowParameterlessCount\"".to_string()),
                ),
                ("legacyConfValue", Fill::Text("\"true\"".to_string())),
            ],
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(DataType::Long, false),
    })
}

fn orderable(data_type: &DataType) -> bool {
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

pub(crate) fn extremum_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let found = first_type(input)?;
    if !orderable(found) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchInvalidOrderingType,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text(quoted_type(&found.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(found.clone(), true),
    })
}

fn first_like(input: &RuleInput<'_>, name: &str) -> Result<Bound, Refusal> {
    if let Some(flag) = input.arguments.get(1)
        && !matches!(flag.value, Some(Scalar::Boolean(_)))
    {
        return Err(Refusal::new(
            Condition::LegacyErrorTemp1210,
            vec![("funcName", Fill::Text(name.to_string()))],
        ));
    }
    let found = first_type(input)?;
    Ok(Bound {
        conversions: keep(input),
        output: value(found.clone(), true),
    })
}

pub(crate) fn first_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    first_like(input, "first")
}

pub(crate) fn last_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    first_like(input, "last")
}

pub(crate) fn any_value_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    first_like(input, "any_value")
}

pub(crate) fn lag_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    crate::offset::offset_rule(input, true)
}

pub(crate) fn lead_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    crate::offset::offset_rule(input, false)
}

fn timestamp_as_double(input: &RuleInput<'_>) -> Option<Bound> {
    let argument = input.arguments.first()?;
    if argument.data_type != DataType::Timestamp {
        return None;
    }
    let may_be_null =
        input
            .coercion
            .may_be_null(&DataType::Timestamp, &DataType::Double, input.mode);
    Some(Bound {
        conversions: vec![Conversion::Cast(Converted::new(
            DataType::Double,
            may_be_null,
        ))],
        output: value(DataType::Double, true),
    })
}

fn mean_like(precision: Linear, scale: Linear, integral: DataType, average: bool) -> ResultType {
    let mut cases = vec![
        (
            Expect::Decimal,
            ResultType::Decimal {
                argument: 0,
                precision,
                scale,
            },
        ),
        (Expect::Integral, ResultType::Fixed(integral)),
        (Expect::Fractional, ResultType::Fixed(DataType::Double)),
    ];
    if average {
        if let Ok(months) = DataType::year_month(YearMonthField::Year, YearMonthField::Month) {
            cases.push((Expect::YearMonthInterval, ResultType::Fixed(months)));
        }
        if let Ok(seconds) = DataType::day_time(DayTimeField::Day, DayTimeField::Second) {
            cases.push((Expect::DayTimeInterval, ResultType::Fixed(seconds)));
        }
    }
    cases.push((Expect::Any, ResultType::Argument(0)));
    ResultType::ByType { argument: 0, cases }
}

fn summed(input: &RuleInput<'_>, result: ResultType) -> Result<Bound, Refusal> {
    if let Some(bound) = timestamp_as_double(input) {
        return Ok(bound);
    }
    DataRule {
        arguments: each(vec![Expect::NumericOrAnsiInterval]),
        result,
        nullable: Nullable::Always,
    }
    .resolve(input)
}

pub(crate) fn sum_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    summed(
        input,
        mean_like(
            Linear::of(1, 0, 10),
            Linear::of(0, 1, 0),
            DataType::Long,
            false,
        ),
    )
}

pub(crate) fn avg_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    summed(
        input,
        mean_like(
            Linear::of(1, 0, 4),
            Linear::of(0, 1, 4),
            DataType::Double,
            true,
        ),
    )
}

pub(crate) fn not_yet(construct: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(construct.to_string())),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

pub(crate) fn approx_count_distinct_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(error) = input.arguments.get(1) {
        let literal =
            error.foldable && matches!(error.value, Some(Scalar::Double(_) | Scalar::Decimal(_)));
        if !literal {
            return Err(Refusal::new(Condition::LegacyErrorTemp1104, Vec::new()));
        }
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(DataType::Long, false),
    })
}

pub(crate) fn by_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [item, ordering] = input.arguments else {
        return Err(internal("two arguments"));
    };
    if !orderable(&ordering.data_type) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchInvalidOrderingType,
            vec![
                ("functionName", Fill::Function),
                (
                    "dataType",
                    Fill::Text(quoted_type(&ordering.data_type.sql())),
                ),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(item.data_type.clone(), true),
    })
}

pub(crate) fn median_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let months = DataType::year_month(YearMonthField::Year, YearMonthField::Month)
        .map_err(|_| internal("an interval type"))?;
    let seconds = DataType::day_time(DayTimeField::Day, DayTimeField::Second)
        .map_err(|_| internal("an interval type"))?;
    DataRule {
        arguments: each(vec![Expect::OneOf(vec![
            Expect::Numeric,
            Expect::DayTimeInterval,
            Expect::YearMonthInterval,
        ])]),
        result: ResultType::ByType {
            argument: 0,
            cases: vec![
                (Expect::YearMonthInterval, ResultType::Fixed(months)),
                (Expect::DayTimeInterval, ResultType::Fixed(seconds)),
                (Expect::Any, ResultType::Fixed(DataType::Double)),
            ],
        },
        nullable: Nullable::Always,
    }
    .resolve(input)
}

pub(crate) fn ntile_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let Some(buckets) = input.arguments.first() else {
        return Ok(Bound {
            conversions: Vec::new(),
            output: value(DataType::Integer, false),
        });
    };
    if !buckets.foldable {
        return Err(Refusal::new(
            Condition::DatatypeMismatchNonFoldableInput,
            vec![
                ("inputName", Fill::Text("`buckets`".to_string())),
                (
                    "inputType",
                    Fill::Text(quoted_type(&buckets.data_type.sql())),
                ),
                ("inputExpr", Fill::Argument(0)),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    if buckets.value.is_none() {
        return Err(not_yet("a bucket count that is foldable but not a literal"));
    }
    let Some(Scalar::Integer(count)) = buckets.value else {
        return Err(repark_function_api::unexpected_input(
            0,
            &Expect::Exact(DataType::Integer),
            &buckets.data_type,
            keep(input),
        ));
    };
    if count <= 0 {
        return Err(Refusal::new(
            Condition::DatatypeMismatchValueOutOfRange,
            vec![
                ("exprName", Fill::Text("buckets".to_string())),
                ("valueRange", Fill::Text(format!("(0, {}]", i32::MAX))),
                ("currentValue", Fill::Text(count.to_string())),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(DataType::Integer, false),
    })
}

fn set_stable(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::Map { .. } => return false,
            DataType::String(collation) if !collation.is_utf8_binary() => return false,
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
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    true
}

pub(crate) fn collect_set_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [item] = input.arguments else {
        return Err(internal("one argument"));
    };
    if !set_stable(&item.data_type) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchUnsupportedInputType,
            vec![
                ("functionName", Fill::Function),
                (
                    "dataType",
                    Fill::Text("\"MAP\" or \"COLLATED STRING\"".to_string()),
                ),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(DataType::array(item.data_type.clone(), false), false),
    })
}
