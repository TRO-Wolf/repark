use repark_error::Condition;
use repark_function_api::{
    AggregateShape, Bound, Conversion, DataRule, Expect, Fill, Kind, Nullable, Output, Parameter,
    Refusal, ResultType, RuleInput, Signature, WithinGroup, quoted_type,
};
use repark_types::{DataType, DayTimeField, Scalar, YearMonthField};

use crate::build::{Entry, counts, each, entry, function, one};
use crate::foldable::{
    Read, SLOT, converted, fractions, java_double, out_of_range, shown, sql_text, unexpected_null,
};
use crate::rules::not_yet;

fn ordered_kind(distinct: bool, within_group: WithinGroup) -> Kind {
    Kind::Aggregate(AggregateShape {
        distinct,
        filter: true,
        ignore_nulls: false,
        within_group,
    })
}

fn internal(message: &str) -> Refusal {
    Refusal::new(
        Condition::InternalError,
        vec![("message", Fill::Text(message.to_string()))],
    )
}

fn percentile_expect(data_type: &DataType) -> Expect {
    match data_type {
        DataType::Array { .. } => Expect::Exact(DataType::array(DataType::Double, true)),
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
        | DataType::Geography(_) => Expect::Exact(DataType::Double),
    }
}

fn percentile_output(measured: &DataType, percentage_type: &DataType) -> Result<DataType, Refusal> {
    let base = match measured {
        DataType::YearMonthInterval(_) => {
            DataType::year_month(YearMonthField::Year, YearMonthField::Month)
                .map_err(|_| internal("an interval type"))?
        }
        DataType::DayTimeInterval(_) => DataType::day_time(DayTimeField::Day, DayTimeField::Second)
            .map_err(|_| internal("an interval type"))?,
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
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => DataType::Double,
    };
    Ok(match percentage_type {
        DataType::Array { .. } => DataType::array(base, false),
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
        | DataType::Geography(_) => base,
    })
}

fn ordered_percentile(input: &RuleInput<'_>, name: &str) -> Result<Bound, Refusal> {
    if input.arguments.len() != 2 {
        return Err(not_yet("percentile without WITHIN GROUP"));
    }
    let text = sql_text(name, 2, &[]);
    let expected = vec![
        Expect::OneOf(vec![
            Expect::Numeric,
            Expect::DayTimeInterval,
            Expect::YearMonthInterval,
        ]),
        percentile_expect(&input.arguments[1].data_type),
    ];
    let bound = DataRule {
        arguments: each(expected),
        result: ResultType::Fixed(DataType::Double),
        nullable: Nullable::Always,
    }
    .resolve(input)
    .map_err(|refusal| shown(refusal, &text))?;
    let percentage = &input.arguments[1];
    let percentage_type = converted(&bound, input, 1);
    if !percentage.foldable {
        return Err(Refusal::new(
            Condition::DatatypeMismatchNonFoldableInput,
            vec![
                ("inputName", Fill::Text("`percentage`".to_string())),
                ("inputType", Fill::Text(quoted_type(&percentage_type.sql()))),
                ("inputExpr", Fill::Argument(1)),
                ("sqlExpr", text),
            ],
        ));
    }
    if percentage.value.is_none() {
        return Err(not_yet("a percentage that is foldable but not a literal"));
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
    let data_type = percentile_output(&measured, &percentage_type)?;
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type,
            nullable: true,
        },
    })
}

pub(crate) fn percentile_cont_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    ordered_percentile(input, "percentile_cont")
}

pub(crate) fn percentile_disc_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    ordered_percentile(input, "percentile_disc")
}

pub(crate) fn mode_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let Some(first) = input.arguments.first() else {
        return Err(not_yet("mode without WITHIN GROUP"));
    };
    if let Some(flag) = input.arguments.get(1) {
        if !flag.foldable {
            return Err(Refusal::new(
                Condition::NonFoldableArgument,
                vec![
                    ("funcName", Fill::Function),
                    ("paramName", Fill::Text("`deterministic`".to_string())),
                    ("paramType", Fill::Text("\"BOOLEAN\"".to_string())),
                ],
            ));
        }
        match flag.value.as_ref() {
            None => {
                return Err(not_yet(
                    "a deterministic flag that is foldable but not a literal",
                ));
            }
            Some(Scalar::Null(_)) => {
                return Err(Refusal::new(
                    Condition::DatatypeMismatchUnexpectedNull,
                    vec![
                        ("exprName", Fill::Text("`deterministic`".to_string())),
                        ("sqlExpr", Fill::Text(format!("\"{SLOT}1{SLOT}\""))),
                    ],
                ));
            }
            Some(Scalar::Boolean(_)) => {}
            Some(_) => {
                return Err(not_yet(
                    "the error UNEXPECTED_INPUT_TYPE, which the condition table does not hold",
                ));
            }
        }
    }
    Ok(Bound {
        conversions: vec![Conversion::Keep; input.arguments.len()],
        output: Output::Value {
            data_type: first.data_type.clone(),
            nullable: true,
        },
    })
}

pub(crate) fn listagg_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let mut expected = vec![
        Expect::OneOf(vec![Expect::String, Expect::Exact(DataType::Binary)]),
        Expect::OneOf(vec![
            Expect::String,
            Expect::Exact(DataType::Binary),
            Expect::Exact(DataType::Null),
        ]),
    ];
    expected.truncate(input.arguments.len());
    let bound = DataRule {
        arguments: each(expected),
        result: ResultType::Argument(0),
        nullable: Nullable::Always,
    }
    .resolve(input)?;
    let col_type = converted(&bound, input, 0);
    if let Some(delimiter) = input.arguments.get(1) {
        let delim_type = converted(&bound, input, 1);
        if !delimiter.foldable {
            return Err(Refusal::new(
                Condition::DatatypeMismatchNonFoldableInput,
                vec![
                    ("inputName", Fill::Text("`delimiter`".to_string())),
                    ("inputType", Fill::Text(quoted_type(&delim_type.sql()))),
                    ("inputExpr", Fill::Argument(1)),
                    ("sqlExpr", Fill::Call),
                ],
            ));
        }
        if delimiter.value.is_none() {
            return Err(not_yet("a delimiter that is foldable but not a literal"));
        }
        if delim_type != DataType::Null && col_type != delim_type {
            return Err(Refusal::new(
                Condition::DatatypeMismatchDataDiffTypes,
                vec![
                    ("functionName", Fill::Function),
                    (
                        "dataType",
                        Fill::Text(format!(
                            "({} or {})",
                            quoted_type(&col_type.sql()),
                            quoted_type(&delim_type.sql())
                        )),
                    ),
                    ("sqlExpr", Fill::Call),
                ],
            ));
        }
    }
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type: col_type,
            nullable: true,
        },
    })
}

pub(crate) fn ordered_entries() -> Vec<Entry> {
    vec![
        entry(
            "percentile_cont",
            one(&["percentage"]),
            function("percentile_cont", percentile_cont_rule, None),
        )
        .kind(ordered_kind(false, WithinGroup::Required)),
        entry(
            "percentile_disc",
            one(&["percentage"]),
            function("percentile_disc", percentile_disc_rule, None),
        )
        .kind(ordered_kind(false, WithinGroup::Required)),
        entry(
            "mode",
            counts(&["col", "deterministic"], 0),
            function("mode", mode_rule, None),
        )
        .kind(ordered_kind(false, WithinGroup::Optional)),
        entry(
            "listagg",
            vec![Signature {
                parameters: vec![
                    Parameter::required("col"),
                    Parameter::optional("delimiter", Scalar::Null(DataType::Null)),
                ],
                repeated: None,
            }],
            function("listagg", listagg_rule, None),
        )
        .aliases(&["string_agg"])
        .kind(ordered_kind(true, WithinGroup::Optional)),
    ]
}
