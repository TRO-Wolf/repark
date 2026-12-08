use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, DataRule, Expect, Fill, Nullable, Output, Refusal, ResultType, RuleInput,
};
use repark_types::{DataType, DayTimeField, DecimalType, Scalar, YearMonthField};

use crate::build::each;
use crate::rules::internal;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Part {
    Year,
    Quarter,
    Month,
    Week,
    Day,
    DayOfWeek,
    DayOfWeekIso,
    DayOfYear,
    YearOfWeek,
    Hour,
    Minute,
    Second,
}

const NAMES: &[(&str, Part)] = &[
    ("YEAR", Part::Year),
    ("Y", Part::Year),
    ("QUARTER", Part::Quarter),
    ("MONTH", Part::Month),
    ("MONTHS", Part::Month),
    ("WEEK", Part::Week),
    ("DAY", Part::Day),
    ("DAYS", Part::Day),
    ("DAYOFWEEK", Part::DayOfWeek),
    ("DOW", Part::DayOfWeek),
    ("DAYOFWEEK_ISO", Part::DayOfWeekIso),
    ("DOY", Part::DayOfYear),
    ("YEAROFWEEK", Part::YearOfWeek),
    ("HOUR", Part::Hour),
    ("HOURS", Part::Hour),
    ("MINUTE", Part::Minute),
    ("SECOND", Part::Second),
    ("SECONDS", Part::Second),
];

fn not_yet(construct: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(construct.to_string())),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

fn seconds() -> Result<DataType, Refusal> {
    DecimalType::new(8, 6)
        .map(DataType::Decimal)
        .map_err(|_| internal("a decimal type"))
}

fn interval_part(part: Part, data_type: &DataType) -> Option<Result<DataType, Refusal>> {
    let byte = || Ok(DataType::Byte);
    match data_type {
        DataType::CalendarInterval => match part {
            Part::Year | Part::Day => Some(Ok(DataType::Integer)),
            Part::Month | Part::Hour | Part::Minute => Some(byte()),
            Part::Second => Some(seconds()),
            Part::Quarter
            | Part::Week
            | Part::DayOfWeek
            | Part::DayOfWeekIso
            | Part::DayOfYear
            | Part::YearOfWeek => None,
        },
        DataType::YearMonthInterval(range) => {
            let covers = |field: YearMonthField| range.start() <= field && field <= range.end();
            match part {
                Part::Year if covers(YearMonthField::Year) => Some(Ok(DataType::Integer)),
                Part::Month if covers(YearMonthField::Month) => Some(byte()),
                Part::Year
                | Part::Month
                | Part::Quarter
                | Part::Week
                | Part::Day
                | Part::DayOfWeek
                | Part::DayOfWeekIso
                | Part::DayOfYear
                | Part::YearOfWeek
                | Part::Hour
                | Part::Minute
                | Part::Second => None,
            }
        }
        DataType::DayTimeInterval(range) => {
            let covers = |field: DayTimeField| range.start() <= field && field <= range.end();
            match part {
                Part::Day if covers(DayTimeField::Day) => Some(Ok(DataType::Integer)),
                Part::Hour if covers(DayTimeField::Hour) => Some(byte()),
                Part::Minute if covers(DayTimeField::Minute) => Some(byte()),
                Part::Second if covers(DayTimeField::Second) => Some(seconds()),
                Part::Year
                | Part::Month
                | Part::Quarter
                | Part::Week
                | Part::Day
                | Part::DayOfWeek
                | Part::DayOfWeekIso
                | Part::DayOfYear
                | Part::YearOfWeek
                | Part::Hour
                | Part::Minute
                | Part::Second => None,
            }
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
        | DataType::Time(_)
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => None,
    }
}

fn interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::CalendarInterval | DataType::YearMonthInterval(_) | DataType::DayTimeInterval(_)
    )
}

fn null_field() -> Bound {
    Bound {
        conversions: vec![
            Conversion::Cast(repark_function_api::Converted::null_literal(
                DataType::Double,
            )),
            Conversion::Keep,
        ],
        output: Output::Value {
            data_type: DataType::Double,
            nullable: true,
        },
    }
}

fn time_part(part: Part) -> Result<Bound, Refusal> {
    let result = match part {
        Part::Hour | Part::Minute => DataType::Integer,
        Part::Second => seconds()?,
        Part::Year
        | Part::Quarter
        | Part::Month
        | Part::Week
        | Part::Day
        | Part::DayOfWeek
        | Part::DayOfWeekIso
        | Part::DayOfYear
        | Part::YearOfWeek => {
            return Err(not_yet("an extract field of a TIME without cells"));
        }
    };
    Ok(Bound {
        conversions: vec![Conversion::Keep; 2],
        output: Output::Value {
            data_type: result,
            nullable: true,
        },
    })
}

pub(crate) fn date_part_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [field, source] = input.arguments else {
        return Err(internal("a field and a source"));
    };
    if field.foldable && matches!(field.value, Some(Scalar::Null(_))) {
        return Ok(null_field());
    }
    if field.foldable && field.value.is_none() {
        return Err(not_yet("a field that is foldable but not a literal"));
    }
    let Some(Scalar::String(text, _)) = field.value.as_ref().filter(|_| field.foldable) else {
        return Err(Refusal::new(
            Condition::NonFoldableArgument,
            vec![
                ("funcName", Fill::Function),
                ("paramName", Fill::Text("`field`".to_string())),
                ("paramType", Fill::Text("\"STRING\"".to_string())),
            ],
        ));
    };
    let upper = text.to_ascii_uppercase();
    let Some((_, part)) = NAMES.iter().find(|(name, _)| *name == upper) else {
        return Err(not_yet("an extract field without cells"));
    };
    if let DataType::Time(_) = source.data_type {
        return time_part(*part);
    }
    if interval(&source.data_type) {
        return match interval_part(*part, &source.data_type) {
            Some(result) => Ok(Bound {
                conversions: vec![Conversion::Keep; 2],
                output: Output::Value {
                    data_type: result?,
                    nullable: source.nullable,
                },
            }),
            None => Err(not_yet("an extract field the interval does not hold")),
        };
    }
    let (expect, result) = match part {
        Part::Hour | Part::Minute => (Expect::AnyTimestamp, DataType::Integer),
        Part::Second => (Expect::AnyTimestamp, seconds()?),
        Part::Year
        | Part::Quarter
        | Part::Month
        | Part::Week
        | Part::Day
        | Part::DayOfWeek
        | Part::DayOfWeekIso
        | Part::DayOfYear
        | Part::YearOfWeek => (Expect::Exact(DataType::Date), DataType::Integer),
    };
    let inner = [source.clone()];
    let bound = DataRule {
        arguments: each(vec![expect]),
        result: ResultType::Fixed(result),
        nullable: Nullable::Arguments,
    }
    .resolve(&RuleInput {
        arguments: &inner,
        mode: input.mode,
        coercion: input.coercion,
    })
    .map_err(|mut refusal| {
        for (_, fill) in &mut refusal.parameters {
            if let Fill::Argument(at) = fill {
                *at += 1;
            } else if matches!(fill, Fill::Call) {
                *fill = Fill::Text(format!("\"{}(\u{1}1\u{1})\"", inner_name(*part)));
            }
        }
        refusal.conversions.insert(0, Conversion::Keep);
        refusal
    })?;
    let mut conversions = vec![Conversion::Keep];
    conversions.extend(bound.conversions);
    Ok(Bound {
        conversions,
        output: bound.output,
    })
}

fn inner_name(part: Part) -> &'static str {
    match part {
        Part::Year => "year",
        Part::Quarter => "quarter",
        Part::Month => "month",
        Part::Week => "weekofyear",
        Part::Day => "dayofmonth",
        Part::DayOfWeek => "dayofweek",
        Part::DayOfWeekIso => "weekday",
        Part::DayOfYear => "dayofyear",
        Part::YearOfWeek => "yearofweek",
        Part::Hour => "hour",
        Part::Minute => "minute",
        Part::Second => "secondwithfraction",
    }
}
