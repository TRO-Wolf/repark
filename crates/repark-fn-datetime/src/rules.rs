use repark_error::Condition;
use repark_function_api::{
    Bound, DataRule, Expect, Fill, Nullable, Output, Refusal, ResultType, RuleInput, Site,
};
use repark_types::{DataType, DayTimeField, DecimalType, YearMonthField};

use crate::build::{at, each};

pub(crate) const EXPECTS: Site = Site::Rule("spark.expects_input_types");

pub(crate) fn internal(message: &str) -> Refusal {
    Refusal::new(
        Condition::InternalError,
        vec![("message", Fill::Text(message.to_string()))],
    )
}

pub(crate) fn defaults_shown(
    refusal: Refusal,
    name: &str,
    given: usize,
    defaults: &[&str],
) -> Refusal {
    if defaults.is_empty() {
        return refusal;
    }
    let mut parts: Vec<String> = (0..given).map(|at| format!("\u{1}{at}\u{1}")).collect();
    parts.extend(defaults.iter().map(|text| (*text).to_string()));
    let mut refusal = refusal;
    for (_, fill) in &mut refusal.parameters {
        if matches!(fill, Fill::Call) {
            *fill = Fill::Text(format!("\"{name}({})\"", parts.join(", ")));
        }
    }
    refusal
}

pub(crate) fn prefixed(
    input: &RuleInput<'_>,
    expected: &[Expect],
    result: ResultType,
    nullable: Nullable,
) -> Result<Bound, Refusal> {
    let count = input.arguments.len().min(expected.len());
    DataRule {
        arguments: each(expected.get(..count).unwrap_or_default().to_vec()),
        result,
        nullable,
    }
    .resolve(input)
}

pub(crate) fn completed(
    input: &RuleInput<'_>,
    name: &str,
    expected: &[Expect],
    defaults: &[&str],
    result: ResultType,
    nullable: Nullable,
) -> Result<Bound, Refusal> {
    prefixed(input, expected, result, nullable).map_err(|refusal| {
        let given = input.arguments.len();
        let missing = expected.len().saturating_sub(given).min(defaults.len());
        let shown = defaults.get(defaults.len() - missing..).unwrap_or_default();
        defaults_shown(refusal, name, given, shown)
    })
}

fn int() -> Expect {
    Expect::Exact(DataType::Integer)
}

pub(crate) fn make_ym_interval_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let result = DataType::year_month(YearMonthField::Year, YearMonthField::Month)
        .map_err(|_| internal("an interval type"))?;
    completed(
        input,
        "make_ym_interval",
        &[int(), int()],
        &["0", "0"],
        ResultType::Fixed(result),
        Nullable::Arguments,
    )
}

pub(crate) fn make_dt_interval_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let result = DataType::day_time(DayTimeField::Day, DayTimeField::Second)
        .map_err(|_| internal("an interval type"))?;
    let seconds = DecimalType::new(18, 6).map_err(|_| internal("a decimal type"))?;
    completed(
        input,
        "make_dt_interval",
        &[
            int(),
            int(),
            int(),
            Expect::Exact(DataType::Decimal(seconds)),
        ],
        &["0", "0", "0", "0.000000"],
        ResultType::Fixed(result),
        Nullable::Arguments,
    )
}

fn interval_parts(input: &RuleInput<'_>, name: &str, nullable: Nullable) -> Result<Bound, Refusal> {
    let seconds = DecimalType::new(18, 6).map_err(|_| internal("a decimal type"))?;
    completed(
        input,
        name,
        &[
            int(),
            int(),
            int(),
            int(),
            int(),
            int(),
            Expect::Exact(DataType::Decimal(seconds)),
        ],
        &["0", "0", "0", "0", "0", "0", "0.000000"],
        ResultType::Fixed(DataType::CalendarInterval),
        nullable,
    )
}

pub(crate) fn make_interval_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let nullable = if input.mode.ansi() == Some(false) {
        Nullable::Always
    } else {
        Nullable::Arguments
    };
    interval_parts(input, "make_interval", nullable)
}

pub(crate) fn try_make_interval_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    interval_parts(input, "make_interval", Nullable::Always).map_err(|mut refusal| {
        let slots: Vec<String> = (0..input.arguments.len())
            .map(|at| format!("\u{1}{at}\u{1}"))
            .collect();
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text(format!("\"make_interval({})\"", slots.join(", ")));
            }
        }
        refusal
    })
}

pub(crate) fn make_date_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let nullable = if input.mode.ansi() == Some(false) {
        Nullable::Always
    } else {
        Nullable::Arguments
    };
    DataRule {
        arguments: each(vec![int(), int(), int()]),
        result: ResultType::Fixed(DataType::Date),
        nullable,
    }
    .resolve(input)
}

pub(crate) fn timestamp_seconds_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let mut bound = DataRule {
        arguments: at(EXPECTS, vec![Expect::Numeric]),
        result: ResultType::Fixed(DataType::Timestamp),
        nullable: Nullable::Arguments,
    }
    .resolve(input)?;
    let fractional = input
        .arguments
        .first()
        .is_some_and(|a| matches!(a.data_type, DataType::Float | DataType::Double));
    if let Output::Value { nullable, .. } = &mut bound.output {
        *nullable |= fractional;
    }
    Ok(bound)
}

pub(crate) fn from_unixtime_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    completed(
        input,
        "from_unixtime",
        &[Expect::Exact(DataType::Long), Expect::String],
        &["yyyy-MM-dd HH:mm:ss"],
        ResultType::Fixed(DataType::string()),
        Nullable::Always,
    )
}

pub(crate) fn months_between_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    completed(
        input,
        "months_between",
        &[
            Expect::Exact(DataType::Timestamp),
            Expect::Exact(DataType::Timestamp),
            Expect::Exact(DataType::Boolean),
        ],
        &["true"],
        ResultType::Fixed(DataType::Double),
        Nullable::Arguments,
    )
}

fn unix_like(input: &RuleInput<'_>, name: &str) -> Result<Bound, Refusal> {
    let nullable = if input.mode.ansi() == Some(false) {
        Nullable::Always
    } else {
        Nullable::Arguments
    };
    let expected = [
        Expect::OneOf(vec![
            Expect::String,
            Expect::Exact(DataType::Date),
            Expect::Exact(DataType::Timestamp),
            Expect::Exact(DataType::TimestampNtz),
        ]),
        Expect::String,
    ];
    let count = input.arguments.len().min(expected.len());
    DataRule {
        arguments: at(EXPECTS, expected.get(..count).unwrap_or_default().to_vec()),
        result: ResultType::Fixed(DataType::Long),
        nullable,
    }
    .resolve(input)
    .map_err(|refusal| {
        let shown: &[&str] = if count == 1 {
            &["yyyy-MM-dd HH:mm:ss"]
        } else {
            &[]
        };
        defaults_shown(refusal, name, count, shown)
    })
}

pub(crate) fn unix_timestamp_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    unix_like(input, "unix_timestamp")
}

pub(crate) fn to_unix_timestamp_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    unix_like(input, "to_unix_timestamp")
}

pub(crate) fn convert_timezone_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let shift = 3usize.saturating_sub(input.arguments.len());
    let expected = [
        Expect::String,
        Expect::String,
        Expect::Exact(DataType::TimestampNtz),
    ];
    let tail = expected.get(shift..).unwrap_or_default().to_vec();
    DataRule {
        arguments: each(tail),
        result: ResultType::Fixed(DataType::TimestampNtz),
        nullable: Nullable::Arguments,
    }
    .resolve(input)
    .map_err(|mut refusal| {
        if shift == 1 {
            for (key, fill) in &mut refusal.parameters {
                match fill {
                    Fill::Text(text) if *key == "paramIndex" => {
                        *text = match text.as_str() {
                            "first" => "second".to_string(),
                            _ => "third".to_string(),
                        };
                    }
                    Fill::Call => {
                        *fill = Fill::Text(
                            "\"convert_timezone(current_timezone(), \u{1}0\u{1}, \u{1}1\u{1})\""
                                .to_string(),
                        );
                    }
                    Fill::Text(_) | Fill::Argument(_) | Fill::Function => {}
                }
            }
        }
        refusal
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stamp {
    Session,
    Ltz,
    Ntz,
}

fn made_from_date_time(input: &RuleInput<'_>, stamp: Stamp) -> Result<Bound, Refusal> {
    let mut expected = vec![Expect::Exact(DataType::Date), Expect::Time];
    if stamp != Stamp::Ntz && input.arguments.len() == 3 {
        expected.push(Expect::String);
    }
    let (result, nullable, name) = match stamp {
        Stamp::Session | Stamp::Ltz => (DataType::Timestamp, Nullable::Arguments, "make_timestamp"),
        Stamp::Ntz => (
            DataType::TimestampNtz,
            Nullable::Always,
            "make_timestamp_ntz",
        ),
    };
    DataRule {
        arguments: at(EXPECTS, expected),
        result: ResultType::Fixed(result),
        nullable,
    }
    .resolve(input)
    .map_err(|r| inner(input, r, name))
}

pub(crate) fn made(input: &RuleInput<'_>, stamp: Stamp, try_form: bool) -> Result<Bound, Refusal> {
    if input.arguments.len() < 6 {
        return made_from_date_time(input, stamp);
    }
    let result = match stamp {
        Stamp::Ltz => DataType::Timestamp,
        Stamp::Ntz => DataType::TimestampNtz,
        Stamp::Session => match input.mode.get(repark_function_api::Facet::TimestampType) {
            Some(repark_function_api::Setting::TimestampType(
                repark_function_api::TimestampKind::Ntz,
            )) => DataType::TimestampNtz,
            Some(_) | None => DataType::Timestamp,
        },
    };
    let seconds = DecimalType::new(16, 6).map_err(|_| internal("a decimal type"))?;
    let mut expected = vec![
        int(),
        int(),
        int(),
        int(),
        int(),
        Expect::Exact(DataType::Decimal(seconds)),
    ];
    if input.arguments.len() > 6 {
        expected.push(Expect::String);
    }
    let nullable = if try_form || input.mode.ansi() == Some(false) {
        Nullable::Always
    } else {
        Nullable::Arguments
    };
    DataRule {
        arguments: each(expected),
        result: ResultType::Fixed(result),
        nullable,
    }
    .resolve(input)
}

pub(crate) fn make_timestamp_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    made(input, Stamp::Session, false)
}

pub(crate) fn make_timestamp_ltz_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    made(input, Stamp::Ltz, false)
}

pub(crate) fn make_timestamp_ntz_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    made(input, Stamp::Ntz, false)
}

fn inner(input: &RuleInput<'_>, refusal: Refusal, name: &str) -> Refusal {
    let slots: Vec<String> = (0..input.arguments.len())
        .map(|at| format!("\u{1}{at}\u{1}"))
        .collect();
    let mut refusal = refusal;
    for (_, fill) in &mut refusal.parameters {
        if matches!(fill, Fill::Call) {
            *fill = Fill::Text(format!("\"{name}({})\"", slots.join(", ")));
        }
    }
    refusal
}

pub(crate) fn try_make_timestamp_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    made(input, Stamp::Session, true).map_err(|r| inner(input, r, "make_timestamp"))
}

pub(crate) fn try_make_timestamp_ltz_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    made(input, Stamp::Ltz, true)
}

pub(crate) fn try_make_timestamp_ntz_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    made(input, Stamp::Ntz, true)
}
