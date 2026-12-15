use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, Converted, Fill, Output, Refusal, RuleInput, quoted_type,
};
use repark_types::DataType;

use crate::rules::internal;
use Class as K;
use Target as T;
use Verdict::{Conf, Func, Legal, Without};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    Boolean,
    Byte,
    Short,
    Integer,
    Long,
    Float,
    Double,
    Decimal,
    String,
    Binary,
    Date,
    Timestamp,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Class {
    Null,
    Boolean,
    Integral,
    Fractional,
    Decimal,
    String,
    Binary,
    Date,
    Timestamp,
    TimestampNtz,
    Calendar,
    YearMonthSingle,
    YearMonthMulti,
    DayTimeSingle,
    DayTimeMulti,
    Variant,
    Array,
    Struct,
    Map,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Legal,
    Without,
    Conf,
    Func(&'static str),
}

const ROWS: &[(T, K, Verdict, Verdict)] = &[
    (T::Long, K::Array, Without, Without),
    (T::Long, K::Binary, Without, Without),
    (T::Long, K::Boolean, Legal, Legal),
    (T::Long, K::Calendar, Without, Without),
    (T::Long, K::Date, Func("UNIX_DATE"), Legal),
    (T::Long, K::DayTimeMulti, Legal, Legal),
    (T::Long, K::DayTimeSingle, Legal, Legal),
    (T::Long, K::Decimal, Legal, Legal),
    (T::Long, K::Fractional, Legal, Legal),
    (T::Long, K::Integral, Legal, Legal),
    (T::Long, K::Map, Without, Without),
    (T::Long, K::Null, Legal, Legal),
    (T::Long, K::String, Legal, Legal),
    (T::Long, K::Struct, Without, Without),
    (T::Long, K::Timestamp, Legal, Legal),
    (T::Long, K::TimestampNtz, Without, Without),
    (T::Long, K::Variant, Legal, Legal),
    (T::Long, K::YearMonthMulti, Legal, Legal),
    (T::Long, K::YearMonthSingle, Legal, Legal),
    (T::Binary, K::Array, Without, Without),
    (T::Binary, K::Binary, Legal, Legal),
    (T::Binary, K::Boolean, Without, Without),
    (T::Binary, K::Calendar, Without, Without),
    (T::Binary, K::Date, Without, Without),
    (T::Binary, K::DayTimeMulti, Without, Without),
    (T::Binary, K::DayTimeSingle, Without, Without),
    (T::Binary, K::Decimal, Without, Without),
    (T::Binary, K::Fractional, Without, Without),
    (T::Binary, K::Integral, Conf, Legal),
    (T::Binary, K::Map, Without, Without),
    (T::Binary, K::Null, Legal, Legal),
    (T::Binary, K::String, Legal, Legal),
    (T::Binary, K::Struct, Without, Without),
    (T::Binary, K::Timestamp, Without, Without),
    (T::Binary, K::TimestampNtz, Without, Without),
    (T::Binary, K::Variant, Legal, Legal),
    (T::Binary, K::YearMonthMulti, Without, Without),
    (T::Binary, K::YearMonthSingle, Without, Without),
    (T::Boolean, K::Array, Without, Without),
    (T::Boolean, K::Binary, Without, Without),
    (T::Boolean, K::Boolean, Legal, Legal),
    (T::Boolean, K::Calendar, Without, Without),
    (T::Boolean, K::Date, Conf, Legal),
    (T::Boolean, K::DayTimeMulti, Without, Without),
    (T::Boolean, K::DayTimeSingle, Without, Without),
    (T::Boolean, K::Decimal, Legal, Legal),
    (T::Boolean, K::Fractional, Legal, Legal),
    (T::Boolean, K::Integral, Legal, Legal),
    (T::Boolean, K::Map, Without, Without),
    (T::Boolean, K::Null, Legal, Legal),
    (T::Boolean, K::String, Legal, Legal),
    (T::Boolean, K::Struct, Without, Without),
    (T::Boolean, K::Timestamp, Conf, Legal),
    (T::Boolean, K::TimestampNtz, Without, Without),
    (T::Boolean, K::Variant, Legal, Legal),
    (T::Boolean, K::YearMonthMulti, Without, Without),
    (T::Boolean, K::YearMonthSingle, Without, Without),
    (T::Date, K::Array, Without, Without),
    (T::Date, K::Binary, Without, Without),
    (T::Date, K::Boolean, Without, Without),
    (T::Date, K::Calendar, Without, Without),
    (T::Date, K::Date, Legal, Legal),
    (T::Date, K::DayTimeMulti, Without, Without),
    (T::Date, K::DayTimeSingle, Without, Without),
    (T::Date, K::Decimal, Func("DATE_FROM_UNIX_DATE"), Without),
    (T::Date, K::Fractional, Func("DATE_FROM_UNIX_DATE"), Without),
    (T::Date, K::Integral, Func("DATE_FROM_UNIX_DATE"), Without),
    (T::Date, K::Map, Without, Without),
    (T::Date, K::Null, Legal, Legal),
    (T::Date, K::String, Legal, Legal),
    (T::Date, K::Struct, Without, Without),
    (T::Date, K::Timestamp, Legal, Legal),
    (T::Date, K::TimestampNtz, Legal, Legal),
    (T::Date, K::Variant, Legal, Legal),
    (T::Date, K::YearMonthMulti, Without, Without),
    (T::Date, K::YearMonthSingle, Without, Without),
    (T::Decimal, K::Array, Without, Without),
    (T::Decimal, K::Binary, Without, Without),
    (T::Decimal, K::Boolean, Legal, Legal),
    (T::Decimal, K::Calendar, Without, Without),
    (T::Decimal, K::Date, Func("UNIX_DATE"), Legal),
    (T::Decimal, K::DayTimeMulti, Legal, Legal),
    (T::Decimal, K::DayTimeSingle, Legal, Legal),
    (T::Decimal, K::Decimal, Legal, Legal),
    (T::Decimal, K::Fractional, Legal, Legal),
    (T::Decimal, K::Integral, Legal, Legal),
    (T::Decimal, K::Map, Without, Without),
    (T::Decimal, K::Null, Legal, Legal),
    (T::Decimal, K::String, Legal, Legal),
    (T::Decimal, K::Struct, Without, Without),
    (T::Decimal, K::Timestamp, Legal, Legal),
    (T::Decimal, K::TimestampNtz, Without, Without),
    (T::Decimal, K::Variant, Legal, Legal),
    (T::Decimal, K::YearMonthMulti, Legal, Legal),
    (T::Decimal, K::YearMonthSingle, Legal, Legal),
    (T::Double, K::Array, Without, Without),
    (T::Double, K::Binary, Without, Without),
    (T::Double, K::Boolean, Legal, Legal),
    (T::Double, K::Calendar, Without, Without),
    (T::Double, K::Date, Func("UNIX_DATE"), Legal),
    (T::Double, K::DayTimeMulti, Without, Without),
    (T::Double, K::DayTimeSingle, Without, Without),
    (T::Double, K::Decimal, Legal, Legal),
    (T::Double, K::Fractional, Legal, Legal),
    (T::Double, K::Integral, Legal, Legal),
    (T::Double, K::Map, Without, Without),
    (T::Double, K::Null, Legal, Legal),
    (T::Double, K::String, Legal, Legal),
    (T::Double, K::Struct, Without, Without),
    (T::Double, K::Timestamp, Legal, Legal),
    (T::Double, K::TimestampNtz, Without, Without),
    (T::Double, K::Variant, Legal, Legal),
    (T::Double, K::YearMonthMulti, Without, Without),
    (T::Double, K::YearMonthSingle, Without, Without),
    (T::Float, K::Array, Without, Without),
    (T::Float, K::Binary, Without, Without),
    (T::Float, K::Boolean, Legal, Legal),
    (T::Float, K::Calendar, Without, Without),
    (T::Float, K::Date, Func("UNIX_DATE"), Legal),
    (T::Float, K::DayTimeMulti, Without, Without),
    (T::Float, K::DayTimeSingle, Without, Without),
    (T::Float, K::Decimal, Legal, Legal),
    (T::Float, K::Fractional, Legal, Legal),
    (T::Float, K::Integral, Legal, Legal),
    (T::Float, K::Map, Without, Without),
    (T::Float, K::Null, Legal, Legal),
    (T::Float, K::String, Legal, Legal),
    (T::Float, K::Struct, Without, Without),
    (T::Float, K::Timestamp, Legal, Legal),
    (T::Float, K::TimestampNtz, Without, Without),
    (T::Float, K::Variant, Legal, Legal),
    (T::Float, K::YearMonthMulti, Without, Without),
    (T::Float, K::YearMonthSingle, Without, Without),
    (T::Integer, K::Array, Without, Without),
    (T::Integer, K::Binary, Without, Without),
    (T::Integer, K::Boolean, Legal, Legal),
    (T::Integer, K::Calendar, Without, Without),
    (T::Integer, K::Date, Func("UNIX_DATE"), Legal),
    (T::Integer, K::DayTimeMulti, Legal, Legal),
    (T::Integer, K::DayTimeSingle, Legal, Legal),
    (T::Integer, K::Decimal, Legal, Legal),
    (T::Integer, K::Fractional, Legal, Legal),
    (T::Integer, K::Integral, Legal, Legal),
    (T::Integer, K::Map, Without, Without),
    (T::Integer, K::Null, Legal, Legal),
    (T::Integer, K::String, Legal, Legal),
    (T::Integer, K::Struct, Without, Without),
    (T::Integer, K::Timestamp, Legal, Legal),
    (T::Integer, K::TimestampNtz, Without, Without),
    (T::Integer, K::Variant, Legal, Legal),
    (T::Integer, K::YearMonthMulti, Legal, Legal),
    (T::Integer, K::YearMonthSingle, Legal, Legal),
    (T::Short, K::Array, Without, Without),
    (T::Short, K::Binary, Without, Without),
    (T::Short, K::Boolean, Legal, Legal),
    (T::Short, K::Calendar, Without, Without),
    (T::Short, K::Date, Func("UNIX_DATE"), Legal),
    (T::Short, K::DayTimeMulti, Legal, Legal),
    (T::Short, K::DayTimeSingle, Legal, Legal),
    (T::Short, K::Decimal, Legal, Legal),
    (T::Short, K::Fractional, Legal, Legal),
    (T::Short, K::Integral, Legal, Legal),
    (T::Short, K::Map, Without, Without),
    (T::Short, K::Null, Legal, Legal),
    (T::Short, K::String, Legal, Legal),
    (T::Short, K::Struct, Without, Without),
    (T::Short, K::Timestamp, Legal, Legal),
    (T::Short, K::TimestampNtz, Without, Without),
    (T::Short, K::Variant, Legal, Legal),
    (T::Short, K::YearMonthMulti, Legal, Legal),
    (T::Short, K::YearMonthSingle, Legal, Legal),
    (T::String, K::Array, Legal, Legal),
    (T::String, K::Binary, Legal, Legal),
    (T::String, K::Boolean, Legal, Legal),
    (T::String, K::Calendar, Legal, Legal),
    (T::String, K::Date, Legal, Legal),
    (T::String, K::DayTimeMulti, Legal, Legal),
    (T::String, K::DayTimeSingle, Legal, Legal),
    (T::String, K::Decimal, Legal, Legal),
    (T::String, K::Fractional, Legal, Legal),
    (T::String, K::Integral, Legal, Legal),
    (T::String, K::Map, Legal, Legal),
    (T::String, K::Null, Legal, Legal),
    (T::String, K::String, Legal, Legal),
    (T::String, K::Struct, Legal, Legal),
    (T::String, K::Timestamp, Legal, Legal),
    (T::String, K::TimestampNtz, Legal, Legal),
    (T::String, K::Variant, Legal, Legal),
    (T::String, K::YearMonthMulti, Legal, Legal),
    (T::String, K::YearMonthSingle, Legal, Legal),
    (T::Timestamp, K::Array, Without, Without),
    (T::Timestamp, K::Binary, Without, Without),
    (T::Timestamp, K::Boolean, Conf, Legal),
    (T::Timestamp, K::Calendar, Without, Without),
    (T::Timestamp, K::Date, Legal, Legal),
    (T::Timestamp, K::DayTimeMulti, Without, Without),
    (T::Timestamp, K::DayTimeSingle, Without, Without),
    (T::Timestamp, K::Decimal, Legal, Legal),
    (T::Timestamp, K::Fractional, Legal, Legal),
    (T::Timestamp, K::Integral, Legal, Legal),
    (T::Timestamp, K::Map, Without, Without),
    (T::Timestamp, K::Null, Legal, Legal),
    (T::Timestamp, K::String, Legal, Legal),
    (T::Timestamp, K::Struct, Without, Without),
    (T::Timestamp, K::Timestamp, Legal, Legal),
    (T::Timestamp, K::TimestampNtz, Legal, Legal),
    (T::Timestamp, K::Variant, Legal, Legal),
    (T::Timestamp, K::YearMonthMulti, Without, Without),
    (T::Timestamp, K::YearMonthSingle, Without, Without),
    (T::Byte, K::Array, Without, Without),
    (T::Byte, K::Binary, Without, Without),
    (T::Byte, K::Boolean, Legal, Legal),
    (T::Byte, K::Calendar, Without, Without),
    (T::Byte, K::Date, Func("UNIX_DATE"), Legal),
    (T::Byte, K::DayTimeMulti, Legal, Legal),
    (T::Byte, K::DayTimeSingle, Legal, Legal),
    (T::Byte, K::Decimal, Legal, Legal),
    (T::Byte, K::Fractional, Legal, Legal),
    (T::Byte, K::Integral, Legal, Legal),
    (T::Byte, K::Map, Without, Without),
    (T::Byte, K::Null, Legal, Legal),
    (T::Byte, K::String, Legal, Legal),
    (T::Byte, K::Struct, Without, Without),
    (T::Byte, K::Timestamp, Legal, Legal),
    (T::Byte, K::TimestampNtz, Without, Without),
    (T::Byte, K::Variant, Legal, Legal),
    (T::Byte, K::YearMonthMulti, Legal, Legal),
    (T::Byte, K::YearMonthSingle, Legal, Legal),
];

fn class_of(data_type: &DataType) -> Option<Class> {
    Some(match data_type {
        DataType::Null => Class::Null,
        DataType::Boolean => Class::Boolean,
        DataType::Byte | DataType::Short | DataType::Integer | DataType::Long => Class::Integral,
        DataType::Float | DataType::Double => Class::Fractional,
        DataType::Decimal(_) => Class::Decimal,
        DataType::String(_) => Class::String,
        DataType::Binary => Class::Binary,
        DataType::Date => Class::Date,
        DataType::Timestamp => Class::Timestamp,
        DataType::TimestampNtz => Class::TimestampNtz,
        DataType::CalendarInterval => Class::Calendar,
        DataType::YearMonthInterval(range) if range.start() == range.end() => {
            Class::YearMonthSingle
        }
        DataType::YearMonthInterval(_) => Class::YearMonthMulti,
        DataType::DayTimeInterval(range) if range.start() == range.end() => Class::DayTimeSingle,
        DataType::DayTimeInterval(_) => Class::DayTimeMulti,
        DataType::Variant => Class::Variant,
        DataType::Array { .. } => Class::Array,
        DataType::Struct(_) => Class::Struct,
        DataType::Map { .. } => Class::Map,
        DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Time(_)
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Geometry(_)
        | DataType::Geography(_) => return None,
    })
}

fn target_type(target: Target) -> Result<DataType, Refusal> {
    Ok(match target {
        Target::Boolean => DataType::Boolean,
        Target::Byte => DataType::Byte,
        Target::Short => DataType::Short,
        Target::Integer => DataType::Integer,
        Target::Long => DataType::Long,
        Target::Float => DataType::Float,
        Target::Double => DataType::Double,
        Target::Decimal => DataType::decimal(10, 0).map_err(|_| internal("a decimal type"))?,
        Target::String => DataType::string(),
        Target::Binary => DataType::Binary,
        Target::Date => DataType::Date,
        Target::Timestamp => DataType::Timestamp,
    })
}

fn not_yet() -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            (
                "construct",
                Fill::Text("a cast by type name from a type without cells".to_string()),
            ),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

pub(crate) fn named_cast(input: &RuleInput<'_>, target: Target) -> Result<Bound, Refusal> {
    let [argument] = input.arguments else {
        return Err(internal("one argument"));
    };
    let to = target_type(target)?;
    let class = class_of(&argument.data_type).ok_or_else(not_yet)?;
    let row = ROWS
        .iter()
        .find(|(t, c, _, _)| *t == target && *c == class)
        .ok_or_else(not_yet)?;
    let verdict = if input.mode.ansi() == Some(false) {
        row.3
    } else {
        row.2
    };
    let types = || {
        vec![
            ("sqlExpr", Fill::Argument(0)),
            (
                "srcType",
                Fill::Text(quoted_type(&argument.data_type.sql())),
            ),
            ("targetType", Fill::Text(quoted_type(&to.sql()))),
        ]
    };
    match verdict {
        Verdict::Legal => {
            let may_be_null = input
                .coercion
                .may_be_null(&argument.data_type, &to, input.mode);
            let conversion = Conversion::Cast(Converted::new(to.clone(), may_be_null));
            Ok(Bound {
                conversions: vec![conversion],
                output: Output::Value {
                    data_type: to,
                    nullable: argument.nullable || may_be_null,
                },
            })
        }
        Verdict::Without => Err(Refusal::new(
            Condition::DatatypeMismatchCastWithoutSuggestion,
            types(),
        )),
        Verdict::Conf => {
            let mut parameters = types();
            parameters.push((
                "config",
                Fill::Text("\"spark.sql.ansi.enabled\"".to_string()),
            ));
            parameters.push(("configVal", Fill::Text("'false'".to_string())));
            Err(Refusal::new(
                Condition::DatatypeMismatchCastWithConfSuggestion,
                parameters,
            ))
        }
        Verdict::Func(names) => {
            let mut parameters = types();
            parameters.push(("functionNames", Fill::Text(format!("`{names}`"))));
            Err(Refusal::new(
                Condition::DatatypeMismatchCastWithFuncSuggestion,
                parameters,
            ))
        }
    }
}
