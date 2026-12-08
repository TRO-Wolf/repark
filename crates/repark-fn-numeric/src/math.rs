use repark_function_api::{Expect, Failure, Nullable, ResultType};
use repark_types::DataType;

use crate::build::{Entry, counts, data, each, entry, function, one};
use crate::rules::{bround_rule, ceil_rule, floor_rule, round_rule};

fn double() -> Expect {
    Expect::Exact(DataType::Double)
}

fn unary(name: &'static str, shown: &'static str) -> Entry {
    let entry = entry(
        name,
        one(&["expr"]),
        data(
            each(vec![double()]),
            ResultType::Fixed(DataType::Double),
            Nullable::Always,
        ),
    );
    if shown == name {
        entry
    } else {
        entry.shown(shown)
    }
}

fn binary(name: &'static str, shown: &'static str, nullable: Nullable) -> Entry {
    let entry = entry(
        name,
        one(&["left", "right"]),
        data(
            each(vec![double(), double()]),
            ResultType::Fixed(DataType::Double),
            nullable,
        ),
    );
    if shown == name {
        entry
    } else {
        entry.shown(shown)
    }
}

pub(crate) fn unary_entries() -> Vec<Entry> {
    vec![
        unary("sqrt", "SQRT"),
        unary("cbrt", "CBRT"),
        unary("exp", "EXP"),
        unary("expm1", "EXPM1"),
        unary("cos", "COS"),
        unary("sin", "SIN"),
        unary("tan", "TAN"),
        unary("acos", "ACOS"),
        unary("asin", "ASIN"),
        unary("atan", "ATAN"),
        unary("cosh", "COSH"),
        unary("sinh", "SINH"),
        unary("tanh", "TANH"),
        unary("acosh", "ACOSH"),
        unary("asinh", "ASINH"),
        unary("atanh", "ATANH"),
        unary("sec", "SEC"),
        unary("csc", "CSC"),
        unary("cot", "COT"),
        unary("degrees", "DEGREES"),
        unary("radians", "RADIANS"),
        unary("rint", "rint"),
        unary("log10", "LOG10"),
        unary("log2", "LOG2"),
        unary("log1p", "LOG1P"),
        unary("ln", "ln"),
    ]
}

pub(crate) fn other_entries() -> Vec<Entry> {
    vec![
        binary("atan2", "ATAN2", Nullable::Arguments),
        binary("hypot", "HYPOT", Nullable::Arguments),
        binary("power", "POWER", Nullable::Arguments).aliases(&["pow"]),
        entry(
            "signum",
            one(&["expr"]),
            data(
                each(vec![Expect::OneOf(vec![
                    double(),
                    Expect::YearMonthInterval,
                    Expect::DayTimeInterval,
                ])]),
                ResultType::Fixed(DataType::Double),
                Nullable::Always,
            ),
        )
        .shown("SIGNUM")
        .aliases(&["sign"]),
        entry(
            "isnan",
            one(&["expr"]),
            data(
                each(vec![Expect::OneOf(vec![
                    double(),
                    Expect::Exact(DataType::Float),
                ])]),
                ResultType::Fixed(DataType::Boolean),
                Nullable::Never,
            ),
        ),
        entry(
            "bin",
            one(&["expr"]),
            data(
                each(vec![Expect::Exact(DataType::Long)]),
                ResultType::Fixed(DataType::string()),
                Nullable::Arguments,
            ),
        ),
        entry(
            "conv",
            one(&["num", "from_base", "to_base"]),
            data(
                each(vec![
                    Expect::String,
                    Expect::Exact(DataType::Integer),
                    Expect::Exact(DataType::Integer),
                ]),
                ResultType::Argument(0),
                Nullable::Always,
            ),
        ),
        entry(
            "getbit",
            one(&["expr", "pos"]),
            data(
                each(vec![Expect::Integral, Expect::Exact(DataType::Integer)]),
                ResultType::Fixed(DataType::Byte),
                Nullable::Arguments,
            ),
        )
        .aliases(&["bit_get"]),
        entry(
            "e",
            one(&[]),
            data(
                each(vec![]),
                ResultType::Fixed(DataType::Double),
                Nullable::Never,
            ),
        )
        .shown("E"),
        entry(
            "pi",
            one(&[]),
            data(
                each(vec![]),
                ResultType::Fixed(DataType::Double),
                Nullable::Never,
            ),
        )
        .shown("PI"),
        entry(
            "abs",
            one(&["expr"]),
            data(
                each(vec![Expect::OneOf(vec![
                    Expect::Numeric,
                    Expect::DayTimeInterval,
                    Expect::YearMonthInterval,
                ])]),
                ResultType::Argument(0),
                Nullable::Arguments,
            ),
        )
        .fails(Failure::WITH_ANSI),
    ]
}

pub(crate) fn rounding_entries() -> Vec<Entry> {
    vec![
        entry(
            "round",
            counts(&["expr", "scale"], 1),
            function("round", round_rule, None),
        )
        .fails(Failure::ALWAYS),
        entry(
            "bround",
            counts(&["expr", "scale"], 1),
            function("bround", bround_rule, None),
        )
        .fails(Failure::ALWAYS),
        entry(
            "ceil",
            counts(&["expr", "scale"], 1),
            function("ceil", ceil_rule, None),
        )
        .shown("CEIL")
        .aliases(&["ceiling"]),
        entry(
            "floor",
            counts(&["expr", "scale"], 1),
            function("floor", floor_rule, None),
        )
        .shown("FLOOR"),
    ]
}
