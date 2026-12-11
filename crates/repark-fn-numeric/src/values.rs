use repark_function_api::{Arguments, Expect, Nullable, ResultType, Site};
use repark_types::DataType;

use crate::build::{Entry, at, counts, data, each, entry, function, one, repeated};
use crate::common::{coalesce_rule, greatest_rule, if_rule, least_rule, nvl_rule};
use crate::rules::{hex_rule, log_rule};

fn shift(name: &'static str) -> Entry {
    entry(
        name,
        one(&["base", "expr"]),
        data(
            each(vec![
                Expect::OneOf(vec![
                    Expect::Exact(DataType::Integer),
                    Expect::Exact(DataType::Long),
                ]),
                Expect::Exact(DataType::Integer),
            ]),
            ResultType::Argument(0),
            Nullable::Arguments,
        ),
    )
}

pub(crate) fn entries() -> Vec<Entry> {
    vec![
        entry(
            "coalesce",
            repeated(1),
            function("coalesce", coalesce_rule, None),
        ),
        entry(
            "greatest",
            repeated(2),
            function("greatest", greatest_rule, None),
        ),
        entry("least", repeated(2), function("least", least_rule, None)),
        entry(
            "nvl",
            one(&["expr1", "expr2"]),
            function("nvl", nvl_rule, None),
        )
        .aliases(&["ifnull"]),
        entry("hex", one(&["expr"]), function("hex", hex_rule, None)),
        entry(
            "assert_true",
            counts(&["expr", "errMsg"], 1),
            function("assert_true", crate::random::assert_true_rule, None),
        ),
        entry(
            "zeroifnull",
            one(&["input"]),
            function("zeroifnull", crate::common::zeroifnull_rule, None),
        ),
        entry(
            "nvl2",
            one(&["expr1", "expr2", "expr3"]),
            function("nvl2", crate::common::nvl2_rule, None),
        ),
        entry(
            "try_add",
            one(&["expr1", "expr2"]),
            function("try_add", crate::arith::try_add_rule, None),
        ),
        entry(
            "try_subtract",
            one(&["expr1", "expr2"]),
            function("try_subtract", crate::arith::try_subtract_rule, None),
        ),
        entry(
            "try_multiply",
            one(&["expr1", "expr2"]),
            function("try_multiply", crate::arith::try_multiply_rule, None),
        ),
        entry(
            "try_divide",
            one(&["dividend", "divisor"]),
            function("try_divide", crate::arith::try_divide_rule, None),
        ),
        entry(
            "try_mod",
            one(&["dividend", "divisor"]),
            function("try_mod", crate::arith::try_mod_rule, None),
        ),
        entry(
            "rand",
            counts(&["seed"], 0),
            function("rand", crate::random::rand_rule, None),
        )
        .aliases(&["random"])
        .determinism(repark_function_api::Determinism::PerRow),
        entry(
            "randn",
            counts(&["seed"], 0),
            function("randn", crate::random::rand_rule, None),
        )
        .determinism(repark_function_api::Determinism::PerRow),
    ]
}

pub(crate) fn more_entries() -> Vec<Entry> {
    vec![
        entry(
            "mod",
            one(&["expr1", "expr2"]),
            function("mod", crate::arith::mod_rule, None),
        ),
        entry(
            "pmod",
            one(&["expr1", "expr2"]),
            function("pmod", crate::arith::pmod_rule, None),
        ),
        entry(
            "uniform",
            counts(&["min", "max", "seed"], 2),
            function("uniform", crate::random::uniform_rule, None),
        )
        .determinism(repark_function_api::Determinism::PerRow),
        shift("shiftleft"),
        shift("shiftright"),
        shift("shiftrightunsigned"),
        entry(
            "width_bucket",
            one(&["value", "min_value", "max_value", "num_bucket"]),
            function("width_bucket", crate::rules::width_bucket_rule, None),
        ),
        entry(
            "log",
            counts(&["base", "expr"], 1),
            function("log", log_rule, None),
        )
        .shown("LOG"),
        entry(
            "unhex",
            one(&["expr"]),
            data(
                each(vec![Expect::String]),
                ResultType::Fixed(DataType::Binary),
                Nullable::Always,
            ),
        ),
        entry(
            "bit_count",
            one(&["expr"]),
            data(
                at(
                    Site::Rule("spark.expects_input_types"),
                    vec![Expect::OneOf(vec![
                        Expect::Integral,
                        Expect::Exact(DataType::Boolean),
                    ])],
                ),
                ResultType::Fixed(DataType::Integer),
                Nullable::Arguments,
            ),
        ),
        entry(
            "factorial",
            one(&["expr"]),
            data(
                each(vec![Expect::Exact(DataType::Integer)]),
                ResultType::Fixed(DataType::Long),
                Nullable::Always,
            ),
        ),
        entry(
            "if",
            one(&["expr1", "expr2", "expr3"]),
            function("if", if_rule, None),
        ),
    ]
}

pub(crate) fn family_entries() -> Vec<Entry> {
    vec![
        bitmap_position("bitmap_bucket_number"),
        bitmap_position("bitmap_bit_position"),
        entry(
            "bitmap_count",
            one(&["child"]),
            data(
                Arguments::Each {
                    expected: vec![Expect::Exact(DataType::Binary)],
                    repeated: None,
                    site: None,
                },
                ResultType::Fixed(DataType::Long),
                Nullable::Arguments,
            ),
        ),
        entry(
            "equal_null",
            one(&["left", "right"]),
            function("equal_null", crate::compare::equal_null_rule, None),
        ),
        entry(
            "nanvl",
            one(&["left", "right"]),
            function("nanvl", crate::compare::nanvl_rule, None),
        ),
    ]
}

fn bitmap_position(name: &'static str) -> Entry {
    entry(
        name,
        one(&["child"]),
        data(
            each(vec![Expect::Exact(DataType::Long)]),
            ResultType::Fixed(DataType::Long),
            Nullable::Arguments,
        ),
    )
}
