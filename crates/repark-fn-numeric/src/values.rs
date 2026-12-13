use repark_function_api::{
    Arguments, Bound, DataRule, Expect, Nullable, Parameter, Refusal, ResultType, RuleInput,
    Signature, Site,
};
use repark_types::{DataType, Scalar};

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

const EXPECTS: Site = Site::Rule("spark.expects_input_types");

fn optional_third(first: &str, second: &str, third: &str, default: Scalar) -> Vec<Signature> {
    vec![Signature {
        parameters: vec![
            Parameter::required(first),
            Parameter::required(second),
            Parameter::optional(third, default),
        ],
        repeated: None,
    }]
}

fn expects_binary(input: &RuleInput<'_>, mut expected: Vec<Expect>) -> Result<Bound, Refusal> {
    expected.truncate(input.arguments.len());
    DataRule {
        arguments: at(EXPECTS, expected),
        result: ResultType::Fixed(DataType::Binary),
        nullable: Nullable::Arguments,
    }
    .resolve(input)
}

fn theta_union_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    expects_binary(
        input,
        vec![
            Expect::Exact(DataType::Binary),
            Expect::Exact(DataType::Binary),
            Expect::Exact(DataType::Integer),
        ],
    )
}

fn hll_union_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    expects_binary(
        input,
        vec![
            Expect::Exact(DataType::Binary),
            Expect::Exact(DataType::Binary),
            Expect::Exact(DataType::Boolean),
        ],
    )
}

fn sketch_estimate(name: &'static str) -> Entry {
    entry(
        name,
        one(&["expr"]),
        data(
            at(EXPECTS, vec![Expect::Exact(DataType::Binary)]),
            ResultType::Fixed(DataType::Long),
            Nullable::Arguments,
        ),
    )
}

fn binary_sketch_pair(name: &'static str) -> Entry {
    entry(
        name,
        one(&["first", "second"]),
        data(
            at(
                EXPECTS,
                vec![
                    Expect::Exact(DataType::Binary),
                    Expect::Exact(DataType::Binary),
                ],
            ),
            ResultType::Fixed(DataType::Binary),
            Nullable::Arguments,
        ),
    )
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
        sketch_estimate("theta_sketch_estimate"),
        entry(
            "theta_union",
            optional_third("first", "second", "lgNomEntries", Scalar::Integer(12)),
            function("theta_union", theta_union_rule, None),
        ),
        binary_sketch_pair("theta_intersection"),
        binary_sketch_pair("theta_difference"),
        sketch_estimate("hll_sketch_estimate"),
        entry(
            "hll_union",
            optional_third(
                "first",
                "second",
                "allowDifferentLgConfigK",
                Scalar::Boolean(false),
            ),
            function("hll_union", hll_union_rule, None),
        ),
        kll_unary("kll_sketch_get_n_bigint", DataType::Long),
        kll_unary("kll_sketch_get_n_float", DataType::Long),
        kll_unary("kll_sketch_get_n_double", DataType::Long),
        kll_unary("kll_sketch_to_string_bigint", DataType::string()),
        kll_unary("kll_sketch_to_string_float", DataType::string()),
        kll_unary("kll_sketch_to_string_double", DataType::string()),
        kll_merge("kll_sketch_merge_bigint"),
        kll_merge("kll_sketch_merge_float"),
        kll_merge("kll_sketch_merge_double"),
        kll_lookup(
            "kll_sketch_get_quantile_bigint",
            crate::sketch::kll_get_quantile_bigint_rule,
        ),
        kll_lookup(
            "kll_sketch_get_quantile_float",
            crate::sketch::kll_get_quantile_float_rule,
        ),
        kll_lookup(
            "kll_sketch_get_quantile_double",
            crate::sketch::kll_get_quantile_double_rule,
        ),
        kll_lookup(
            "kll_sketch_get_rank_bigint",
            crate::sketch::kll_get_rank_bigint_rule,
        ),
        kll_lookup(
            "kll_sketch_get_rank_float",
            crate::sketch::kll_get_rank_float_rule,
        ),
        kll_lookup(
            "kll_sketch_get_rank_double",
            crate::sketch::kll_get_rank_double_rule,
        ),
    ]
}

fn kll_unary(name: &'static str, result: DataType) -> Entry {
    entry(
        name,
        one(&["expr"]),
        data(
            each(vec![Expect::Exact(DataType::Binary)]),
            ResultType::Fixed(result),
            Nullable::Arguments,
        ),
    )
}

fn kll_merge(name: &'static str) -> Entry {
    entry(
        name,
        one(&["left", "right"]),
        data(
            each(vec![
                Expect::Exact(DataType::Binary),
                Expect::Exact(DataType::Binary),
            ]),
            ResultType::Fixed(DataType::Binary),
            Nullable::Arguments,
        ),
    )
}

fn kll_lookup(name: &'static str, rule: repark_function_api::ResolveFn) -> Entry {
    entry(name, one(&["left", "right"]), function(name, rule, None))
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
