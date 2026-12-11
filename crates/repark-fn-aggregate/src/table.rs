use repark_function_api::{
    AggregateShape, Arguments, Bound, DataRule, Expect, Frame, Kind, Nullable, Parameter, Refusal,
    ResultType, RuleInput, Signature, Site, WindowShape, WithinGroup,
};
use repark_types::{DataType, Scalar};

use crate::build::{Entry, at, counts, data, each, entry, function, one};
use crate::rules::{
    any_value_rule, approx_count_distinct_rule, avg_rule, count_rule, extremum_rule, first_rule,
    lag_rule, last_rule, sum_rule,
};

fn aggregate() -> Kind {
    Kind::Aggregate(AggregateShape {
        distinct: true,
        filter: true,
        ignore_nulls: false,
        within_group: WithinGroup::Forbidden,
    })
}

fn window() -> Kind {
    Kind::Window(WindowShape {
        ignore_nulls: false,
        order_required: true,
        frame: Frame::Fixed,
    })
}

fn nulls_ignored(kind: Kind) -> Kind {
    match kind {
        Kind::Aggregate(shape) => Kind::Aggregate(AggregateShape {
            ignore_nulls: true,
            ..shape
        }),
        Kind::Window(shape) => Kind::Window(WindowShape {
            ignore_nulls: true,
            ..shape
        }),
        Kind::Scalar | Kind::Generator(_) => kind,
    }
}

fn statistic(name: &'static str) -> Entry {
    entry(
        name,
        one(&["expr"]),
        data(
            each(vec![Expect::Exact(DataType::Double)]),
            ResultType::Fixed(DataType::Double),
            Nullable::Always,
        ),
    )
    .kind(aggregate())
}

fn typed(
    name: &'static str,
    expected: Vec<Expect>,
    result: ResultType,
    nullable: Nullable,
) -> Entry {
    let names = ["expr", "other"];
    entry(
        name,
        one(names.get(..expected.len()).unwrap_or(&names)),
        data(each(expected), result, nullable),
    )
    .kind(aggregate())
}

fn boolean(name: &'static str) -> Entry {
    typed(
        name,
        vec![Expect::Exact(DataType::Boolean)],
        ResultType::Fixed(DataType::Boolean),
        Nullable::Always,
    )
}

fn paired(name: &'static str) -> Entry {
    typed(
        name,
        vec![
            Expect::Exact(DataType::Double),
            Expect::Exact(DataType::Double),
        ],
        ResultType::Fixed(DataType::Double),
        Nullable::Always,
    )
}

fn ranking(name: &'static str, shown: &'static str, result: DataType) -> Entry {
    let entry = entry(
        name,
        one(&[]),
        data(each(vec![]), ResultType::Fixed(result), Nullable::Never),
    )
    .kind(window());
    if shown == name {
        entry
    } else {
        entry.shown(shown)
    }
}

pub(crate) fn more_entries() -> Vec<Entry> {
    let mut entries = vec![
        entry(
            "max_by",
            one(&["x", "y"]),
            function("max_by", crate::rules::by_rule, None),
        )
        .kind(aggregate()),
        entry(
            "min_by",
            one(&["x", "y"]),
            function("min_by", crate::rules::by_rule, None),
        )
        .kind(aggregate()),
        entry(
            "median",
            one(&["col"]),
            function("median", crate::rules::median_rule, None),
        )
        .kind(aggregate()),
        ranking("rank", "RANK", DataType::Integer),
        ranking("dense_rank", "DENSE_RANK", DataType::Integer),
        ranking("percent_rank", "PERCENT_RANK", DataType::Double),
        ranking("cume_dist", "cume_dist", DataType::Double),
        entry(
            "ntile",
            counts(&["buckets"], 0),
            function("ntile", crate::rules::ntile_rule, None),
        )
        .kind(window()),
        entry(
            "lead",
            counts(&["input", "offset", "default", "ignoreNulls"], 0),
            function("lead", crate::rules::lead_rule, None),
        )
        .kind(nulls_ignored(window())),
        statistic("variance").aliases(&["var_samp"]),
        statistic("var_pop"),
        statistic("stddev_pop"),
        statistic("kurtosis"),
        statistic("skewness"),
        paired("corr"),
        paired("covar_pop"),
        paired("covar_samp"),
        boolean("bool_and").aliases(&["every"]),
        boolean("bool_or").aliases(&["any", "some"]),
        typed(
            "count_if",
            vec![Expect::Exact(DataType::Boolean)],
            ResultType::Fixed(DataType::Long),
            Nullable::Never,
        ),
        entry(
            "approx_count_distinct",
            counts(&["expr", "relativeSD"], 1),
            function("approx_count_distinct", approx_count_distinct_rule, None),
        )
        .kind(aggregate()),
        typed(
            "bit_and",
            vec![Expect::Integral],
            ResultType::Argument(0),
            Nullable::Always,
        ),
        typed(
            "bit_or",
            vec![Expect::Integral],
            ResultType::Argument(0),
            Nullable::Always,
        ),
        typed(
            "bit_xor",
            vec![Expect::Integral],
            ResultType::Argument(0),
            Nullable::Always,
        ),
        entry(
            "last",
            counts(&["expr", "isIgnoreNull"], 1),
            function("last", last_rule, None),
        )
        .aliases(&["last_value"])
        .kind(nulls_ignored(aggregate())),
        entry(
            "any_value",
            counts(&["expr", "isIgnoreNull"], 1),
            function("any_value", any_value_rule, None),
        )
        .kind(nulls_ignored(aggregate())),
    ];
    entries.extend(foldable_entries());
    entries
}

fn foldable_entries() -> Vec<Entry> {
    vec![
        entry(
            "percentile_approx",
            vec![Signature {
                parameters: vec![
                    Parameter::required("col"),
                    Parameter::required("percentage"),
                    Parameter::optional("accuracy", Scalar::Integer(10_000)),
                ],
                repeated: None,
            }],
            function(
                "percentile_approx",
                crate::foldable::percentile_approx_rule,
                None,
            ),
        )
        .aliases(&["approx_percentile"])
        .kind(aggregate()),
        entry(
            "histogram_numeric",
            one(&["expr", "nb"]),
            function(
                "histogram_numeric",
                crate::foldable::histogram_numeric_rule,
                None,
            ),
        )
        .kind(aggregate()),
        entry(
            "nth_value",
            counts(&["input", "offset", "ignoreNulls"], 2),
            function("nth_value", crate::foldable::nth_value_rule, None),
        )
        .kind(Kind::Window(WindowShape {
            ignore_nulls: true,
            order_required: false,
            frame: Frame::Any,
        })),
    ]
}

pub(crate) fn entries() -> Vec<Entry> {
    vec![
        entry("sum", one(&["expr"]), function("sum", sum_rule, None)).kind(aggregate()),
        entry("avg", one(&["expr"]), function("avg", avg_rule, None))
            .aliases(&["mean"])
            .kind(aggregate()),
        entry(
            "try_sum",
            one(&["expr"]),
            function("try_sum", sum_rule, None),
        )
        .kind(aggregate()),
        entry(
            "try_avg",
            one(&["expr"]),
            function("try_avg", avg_rule, None),
        )
        .kind(aggregate()),
        entry(
            "count",
            vec![Signature::repeated(&[], 0)],
            function("count", count_rule, None),
        )
        .kind(aggregate()),
        entry("min", one(&["expr"]), function("min", extremum_rule, None)).kind(aggregate()),
        entry("max", one(&["expr"]), function("max", extremum_rule, None)).kind(aggregate()),
        entry(
            "collect_list",
            one(&["expr"]),
            data(
                crate::build::unchecked(),
                ResultType::ArrayOf {
                    argument: 0,
                    contains_null: false,
                },
                Nullable::Never,
            ),
        )
        .aliases(&["array_agg"])
        .kind(aggregate()),
        entry(
            "collect_set",
            one(&["expr"]),
            function("collect_set", crate::rules::collect_set_rule, None),
        )
        .kind(aggregate()),
        entry(
            "first",
            counts(&["expr", "isIgnoreNull"], 1),
            function("first", first_rule, None),
        )
        .aliases(&["first_value"])
        .kind(nulls_ignored(aggregate())),
        statistic("stddev").aliases(&["std", "stddev_samp"]),
        entry(
            "lag",
            counts(&["input", "offset", "default", "ignoreNulls"], 0),
            function("lag", lag_rule, None),
        )
        .kind(nulls_ignored(window())),
        entry(
            "row_number",
            one(&[]),
            data(
                each(vec![]),
                ResultType::Fixed(DataType::Integer),
                Nullable::Never,
            ),
        )
        .kind(window()),
    ]
}

fn averaged(name: &'static str, rule: repark_function_api::ResolveFn) -> Entry {
    entry(name, one(&["y", "x"]), function(name, rule, None)).kind(aggregate())
}

fn bitmap_merged(name: &'static str) -> Entry {
    entry(
        name,
        one(&["child"]),
        data(
            Arguments::Each {
                expected: vec![Expect::Exact(DataType::Binary)],
                repeated: None,
                site: None,
            },
            ResultType::Fixed(DataType::Binary),
            Nullable::Never,
        ),
    )
    .kind(aggregate())
}

const EXPECTS: Site = Site::Rule("spark.expects_input_types");

fn optional_second(first: &str, second: &str, default: Scalar) -> Vec<Signature> {
    vec![Signature {
        parameters: vec![
            Parameter::required(first),
            Parameter::optional(second, default),
        ],
        repeated: None,
    }]
}

fn expects_binary(input: &RuleInput<'_>, mut expected: Vec<Expect>) -> Result<Bound, Refusal> {
    expected.truncate(input.arguments.len());
    DataRule {
        arguments: at(EXPECTS, expected),
        result: ResultType::Fixed(DataType::Binary),
        nullable: Nullable::Never,
    }
    .resolve(input)
}

fn theta_sketch_agg_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    expects_binary(
        input,
        vec![
            Expect::OneOf(vec![
                Expect::Exact(DataType::array(DataType::Integer, true)),
                Expect::Exact(DataType::array(DataType::Long, true)),
                Expect::Exact(DataType::Binary),
                Expect::Exact(DataType::Double),
                Expect::Exact(DataType::Float),
                Expect::Exact(DataType::Integer),
                Expect::Exact(DataType::Long),
                Expect::String,
            ]),
            Expect::Exact(DataType::Integer),
        ],
    )
}

fn theta_union_agg_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    expects_binary(
        input,
        vec![
            Expect::Exact(DataType::Binary),
            Expect::Exact(DataType::Integer),
        ],
    )
}

fn hll_sketch_agg_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    expects_binary(
        input,
        vec![
            Expect::OneOf(vec![
                Expect::Exact(DataType::Integer),
                Expect::Exact(DataType::Long),
                Expect::String,
                Expect::Exact(DataType::Binary),
            ]),
            Expect::Exact(DataType::Integer),
        ],
    )
}

fn hll_union_agg_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    expects_binary(
        input,
        vec![
            Expect::Exact(DataType::Binary),
            Expect::Exact(DataType::Boolean),
        ],
    )
}

fn kll_agg(name: &'static str, rule: repark_function_api::ResolveFn) -> Entry {
    entry(name, counts(&["child", "k"], 1), function(name, rule, None)).kind(aggregate())
}

pub(crate) fn sketch_entries() -> Vec<Entry> {
    vec![
        kll_agg(
            "kll_sketch_agg_bigint",
            crate::sketch::kll_sketch_agg_bigint_rule,
        ),
        kll_agg(
            "kll_sketch_agg_float",
            crate::sketch::kll_sketch_agg_float_rule,
        ),
        kll_agg(
            "kll_sketch_agg_double",
            crate::sketch::kll_sketch_agg_double_rule,
        ),
        kll_agg("kll_merge_agg_bigint", crate::sketch::kll_merge_agg_rule),
        kll_agg("kll_merge_agg_float", crate::sketch::kll_merge_agg_rule),
        kll_agg("kll_merge_agg_double", crate::sketch::kll_merge_agg_rule),
        entry(
            "approx_top_k",
            vec![Signature {
                parameters: vec![
                    Parameter::required("expr"),
                    Parameter::optional("k", Scalar::Integer(5)),
                    Parameter::optional("maxItemsTracked", Scalar::Integer(10_000)),
                ],
                repeated: None,
            }],
            function("approx_top_k", crate::sketch::approx_top_k_rule, None),
        )
        .kind(aggregate()),
        entry(
            "approx_top_k_accumulate",
            vec![Signature {
                parameters: vec![
                    Parameter::required("expr"),
                    Parameter::optional("maxItemsTracked", Scalar::Integer(10_000)),
                ],
                repeated: None,
            }],
            function(
                "approx_top_k_accumulate",
                crate::sketch::approx_top_k_accumulate_rule,
                None,
            ),
        )
        .kind(aggregate()),
        entry(
            "approx_top_k_combine",
            counts(&["state", "maxItemsTracked"], 1),
            function(
                "approx_top_k_combine",
                crate::sketch::approx_top_k_combine_rule,
                None,
            ),
        )
        .kind(aggregate()),
    ]
}

pub(crate) fn family_entries() -> Vec<Entry> {
    vec![
        typed(
            "regr_count",
            vec![Expect::Numeric, Expect::Numeric],
            ResultType::Fixed(DataType::Long),
            Nullable::Never,
        ),
        averaged("regr_avgx", crate::regression::regr_avgx_rule),
        averaged("regr_avgy", crate::regression::regr_avgy_rule),
        paired("regr_sxx"),
        paired("regr_syy"),
        paired("regr_sxy"),
        paired("regr_slope"),
        paired("regr_intercept"),
        paired("regr_r2"),
        typed(
            "bitmap_construct_agg",
            vec![Expect::Exact(DataType::Long)],
            ResultType::Fixed(DataType::Binary),
            Nullable::Never,
        ),
        bitmap_merged("bitmap_or_agg"),
        bitmap_merged("bitmap_and_agg"),
        entry(
            "theta_sketch_agg",
            optional_second("expr", "lgNomEntries", Scalar::Integer(12)),
            function("theta_sketch_agg", theta_sketch_agg_rule, None),
        )
        .kind(aggregate()),
        entry(
            "theta_union_agg",
            optional_second("expr", "lgNomEntries", Scalar::Integer(12)),
            function("theta_union_agg", theta_union_agg_rule, None),
        )
        .kind(aggregate()),
        entry(
            "theta_intersection_agg",
            one(&["expr"]),
            data(
                at(EXPECTS, vec![Expect::Exact(DataType::Binary)]),
                ResultType::Fixed(DataType::Binary),
                Nullable::Never,
            ),
        )
        .kind(aggregate()),
        entry(
            "hll_sketch_agg",
            optional_second("expr", "lgConfigK", Scalar::Integer(12)),
            function("hll_sketch_agg", hll_sketch_agg_rule, None),
        )
        .kind(aggregate()),
        entry(
            "hll_union_agg",
            optional_second("expr", "allowDifferentLgConfigK", Scalar::Boolean(false)),
            function("hll_union_agg", hll_union_agg_rule, None),
        )
        .kind(aggregate()),
    ]
}
