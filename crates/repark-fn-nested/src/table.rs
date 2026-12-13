use repark_function_api::{
    Expect, Facet, GeneratorShape, Kind, Nullable, Parameter, Place, ResultType, Signature,
};
use repark_types::Scalar;

use crate::build::{Entry, counts, data, each, entry, function, one, repeated};
use crate::create::{array_rule, arrays_zip_rule, map_rule, named_struct_rule};
use crate::elements::{array_append_rule, array_position_rule, slice_rule};
use crate::generate::{inline_outer_rule, inline_rule, stack_rule};
use crate::higher::{
    aggregate_rule, aggregate_variables, entry_variables, map_filter_rule, map_zip_with_rule,
    map_zip_with_variables, transform_keys_rule, transform_values_rule, zip_with_rule,
    zip_with_variables,
};
use crate::rules::{
    array_contains_rule, array_distinct_rule, array_extreme_rule, array_size_rule,
    element_variables, explode_outer_rule, explode_rule, filter_rule, map_keys_rule,
    map_values_rule, posexplode_rule, size_rule, transform_rule,
};

fn generator(outer: bool) -> Kind {
    Kind::Generator(GeneratorShape {
        outer,
        place: Place::Both,
    })
}

pub(crate) fn entries() -> Vec<Entry> {
    vec![
        entry("array", repeated(0), function("array", array_rule, None)).foldable(),
        entry("map", repeated(0), function("map", map_rule, None)).foldable(),
        entry(
            "named_struct",
            repeated(0),
            function("named_struct", named_struct_rule, None),
        )
        .foldable(),
        entry(
            "arrays_zip",
            repeated(0),
            function("arrays_zip", arrays_zip_rule, None),
        ),
        entry(
            "array_size",
            one(&["array"]),
            function("array_size", array_size_rule, None),
        ),
        entry(
            "array_max",
            one(&["array"]),
            function("array_max", array_extreme_rule, None),
        ),
        entry(
            "array_min",
            one(&["array"]),
            function("array_min", array_extreme_rule, None),
        ),
        entry(
            "array_distinct",
            one(&["array"]),
            function("array_distinct", array_distinct_rule, None),
        ),
        entry(
            "map_keys",
            one(&["map"]),
            function("map_keys", map_keys_rule, None),
        ),
        entry(
            "map_values",
            one(&["map"]),
            function("map_values", map_values_rule, None),
        ),
        entry(
            "array_append",
            one(&["array", "element"]),
            function("array_append", array_append_rule, None),
        ),
        entry(
            "array_prepend",
            one(&["array", "element"]),
            function("array_prepend", array_append_rule, None),
        ),
        entry(
            "array_position",
            one(&["array", "element"]),
            function("array_position", array_position_rule, None),
        ),
        entry(
            "slice",
            one(&["x", "start", "length"]),
            function("slice", slice_rule, None),
        ),
    ]
}

pub(crate) fn more_entries() -> Vec<Entry> {
    vec![
        entry(
            "element_at",
            one(&["array", "index"]),
            function("element_at", crate::elements::element_at_rule, None),
        ),
        entry(
            "try_element_at",
            one(&["array", "index"]),
            function("try_element_at", crate::elements::try_element_at_rule, None),
        ),
        entry(
            "array_repeat",
            one(&["element", "count"]),
            function("array_repeat", crate::rules::array_repeat_rule, None),
        ),
        entry(
            "array_compact",
            one(&["array"]),
            function("array_compact", crate::rules::array_compact_rule, None),
        ),
        entry(
            "sort_array",
            counts(&["array", "ascendingOrder"], 1),
            function("sort_array", crate::rules::sort_array_rule, None),
        ),
        entry(
            "array_sort",
            counts(&["array", "func"], 1),
            function(
                "array_sort",
                crate::rules::array_sort_rule,
                Some(crate::higher::comparator_variables),
            ),
        ),
        entry(
            "arrays_overlap",
            one(&["a1", "a2"]),
            function("arrays_overlap", crate::rules::arrays_overlap_rule, None),
        ),
        entry(
            "array_intersect",
            one(&["array1", "array2"]),
            function("array_intersect", crate::rules::array_intersect_rule, None),
        ),
        entry(
            "array_except",
            one(&["array1", "array2"]),
            function("array_except", crate::rules::array_except_rule, None),
        ),
        entry(
            "map_from_arrays",
            one(&["keys", "values"]),
            function("map_from_arrays", crate::rules::map_from_arrays_rule, None),
        ),
        entry(
            "map_entries",
            one(&["map"]),
            function("map_entries", crate::rules::map_entries_rule, None),
        ),
    ]
}

pub(crate) fn array_entries() -> Vec<Entry> {
    vec![
        entry(
            "array_remove",
            one(&["array", "element"]),
            function("array_remove", crate::elements::array_remove_rule, None),
        ),
        entry(
            "array_union",
            one(&["array1", "array2"]),
            function("array_union", crate::rules::array_union_rule, None),
        ),
        entry(
            "map_contains_key",
            one(&["map", "key"]),
            function(
                "map_contains_key",
                crate::rules::map_contains_key_rule,
                None,
            ),
        ),
        entry(
            "shuffle",
            counts(&["array", "seed"], 1),
            function("shuffle", crate::rules::shuffle_rule, None),
        )
        .determinism(repark_function_api::Determinism::PerRow),
        entry(
            "sequence",
            counts(&["start", "stop", "step"], 2),
            function("sequence", crate::sequence::sequence_rule, None),
        ),
        entry(
            "get",
            one(&["array", "index"]),
            function("get", crate::elements::get_rule, None),
        ),
        entry(
            "array_insert",
            one(&["x", "pos", "val"]),
            function("array_insert", crate::elements::array_insert_rule, None),
        ),
        entry(
            "array_join",
            counts(&["array", "delimiter", "nullReplacement"], 2),
            function("array_join", crate::elements::array_join_rule, None),
        ),
        entry("size", one(&["expr"]), function("size", size_rule, None))
            .reads(Facet::LegacySizeOfNull)
            .aliases(&["cardinality"]),
        entry(
            "reverse",
            one(&["expr"]),
            data(
                each(vec![Expect::OneOf(vec![Expect::String, Expect::Array])]),
                ResultType::Argument(0),
                Nullable::Arguments,
            ),
        ),
        entry(
            "array_contains",
            one(&["array", "value"]),
            function("array_contains", array_contains_rule, None),
        ),
    ]
}

pub(crate) fn generated() -> Vec<Entry> {
    vec![
        entry(
            "explode",
            one(&["collection"]),
            function("explode", explode_rule, None),
        )
        .kind(generator(false))
        .named(),
        entry(
            "explode_outer",
            one(&["collection"]),
            function("explode_outer", explode_outer_rule, None),
        )
        .kind(generator(true))
        .shown("explode")
        .named(),
        entry(
            "posexplode",
            one(&["collection"]),
            function("posexplode", posexplode_rule, None),
        )
        .kind(generator(false))
        .named(),
        entry(
            "posexplode_outer",
            one(&["collection"]),
            function(
                "posexplode_outer",
                crate::rules::posexplode_outer_rule,
                None,
            ),
        )
        .kind(generator(true))
        .shown("posexplode")
        .named(),
        entry(
            "inline",
            one(&["input"]),
            function("inline", inline_rule, None),
        )
        .kind(generator(false))
        .named(),
        entry(
            "inline_outer",
            one(&["input"]),
            function("inline_outer", inline_outer_rule, None),
        )
        .kind(generator(true))
        .shown("inline")
        .named(),
        entry("stack", repeated(0), function("stack", stack_rule, None)).kind(generator(false)),
    ]
}

pub(crate) fn higher_order() -> Vec<Entry> {
    vec![
        entry(
            "transform",
            one(&["expr", "func"]),
            function("transform", transform_rule, Some(element_variables)),
        ),
        entry(
            "exists",
            one(&["expr", "pred"]),
            function(
                "exists",
                crate::rules::predicate_rule,
                Some(crate::rules::element_only_variables),
            ),
        ),
        entry(
            "forall",
            one(&["expr", "pred"]),
            function(
                "forall",
                crate::rules::predicate_rule,
                Some(crate::rules::element_only_variables),
            ),
        ),
        entry(
            "filter",
            one(&["expr", "func"]),
            function("filter", filter_rule, Some(element_variables)),
        ),
        aggregate("aggregate"),
        aggregate("reduce"),
        entry(
            "zip_with",
            one(&["left", "right", "func"]),
            function("zip_with", zip_with_rule, Some(zip_with_variables)),
        ),
        entry(
            "map_filter",
            one(&["expr", "func"]),
            function("map_filter", map_filter_rule, Some(entry_variables)),
        ),
        entry(
            "transform_values",
            one(&["expr", "func"]),
            function(
                "transform_values",
                transform_values_rule,
                Some(entry_variables),
            ),
        ),
        entry(
            "transform_keys",
            one(&["expr", "func"]),
            function("transform_keys", transform_keys_rule, Some(entry_variables)),
        ),
        entry(
            "map_zip_with",
            one(&["map1", "map2", "function"]),
            function(
                "map_zip_with",
                map_zip_with_rule,
                Some(map_zip_with_variables),
            ),
        ),
    ]
}

fn aggregate(name: &'static str) -> Entry {
    entry(
        name,
        counts(&["expr", "start", "merge", "finish"], 3),
        function(name, aggregate_rule, Some(aggregate_variables)),
    )
}

pub(crate) fn family_entries() -> Vec<Entry> {
    vec![entry(
        "approx_top_k_estimate",
        vec![Signature {
            parameters: vec![
                Parameter::required("state"),
                Parameter::optional("k", Scalar::Integer(5)),
            ],
            repeated: None,
        }],
        function(
            "approx_top_k_estimate",
            crate::sketch::approx_top_k_estimate_rule,
            None,
        ),
    )]
}
