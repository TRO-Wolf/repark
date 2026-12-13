use repark_function_api::{Expect, Nullable, ResultType, Site};
use repark_types::{Collation, DataType, Scalar};

use crate::build::{Entry, at, counts, data, each, entry, function, one, optional};
use crate::rules::{
    btrim_rule, contains_rule, endswith_rule, find_in_set_rule, format_string_rule, instr_rule,
    levenshtein_rule, locate_rule, lpad_rule, ltrim_rule, regexp_count_rule,
    regexp_extract_all_rule, regexp_extract_rule, regexp_instr_rule, regexp_like_rule,
    regexp_replace_rule, regexp_substr_rule, replace_rule, rpad_rule, rtrim_rule, split_part_rule,
    split_rule, startswith_rule, substring_index_rule, substring_rule, translate_rule, trim_rule,
    uuid_rule,
};

fn string() -> DataType {
    DataType::string()
}

fn text(value: &str) -> Scalar {
    Scalar::String(value.to_string(), Collation::utf8_binary())
}

fn int() -> Expect {
    Expect::Exact(DataType::Integer)
}

fn binary() -> Expect {
    Expect::Exact(DataType::Binary)
}

fn typed(
    name: &'static str,
    parameters: &[&str],
    expected: Vec<Expect>,
    result: ResultType,
    nullable: Nullable,
) -> Entry {
    entry(
        name,
        one(parameters),
        data(each(expected), result, nullable),
    )
}

fn same_string(name: &'static str) -> Entry {
    typed(
        name,
        &["str"],
        vec![Expect::String],
        ResultType::Argument(0),
        Nullable::Arguments,
    )
}

pub(crate) fn plain_entries() -> Vec<Entry> {
    vec![
        same_string("upper").aliases(&["ucase"]),
        same_string("lower").aliases(&["lcase"]),
        same_string("initcap"),
        typed(
            "length",
            &["expr"],
            vec![Expect::OneOf(vec![Expect::String, binary()])],
            ResultType::Fixed(DataType::Integer),
            Nullable::Arguments,
        )
        .aliases(&["len", "char_length", "character_length"]),
        typed(
            "md5",
            &["expr"],
            vec![binary()],
            ResultType::Fixed(string()),
            Nullable::Arguments,
        ),
        typed(
            "ascii",
            &["str"],
            vec![Expect::String],
            ResultType::Fixed(DataType::Integer),
            Nullable::Arguments,
        ),
        typed(
            "base64",
            &["bin"],
            vec![binary()],
            ResultType::Fixed(string()),
            Nullable::Arguments,
        ),
        typed(
            "unbase64",
            &["str"],
            vec![Expect::String],
            ResultType::Fixed(DataType::Binary),
            Nullable::Arguments,
        ),
        typed(
            "repeat",
            &["str", "n"],
            vec![Expect::String, int()],
            ResultType::Argument(0),
            Nullable::Arguments,
        ),
        typed(
            "luhn_check",
            &["str"],
            vec![Expect::String],
            ResultType::Fixed(DataType::Boolean),
            Nullable::Always,
        ),
        typed(
            "encode",
            &["str", "charset"],
            vec![Expect::String, Expect::String],
            ResultType::Fixed(DataType::Binary),
            Nullable::Always,
        ),
    ]
}

pub(crate) fn matching_entries() -> Vec<Entry> {
    vec![
        entry(
            "left",
            one(&["str", "len"]),
            data(
                each(vec![
                    Expect::OneOf(vec![Expect::String, Expect::Exact(DataType::Binary)]),
                    Expect::Exact(DataType::Integer),
                ]),
                ResultType::Argument(0),
                Nullable::Arguments,
            ),
        ),
        entry(
            "right",
            one(&["str", "len"]),
            data(
                each(vec![Expect::String, Expect::Exact(DataType::Integer)]),
                ResultType::Argument(0),
                Nullable::Always,
            ),
        ),
        entry(
            "try_validate_utf8",
            one(&["str"]),
            data(
                each(vec![Expect::String]),
                ResultType::Argument(0),
                Nullable::Always,
            ),
        ),
        entry(
            "aes_encrypt",
            counts(&["input", "key", "mode", "padding", "iv", "aad"], 2),
            function("aes_encrypt", crate::joined::aes_encrypt_rule, None),
        ),
        entry(
            "aes_decrypt",
            counts(&["input", "key", "mode", "padding", "aad"], 2),
            function("aes_decrypt", crate::joined::aes_decrypt_rule, None),
        ),
        entry(
            "quote",
            one(&["str"]),
            data(
                each(vec![Expect::String]),
                ResultType::Fixed(DataType::string()),
                Nullable::Always,
            ),
        ),
        entry(
            "raise_error",
            counts(&["errorClass", "parameters"], 1),
            function("raise_error", crate::joined::raise_error_rule, None),
        ),
        entry(
            "overlay",
            optional(
                &["input", "replace", "pos", "len"],
                vec![Scalar::Integer(-1)],
            ),
            function("overlay", crate::rules::overlay_rule, None),
        ),
        entry(
            "concat_ws",
            crate::build::repeated(1),
            function("concat_ws", crate::joined::concat_ws_rule, None),
        ),
        entry(
            "elt",
            crate::build::repeated(2),
            function("elt", crate::joined::elt_rule, None),
        ),
        entry(
            "randstr",
            counts(&["length", "seed"], 1),
            function("randstr", crate::rules::randstr_rule, None),
        )
        .determinism(repark_function_api::Determinism::PerRow),
    ]
}

pub(crate) fn joined_entries() -> Vec<Entry> {
    vec![
        entry(
            "decode",
            crate::build::repeated(2),
            function("decode", crate::rules::decode_rule, None),
        ),
        entry(
            "contains",
            one(&["left", "right"]),
            function("contains", contains_rule, None),
        ),
        entry(
            "startswith",
            one(&["left", "right"]),
            function("startswith", startswith_rule, None),
        ),
        entry(
            "endswith",
            one(&["left", "right"]),
            function("endswith", endswith_rule, None),
        ),
        entry(
            "split_part",
            one(&["str", "delimiter", "partNum"]),
            function("split_part", split_part_rule, None),
        ),
        entry(
            "replace",
            optional(&["str", "search", "replace"], vec![text("")]),
            function("replace", replace_rule, None),
        ),
        entry(
            "mask",
            optional(
                &["str", "upperChar", "lowerChar", "digitChar", "otherChar"],
                vec![
                    text("X"),
                    text("x"),
                    text("n"),
                    Scalar::Null(DataType::string()),
                ],
            ),
            function("mask", crate::joined::mask_rule, None),
        )
        .named(),
    ]
}

pub(crate) fn more_entries() -> Vec<Entry> {
    vec![
        entry(
            "trim",
            counts(&["str", "trimStr"], 1),
            function("trim", trim_rule, None),
        ),
        entry(
            "btrim",
            counts(&["str", "trimStr"], 1),
            function("btrim", btrim_rule, None),
        ),
        entry(
            "ltrim",
            counts(&["str", "trimStr"], 1),
            function("ltrim", ltrim_rule, None),
        ),
        entry(
            "rtrim",
            counts(&["str", "trimStr"], 1),
            function("rtrim", rtrim_rule, None),
        ),
        entry(
            "locate",
            optional(&["substr", "str", "pos"], vec![Scalar::Integer(1)]),
            function("locate", locate_rule, None),
        )
        .aliases(&["position"]),
        entry(
            "instr",
            one(&["str", "substr"]),
            function("instr", instr_rule, None),
        ),
        entry(
            "lpad",
            counts(&["str", "len", "pad"], 2),
            function("lpad", lpad_rule, None),
        ),
        entry(
            "rpad",
            counts(&["str", "len", "pad"], 2),
            function("rpad", rpad_rule, None),
        ),
        entry(
            "regexp_replace",
            optional(
                &["str", "regexp", "rep", "position"],
                vec![Scalar::Integer(1)],
            ),
            function("regexp_replace", regexp_replace_rule, None),
        ),
        typed(
            "space",
            &["n"],
            vec![int()],
            ResultType::Fixed(string()),
            Nullable::Arguments,
        ),
        typed(
            "chr",
            &["expr"],
            vec![Expect::Exact(DataType::Long)],
            ResultType::Fixed(string()),
            Nullable::Arguments,
        )
        .aliases(&["char"]),
        typed(
            "octet_length",
            &["expr"],
            vec![Expect::OneOf(vec![Expect::String, binary()])],
            ResultType::Fixed(DataType::Integer),
            Nullable::Arguments,
        ),
        typed(
            "bit_length",
            &["expr"],
            vec![Expect::OneOf(vec![Expect::String, binary()])],
            ResultType::Fixed(DataType::Integer),
            Nullable::Arguments,
        ),
        entry(
            "substring",
            optional(&["str", "pos", "len"], vec![Scalar::Integer(i32::MAX)]),
            function("substring", substring_rule, None),
        )
        .aliases(&["substr"]),
    ]
}

fn unary(name: &'static str, expected: Expect, result: ResultType, nullable: Nullable) -> Entry {
    typed(name, &["str"], vec![expected], result, nullable)
}

pub(crate) fn extra_entries() -> Vec<Entry> {
    vec![
        unary(
            "sha1",
            binary(),
            ResultType::Fixed(string()),
            Nullable::Arguments,
        )
        .aliases(&["sha"]),
        unary(
            "crc32",
            binary(),
            ResultType::Fixed(DataType::Long),
            Nullable::Arguments,
        ),
        typed(
            "sha2",
            &["expr", "bitLength"],
            vec![binary(), int()],
            ResultType::Fixed(string()),
            Nullable::Always,
        ),
        unary(
            "is_valid_utf8",
            Expect::String,
            ResultType::Fixed(DataType::Boolean),
            Nullable::Always,
        ),
        unary(
            "validate_utf8",
            Expect::String,
            ResultType::Argument(0),
            Nullable::Always,
        ),
        unary(
            "make_valid_utf8",
            Expect::String,
            ResultType::Argument(0),
            Nullable::Always,
        ),
        entry(
            "soundex",
            one(&["str"]),
            data(
                at(
                    Site::Rule("spark.expects_input_types"),
                    vec![Expect::String],
                ),
                ResultType::Fixed(string()),
                Nullable::Arguments,
            ),
        ),
        entry(
            "format_number",
            one(&["expr", "scale"]),
            data(
                at(
                    Site::Rule("spark.expects_input_types"),
                    vec![Expect::Numeric, Expect::OneOf(vec![int(), Expect::String])],
                ),
                ResultType::Fixed(string()),
                Nullable::Always,
            ),
        ),
        entry(
            "translate",
            one(&["input", "from", "to"]),
            function("translate", translate_rule, None),
        ),
        entry(
            "substring_index",
            one(&["str", "delim", "count"]),
            function("substring_index", substring_index_rule, None),
        ),
        entry(
            "find_in_set",
            one(&["str", "str_array"]),
            function("find_in_set", find_in_set_rule, None),
        ),
        entry(
            "levenshtein",
            counts(&["str1", "str2", "threshold"], 2),
            function("levenshtein", levenshtein_rule, None),
        ),
        entry(
            "format_string",
            crate::build::repeated(1),
            function("format_string", format_string_rule, None),
        )
        .aliases(&["printf"]),
        entry(
            "uuid",
            counts(&["seed"], 0),
            function("uuid", uuid_rule, None),
        )
        .determinism(repark_function_api::Determinism::PerRow),
    ]
}

pub(crate) fn pattern_entries() -> Vec<Entry> {
    vec![
        entry(
            "split",
            optional(&["str", "regex", "limit"], vec![Scalar::Integer(-1)]),
            function("split", split_rule, None),
        ),
        entry(
            "regexp_extract",
            optional(&["str", "regexp", "idx"], vec![Scalar::Integer(1)]),
            function("regexp_extract", regexp_extract_rule, None),
        ),
        entry(
            "regexp_extract_all",
            optional(&["str", "regexp", "idx"], vec![Scalar::Integer(1)]),
            function("regexp_extract_all", regexp_extract_all_rule, None),
        ),
        entry(
            "regexp_substr",
            one(&["str", "regexp"]),
            function("regexp_substr", regexp_substr_rule, None),
        ),
        entry(
            "regexp_count",
            one(&["str", "regexp"]),
            function("regexp_count", regexp_count_rule, None),
        ),
        entry(
            "regexp_instr",
            optional(&["str", "regexp", "idx"], vec![Scalar::Integer(0)]),
            function("regexp_instr", regexp_instr_rule, None),
        ),
        entry(
            "regexp_like",
            one(&["str", "regexp"]),
            function("regexp_like", regexp_like_rule, None),
        )
        .aliases(&["regexp"])
        .shown("REGEXP_LIKE"),
    ]
}
