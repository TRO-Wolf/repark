use repark_function_api::{Bound, Facet, Failure, Nullable, Refusal, ResultType, RuleInput};
use repark_types::DataType;

use crate::build::{Entry, counts, data, entry, function, one, unchecked};
use crate::rules::{
    to_date_rule, to_timestamp_ltz_rule, to_timestamp_ntz_rule, to_timestamp_rule,
    try_to_date_rule, try_to_timestamp_rule,
};

use crate::named::{Target, named_cast};

fn boolean_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Boolean)
}

fn tinyint_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Byte)
}

fn smallint_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Short)
}

fn int_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Integer)
}

fn bigint_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Long)
}

fn float_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Float)
}

fn double_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Double)
}

fn decimal_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Decimal)
}

fn string_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::String)
}

fn binary_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Binary)
}

fn date_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Date)
}

fn timestamp_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    named_cast(input, Target::Timestamp)
}

fn parse(name: &'static str, rule: repark_function_api::ResolveFn) -> Entry {
    entry(name, counts(&["str", "fmt"], 1), function(name, rule, None))
}

pub(crate) fn entries() -> Vec<Entry> {
    vec![
        entry(
            "boolean",
            one(&["expr"]),
            function("boolean", boolean_rule, None),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "tinyint",
            one(&["expr"]),
            function("tinyint", tinyint_rule, None),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "smallint",
            one(&["expr"]),
            function("smallint", smallint_rule, None),
        )
        .fails(Failure::WITH_ANSI),
        entry("int", one(&["expr"]), function("int", int_rule, None)).fails(Failure::WITH_ANSI),
        entry(
            "bigint",
            one(&["expr"]),
            function("bigint", bigint_rule, None),
        )
        .fails(Failure::WITH_ANSI),
        entry("float", one(&["expr"]), function("float", float_rule, None))
            .fails(Failure::WITH_ANSI),
        entry(
            "double",
            one(&["expr"]),
            function("double", double_rule, None),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "decimal",
            one(&["expr"]),
            function("decimal", decimal_rule, None),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "string",
            one(&["expr"]),
            function("string", string_rule, None),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "binary",
            one(&["expr"]),
            function("binary", binary_rule, None),
        )
        .fails(Failure::WITH_ANSI),
    ]
}

pub(crate) fn more_entries() -> Vec<Entry> {
    vec![
        entry("date", one(&["expr"]), function("date", date_rule, None)).fails(Failure::WITH_ANSI),
        entry(
            "timestamp",
            one(&["expr"]),
            function("timestamp", timestamp_rule, None),
        )
        .fails(Failure::WITH_ANSI),
        entry(
            "typeof",
            one(&["expr"]),
            data(
                unchecked(),
                ResultType::Fixed(DataType::string()),
                Nullable::Never,
            ),
        ),
        parse("to_timestamp", to_timestamp_rule).reads(Facet::TimestampType),
        parse("try_to_timestamp", try_to_timestamp_rule).reads(Facet::TimestampType),
        parse("to_timestamp_ltz", to_timestamp_ltz_rule),
        parse("to_timestamp_ntz", to_timestamp_ntz_rule),
        parse("to_date", to_date_rule),
        entry(
            "to_number",
            one(&["expr", "fmt"]),
            function("to_number", crate::number::to_number_rule, None),
        ),
        entry(
            "try_to_number",
            one(&["expr", "fmt"]),
            function("try_to_number", crate::number::try_to_number_rule, None),
        ),
        entry(
            "to_binary",
            counts(&["str", "fmt"], 1),
            function("to_binary", crate::rules::to_binary_rule, None),
        ),
        entry(
            "try_to_binary",
            counts(&["str", "fmt"], 1),
            function("try_to_binary", crate::rules::try_to_binary_rule, None),
        ),
        entry(
            "to_time",
            counts(&["str", "format"], 1),
            function("to_time", crate::rules::to_time_rule, None),
        ),
        entry(
            "try_to_time",
            counts(&["str", "format"], 1),
            function("try_to_time", crate::rules::try_to_time_rule, None),
        ),
        parse("try_to_date", try_to_date_rule),
    ]
}
