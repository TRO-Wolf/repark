use repark_function_api::{Determinism, Expect, Nullable, ResultType, Site};
use repark_types::DataType;

use crate::build::{Entry, at, counts, data, each, entry, function, one};
use crate::rules::{
    EXPECTS, convert_timezone_rule, from_unixtime_rule, make_date_rule, make_dt_interval_rule,
    make_timestamp_ltz_rule, make_timestamp_ntz_rule, make_timestamp_rule, make_ym_interval_rule,
    months_between_rule, timestamp_seconds_rule, to_unix_timestamp_rule,
    try_make_timestamp_ltz_rule, try_make_timestamp_ntz_rule, try_make_timestamp_rule,
    unix_timestamp_rule,
};
use repark_function_api::{Facet, ResolveFn, Signature};

fn stamp(name: &'static str, counts: &[usize], rule: ResolveFn) -> Entry {
    let names = ["year", "month", "day", "hour", "min", "sec", "timezone"];
    let signatures = counts
        .iter()
        .map(|count| Signature::of(names.get(..*count).unwrap_or(&names)))
        .collect();
    entry(name, signatures, function(name, rule, None))
}

fn date() -> Expect {
    Expect::Exact(DataType::Date)
}

fn timestamp() -> Expect {
    Expect::Exact(DataType::Timestamp)
}

fn typed(
    name: &'static str,
    parameters: &[&str],
    expected: Vec<Expect>,
    result: DataType,
    nullable: Nullable,
) -> Entry {
    entry(
        name,
        one(parameters),
        data(each(expected), ResultType::Fixed(result), nullable),
    )
}

fn expects(name: &'static str, expected: Expect, result: DataType) -> Entry {
    entry(
        name,
        one(&["expr"]),
        data(
            at(EXPECTS, vec![expected]),
            ResultType::Fixed(result),
            Nullable::Arguments,
        ),
    )
}

fn date_part(name: &'static str, result: DataType) -> Entry {
    typed(name, &["date"], vec![date()], result, Nullable::Arguments)
}

fn time_part(name: &'static str) -> Entry {
    entry(
        name,
        one(&["timestamp"]),
        function(name, crate::time::time_part_rule, None),
    )
}

fn shifted(name: &'static str) -> Entry {
    entry(
        name,
        one(&["start_date", "num_days"]),
        data(
            at(
                Site::Rule("date_add"),
                vec![
                    date(),
                    Expect::OneOf(vec![
                        Expect::Exact(DataType::Integer),
                        Expect::Exact(DataType::Short),
                        Expect::Exact(DataType::Byte),
                    ]),
                ],
            ),
            ResultType::Fixed(DataType::Date),
            Nullable::Arguments,
        ),
    )
}

pub(crate) fn parts() -> Vec<Entry> {
    vec![
        date_part("year", DataType::Integer),
        date_part("month", DataType::Integer),
        date_part("dayofmonth", DataType::Integer).aliases(&["day"]),
        date_part("dayofweek", DataType::Integer),
        date_part("dayofyear", DataType::Integer),
        date_part("quarter", DataType::Integer),
        date_part("weekofyear", DataType::Integer),
        date_part("weekday", DataType::Integer),
        date_part("dayname", DataType::string()),
        date_part("monthname", DataType::string()),
        date_part("last_day", DataType::Date),
        time_part("hour"),
        time_part("minute"),
        time_part("second"),
        expects("unix_micros", timestamp(), DataType::Long),
        expects("unix_millis", timestamp(), DataType::Long),
        expects("unix_seconds", timestamp(), DataType::Long),
        expects("unix_date", date(), DataType::Integer),
        expects("timestamp_micros", Expect::Integral, DataType::Timestamp),
        expects("timestamp_millis", Expect::Integral, DataType::Timestamp),
        entry(
            "timestamp_seconds",
            one(&["expr"]),
            function("timestamp_seconds", timestamp_seconds_rule, None),
        ),
    ]
}

pub(crate) fn others() -> Vec<Entry> {
    vec![
        shifted("date_add").aliases(&["dateadd"]),
        shifted("date_sub"),
        typed(
            "add_months",
            &["start_date", "num_months"],
            vec![date(), Expect::Exact(DataType::Integer)],
            DataType::Date,
            Nullable::Arguments,
        ),
        typed(
            "datediff",
            &["endDate", "startDate"],
            vec![date(), date()],
            DataType::Integer,
            Nullable::Arguments,
        )
        .aliases(&["date_diff"]),
        typed(
            "date_from_unix_date",
            &["days"],
            vec![Expect::Exact(DataType::Integer)],
            DataType::Date,
            Nullable::Arguments,
        ),
        typed(
            "next_day",
            &["start_date", "day_of_week"],
            vec![date(), Expect::String],
            DataType::Date,
            Nullable::Always,
        ),
        typed(
            "trunc",
            &["date", "fmt"],
            vec![date(), Expect::String],
            DataType::Date,
            Nullable::Always,
        ),
        typed(
            "date_trunc",
            &["fmt", "ts"],
            vec![Expect::String, timestamp()],
            DataType::Timestamp,
            Nullable::Always,
        ),
        typed(
            "date_format",
            &["timestamp", "fmt"],
            vec![timestamp(), Expect::String],
            DataType::string(),
            Nullable::Arguments,
        ),
    ]
}

pub(crate) fn converted() -> Vec<Entry> {
    vec![
        entry(
            "from_unixtime",
            counts(&["unix_time", "fmt"], 1),
            function("from_unixtime", from_unixtime_rule, None),
        ),
        entry(
            "months_between",
            counts(&["timestamp1", "timestamp2", "roundOff"], 2),
            function("months_between", months_between_rule, None),
        ),
        entry(
            "make_date",
            one(&["year", "month", "day"]),
            function("make_date", make_date_rule, None),
        ),
        entry(
            "make_ym_interval",
            counts(&["years", "months"], 0),
            function("make_ym_interval", make_ym_interval_rule, None),
        ),
        entry(
            "current_time",
            counts(&["precision"], 0),
            function("current_time", crate::time::current_time_rule, None),
        )
        .determinism(repark_function_api::Determinism::FixedPerQuery),
        entry(
            "localtimestamp",
            one(&[]),
            data(
                each(vec![]),
                ResultType::Fixed(DataType::TimestampNtz),
                Nullable::Never,
            ),
        )
        .determinism(repark_function_api::Determinism::FixedPerQuery),
        entry(
            "curdate",
            one(&[]),
            data(
                each(vec![]),
                ResultType::Fixed(DataType::Date),
                Nullable::Never,
            ),
        )
        .shown("current_date")
        .determinism(repark_function_api::Determinism::FixedPerQuery),
    ]
}

pub(crate) fn interval_entries() -> Vec<Entry> {
    vec![
        entry(
            "make_interval",
            counts(
                &["years", "months", "weeks", "days", "hours", "mins", "secs"],
                0,
            ),
            function("make_interval", crate::rules::make_interval_rule, None),
        ),
        entry(
            "try_make_interval",
            counts(
                &["years", "months", "weeks", "days", "hours", "mins", "secs"],
                0,
            ),
            function(
                "try_make_interval",
                crate::rules::try_make_interval_rule,
                None,
            ),
        ),
        entry(
            "make_dt_interval",
            counts(&["days", "hours", "mins", "secs"], 0),
            function("make_dt_interval", make_dt_interval_rule, None),
        ),
        entry(
            "unix_timestamp",
            counts(&["timeExp", "fmt"], 0),
            function("unix_timestamp", unix_timestamp_rule, None),
        )
        .determinism(Determinism::FixedPerQuery),
        entry(
            "to_unix_timestamp",
            counts(&["timeExp", "fmt"], 1),
            function("to_unix_timestamp", to_unix_timestamp_rule, None),
        ),
        typed(
            "to_utc_timestamp",
            &["timestamp", "timezone"],
            vec![timestamp(), Expect::String],
            DataType::Timestamp,
            Nullable::Arguments,
        ),
        typed(
            "from_utc_timestamp",
            &["timestamp", "timezone"],
            vec![timestamp(), Expect::String],
            DataType::Timestamp,
            Nullable::Arguments,
        ),
        entry(
            "convert_timezone",
            counts(&["sourceTz", "targetTz", "sourceTs"], 2),
            function("convert_timezone", convert_timezone_rule, None),
        ),
    ]
}

pub(crate) fn made() -> Vec<Entry> {
    vec![
        stamp("make_timestamp", &[2, 3, 6, 7], make_timestamp_rule).reads(Facet::TimestampType),
        stamp("try_make_timestamp", &[2, 3, 6, 7], try_make_timestamp_rule)
            .reads(Facet::TimestampType),
        stamp("make_timestamp_ltz", &[2, 3, 6, 7], make_timestamp_ltz_rule),
        stamp(
            "try_make_timestamp_ltz",
            &[2, 3, 6, 7],
            try_make_timestamp_ltz_rule,
        ),
        stamp("make_timestamp_ntz", &[2, 6], make_timestamp_ntz_rule),
        stamp(
            "try_make_timestamp_ntz",
            &[2, 6],
            try_make_timestamp_ntz_rule,
        ),
        entry(
            "date_part",
            one(&["field", "source"]),
            function("date_part", crate::part::date_part_rule, None),
        )
        .aliases(&["datepart"]),
        entry(
            "extract",
            one(&["field", "source"]),
            function("extract", crate::part::date_part_rule, None),
        ),
        entry(
            "time_diff",
            one(&["unit", "start", "end"]),
            function("time_diff", crate::time::time_diff_rule, None),
        ),
        entry(
            "time_trunc",
            one(&["unit", "time"]),
            function("time_trunc", crate::time::time_trunc_rule, None),
        ),
        entry(
            "make_time",
            one(&["hour", "minute", "second"]),
            function("make_time", crate::time::make_time_rule, None),
        ),
        entry(
            "current_timezone",
            one(&[]),
            data(
                each(vec![]),
                ResultType::Fixed(DataType::string()),
                Nullable::Never,
            ),
        )
        .determinism(Determinism::FixedPerQuery),
    ]
}
