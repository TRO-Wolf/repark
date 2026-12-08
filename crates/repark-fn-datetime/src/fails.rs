use repark_function_api::Failure;

pub(crate) const MEASURED: &[(&str, Failure)] = &[
    ("convert_timezone", Failure::ALWAYS),
    ("date_format", Failure::ALWAYS),
    ("from_unixtime", Failure::ALWAYS),
    ("from_utc_timestamp", Failure::ALWAYS),
    ("make_date", Failure::WITH_ANSI),
    ("make_timestamp", Failure::WITH_ANSI),
    ("make_timestamp_ltz", Failure::WITH_ANSI),
    ("make_timestamp_ntz", Failure::WITH_ANSI),
    ("next_day", Failure::WITH_ANSI),
    ("to_unix_timestamp", Failure::ALWAYS),
    ("to_utc_timestamp", Failure::ALWAYS),
    ("unix_timestamp", Failure::ALWAYS),
    ("time_diff", Failure::ALWAYS),
    ("time_trunc", Failure::ALWAYS),
    ("make_time", Failure::ALWAYS),
];
