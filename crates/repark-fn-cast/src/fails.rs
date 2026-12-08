use repark_function_api::Failure;

pub(crate) const MEASURED: &[(&str, Failure)] = &[
    ("to_date", Failure::ALWAYS),
    ("to_timestamp", Failure::ALWAYS),
    ("to_timestamp_ltz", Failure::ALWAYS),
    ("to_timestamp_ntz", Failure::ALWAYS),
    ("try_to_date", Failure::ALWAYS),
    ("try_to_timestamp", Failure::ALWAYS),
    ("to_binary", Failure::ALWAYS),
    ("binary", Failure::NEVER),
    ("string", Failure::NEVER),
    ("to_time", Failure::ALWAYS),
    ("try_to_time", Failure::NEVER),
    ("to_number", Failure::ALWAYS),
    ("try_to_number", Failure::NEVER),
];
