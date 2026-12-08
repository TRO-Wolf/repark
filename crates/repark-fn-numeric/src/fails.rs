use repark_function_api::Failure;

pub(crate) const MEASURED: &[(&str, Failure)] = &[
    ("conv", Failure::WITH_ANSI),
    ("getbit", Failure::ALWAYS),
    ("bround", Failure::WITH_ANSI),
    ("uniform", Failure::NEVER),
    ("pmod", Failure::WITH_ANSI),
    ("mod", Failure::WITH_ANSI),
    ("assert_true", Failure::ALWAYS),
];
