use repark_function_api::Failure;

pub(crate) const MEASURED: &[(&str, Failure)] = &[
    ("encode", Failure::ALWAYS),
    ("format_string", Failure::ALWAYS),
    ("regexp_count", Failure::ALWAYS),
    ("regexp_extract", Failure::ALWAYS),
    ("regexp_extract_all", Failure::ALWAYS),
    ("regexp_instr", Failure::ALWAYS),
    ("regexp_like", Failure::ALWAYS),
    ("regexp_replace", Failure::ALWAYS),
    ("regexp_substr", Failure::ALWAYS),
    ("split", Failure::ALWAYS),
    ("split_part", Failure::ALWAYS),
    ("unbase64", Failure::ALWAYS),
    ("decode", Failure::ALWAYS),
    ("randstr", Failure::ALWAYS),
    ("elt", Failure::WITH_ANSI),
    ("raise_error", Failure::ALWAYS),
    ("aes_encrypt", Failure::ALWAYS),
    ("aes_decrypt", Failure::ALWAYS),
];
