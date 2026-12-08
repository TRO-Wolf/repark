use repark_function_api::Failure;

pub(crate) const MEASURED: &[(&str, Failure)] = &[
    ("slice", Failure::ALWAYS),
    ("element_at", Failure::ALWAYS),
    ("try_element_at", Failure::ALWAYS),
    ("array_insert", Failure::ALWAYS),
    ("sequence", Failure::ALWAYS),
    ("map_from_arrays", Failure::ALWAYS),
];
