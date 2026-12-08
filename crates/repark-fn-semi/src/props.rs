pub(crate) const NOT_FOLDABLE: &[&str] = &[
    "parse_url",
    "try_parse_url",
    "try_url_decode",
    "url_decode",
    "url_encode",
];

pub(crate) const NULL_INTOLERANT: &[&str] = &[
    "from_csv",
    "from_json",
    "from_xml",
    "json_tuple",
    "to_csv",
    "to_xml",
];
