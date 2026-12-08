pub(crate) const NOT_FOLDABLE: &[&str] = &[
    "to_binary",
    "to_date",
    "to_time",
    "to_timestamp",
    "to_timestamp_ltz",
    "to_timestamp_ntz",
    "try_to_binary",
    "try_to_date",
    "try_to_time",
    "try_to_timestamp",
];

pub(crate) const NULL_INTOLERANT: &[&str] = &[
    "bigint",
    "binary",
    "boolean",
    "date",
    "decimal",
    "double",
    "float",
    "int",
    "smallint",
    "string",
    "timestamp",
    "tinyint",
    "to_number",
    "try_to_number",
];
