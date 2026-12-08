pub const KNOWN: &[(&str, &str, &str)] = &[
    (
        "ceil floor ceiling",
        "\"funcName\": \"`CEIL`\"",
        "a declaration holds one display name: Spark prints CEIL and FLOOR in a one-argument call's name but the written name in the error for a non-literal scale",
    ),
    (
        "ceil floor ceiling",
        "\"funcName\": \"`FLOOR`\"",
        "a declaration holds one display name: Spark prints CEIL and FLOOR in a one-argument call's name but the written name in the error for a non-literal scale",
    ),
    (
        "ceil floor ceiling",
        "display CEIL, Spark ceil(",
        "a declaration holds one display name: Spark names a call with a scale ceil(x, s) and floor(x, s) but a one-argument call CEIL(x) and FLOOR(x)",
    ),
    (
        "ceil floor ceiling",
        "display FLOOR, Spark floor(",
        "a declaration holds one display name: Spark names a call with a scale ceil(x, s) and floor(x, s) but a one-argument call CEIL(x) and FLOOR(x)",
    ),
    (
        "boolean tinyint smallint int bigint float double decimal string binary date timestamp",
        ", Spark c",
        "Spark names a cast by type name after its argument; a declaration's display is the function's name",
    ),
    (
        "boolean tinyint smallint int bigint float double decimal string binary date timestamp",
        ", Spark NULL",
        "Spark names a cast by type name after its argument; a declaration's display is the function's name",
    ),
    (
        "to_time try_to_time",
        "Spark UNSUPPORTED_TIME_TYPE",
        "a mode holds no spark.sql.timeType.enabled: Spark refuses a TIME function with UNSUPPORTED_TIME_TYPE while TIME is disabled, which the dialect's settings answer before the call binds",
    ),
    (
        "time_diff time_trunc",
        "\"sqlExpr\": \"\\\"time_",
        "Spark prints the unit literal of time_diff and time_trunc unquoted in a refusal's call text",
    ),
    (
        "date_format",
        "Spark DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
        "the dialect's implicit cast takes TIME to TIMESTAMP where Spark refuses the cast; the coercion table answers it",
    ),
    (
        "date_part",
        "argument 1: Spark's tree has no leaf",
        "Spark folds date_part with a NULL field into a NULL literal of DOUBLE; the declaration keeps the call",
    ),
    (
        "ceiling",
        "\"sqlExpr\": \"\\\"ceil(",
        "a rule cannot see which alias was written: Spark prints a refused ceiling call with a scale under the written name",
    ),
    (
        "ceil floor ceiling",
        "\"expectedNum\": \"[1, 2]\"",
        "Spark's expression builder reports only its largest argument count; the declaration's counts give every count it accepts",
    ),
    (
        "try_make_timestamp_ntz make_timestamp_ntz",
        "\"expectedNum\": \"[2, 6]\"",
        "Spark's expression builder reports only its largest argument count; the declaration's counts give every count it accepts",
    ),
    (
        "array_append array_prepend array_position array_remove array_insert",
        "Spark (array float",
        "the dialect's tightest common type meets INT and FLOAT as DOUBLE under ANSI where Spark's array functions meet them as FLOAT",
    ),
    (
        "array_append array_prepend array_position array_remove array_insert",
        "Spark [\"cast (array float false)\"]",
        "the dialect's tightest common type meets INT and FLOAT as DOUBLE under ANSI where Spark's array functions meet them as FLOAT",
    ),
    (
        "array_contains",
        "Spark [\"cast (array float ",
        "the dialect's wider type without string promotion meets INT and FLOAT as DOUBLE under ANSI where Spark's array_contains meets them as FLOAT",
    ),
];

pub fn known(function: &str, problem: &str) -> Option<&'static str> {
    KNOWN
        .iter()
        .chain(KNOWN_PRINTING.iter())
        .find(|(functions, text, _)| {
            functions.split(' ').any(|name| name == function) && problem.contains(text)
        })
        .or_else(|| {
            KNOWN_EXACT
                .iter()
                .find(|(functions, text, _)| *functions == "*" && problem == *text)
        })
        .map(|(_, _, reason)| *reason)
}

pub const KNOWN_EXACT: &[(&str, &str, &str)] = &[
    (
        "*",
        "printing only: Spark prints a string literal its collation coercion cast as 'x' collate NAME",
        "Spark's collation coercion casts a string literal to the implicit collation of another argument, arrays included, before its type check and prints the literal 'x' collate NAME in the refused call; the dialect's collation step (repark-semantics-spark COLLATING) covers only its operators, so the call text keeps the written literal; every other parameter equals Spark's",
    ),
    (
        "*",
        "printing only: Spark prints a collated string type as STRING COLLATE NULL",
        "Spark prints the type of a collated string its collation coercion meets in a refused call as STRING COLLATE NULL; the types crate prints the collation's name; every other parameter equals Spark's",
    ),
    (
        "*",
        "printing only: Spark prints a collated string type as STRING COLLATE NULL; Spark prints a string literal its collation coercion cast as 'x' collate NAME",
        "both printing differences of a collated call, as the two classes above say; every other parameter equals Spark's",
    ),
];

pub const KNOWN_PRINTING: &[(&str, &str, &str)] = &[
    (
        "locate position startswith",
        ", Spark INDETERMINATE_COLLATION_IN_EXPRESSION",
        "Spark's collation coercion finds two implicit collations (an array of collated strings and a plain string column) and refuses before the type check; the dialect's collation step (repark-semantics-spark) does not cover these functions, so the family's type check refuses first",
    ),
    (
        "from_json",
        "Spark entries",
        "a declaration holds one display name: Spark names a from_json call whose schema is a map entries",
    ),
    (
        "trim ltrim rtrim btrim",
        "display ",
        "a declaration holds one display name: Spark names a two-argument trim TRIM(BOTH|LEADING|TRAILING x FROM y)",
    ),
    (
        "regexp",
        "display REGEXP_LIKE, Spark REGEXP(",
        "a declaration holds one display name: Spark names a call written regexp REGEXP(...) and one written regexp_like REGEXP_LIKE(...)",
    ),
    (
        "regexp",
        "\"sqlExpr\": \"\\\"REGEXP(",
        "a declaration holds one display name: Spark prints a refused call written regexp as REGEXP(...) where the harness prints the written name",
    ),
    (
        "substr",
        "\"sqlExpr\": \"\\\"substring(",
        "a rule cannot see which alias was written: Spark prints a refused substr call, completed with its default length, under the written name",
    ),
];
