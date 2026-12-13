use std::collections::BTreeMap;

use repark_testkit::stored::Typed;

use crate::cells::{Ours, type_text};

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
        "percentile_approx",
        "has the type \"ARRAY<INT>\". SQLSTATE: 42K09, Spark DATATYPE_MISMATCH.NON_FOLDABLE_INPUT",
        LEGACY_ARRAY,
    ),
    (
        "percentile_approx",
        "has the type \"ARRAY<INT>\". SQLSTATE: 42K09, Spark typed (array ",
        LEGACY_ARRAY,
    ),
    (
        "percentile_approx",
        "has the type \"ARRAY<DECIMAL(2,2)>\". SQLSTATE: 42K09, Spark typed (array ",
        LEGACY_ARRAY,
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

const LEGACY_ARRAY: &str = "the dialect does not cast an ARRAY<INT> or ARRAY<DECIMAL> without null elements to ARRAY<DOUBLE> under legacy coercion, where Spark does: Spark refuses the column as not foldable and types the literal array";

type Holds = fn(&str, &str, &str) -> bool;

pub const KNOWN_PARAMETER: &[(&str, &str, Holds, &str)] = &[
    (
        "try_sum try_avg",
        "expectedNum",
        one_against_two,
        "Spark's message counts the constructor that takes the evaluation mode, which SQL cannot call; Spark and the declaration take one argument",
    ),
    (
        "mode",
        "expectedNum",
        mode_zero_against_all,
        "Spark's Mode expression builder reports only its zero-argument WITHIN GROUP overload; SQL and the declaration also accept one or two arguments",
    ),
    (
        "approx_percentile",
        "sqlExpr",
        written_alias,
        "a rule cannot see which alias was written: Spark prints a refused approx_percentile call under the written name",
    ),
];

fn one_against_two(mine: &str, spark: &str, declared: &str) -> bool {
    mine == "1" && spark == "[1, 2]" && declared == "1"
}

fn mode_zero_against_all(mine: &str, spark: &str, declared: &str) -> bool {
    mine == "[0, 1, 2]" && spark == "0" && declared == "[0, 1, 2]"
}

fn written_alias(mine: &str, spark: &str, _declared: &str) -> bool {
    mine.strip_prefix("\"percentile_approx(")
        .is_some_and(|rest| spark.strip_prefix("\"approx_percentile(") == Some(rest))
}

pub fn parameter_class(
    function: &str,
    declared: &str,
    answer: &Typed,
    found: &Ours,
) -> Option<&'static str> {
    let (
        Typed::Refused {
            condition,
            parameters,
        },
        Ours::Refused(error),
    ) = (answer, found)
    else {
        return None;
    };
    if error.condition().name() != condition {
        return None;
    }
    let mine: BTreeMap<String, String> = error
        .parameters()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    let spark: BTreeMap<String, String> = parameters.iter().cloned().collect();
    KNOWN_PARAMETER
        .iter()
        .find(|(functions, differing, holds, _)| {
            functions.split(' ').any(|name| name == function)
                && mine.keys().eq(spark.keys())
                && mine.iter().all(|(key, value)| {
                    let theirs = spark.get(key).map_or("", String::as_str);
                    if key == differing {
                        holds(value, theirs, declared)
                    } else {
                        value == theirs
                    }
                })
        })
        .map(|(_, _, _, reason)| *reason)
}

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Way {
    Accepts,
    Refuses,
    ErrorText,
    Answers,
}

impl Way {
    #[must_use]
    pub fn kind(self) -> &'static str {
        match self {
            Way::Accepts => "the engine accepts where Spark refuses",
            Way::Refuses => "the engine refuses where Spark answers",
            Way::ErrorText => "error text",
            Way::Answers => "the engine answers another type",
        }
    }

    #[must_use]
    pub fn field(self) -> &'static str {
        match self {
            Way::Accepts | Way::Refuses => "outcome",
            Way::ErrorText => "condition and parameters",
            Way::Answers => "data type",
        }
    }
}

pub struct Recorded {
    pub name: &'static str,
    pub way: Way,
    pub cells: &'static [&'static str],
    pub ansi: Option<bool>,
    pub ours: &'static [&'static str],
    pub spark: &'static [&'static str],
    pub count: usize,
    pub reason: &'static str,
}

pub const RECORDED: &[Recorded] = &[
    Recorded {
        name: "S1-3 lag(x, -2147483648) under ANSI",
        way: Way::Accepts,
        cells: &["v2.o.10", "v2.o.28"],
        ansi: Some(true),
        ours: &["bound"],
        spark: &["ARITHMETIC_OVERFLOW"],
        count: 28,
        reason: "Spark's Lag negates its offset when the call is built and the negation overflows under ANSI; the declaration reads the offset's type, not its value",
    },
    Recorded {
        name: "S1-3 lag(x, -2147483648, default) under ANSI, a default of another type",
        way: Way::ErrorText,
        cells: &["v2.o.28"],
        ansi: Some(true),
        ours: &["DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"],
        spark: &["ARITHMETIC_OVERFLOW"],
        count: 4,
        reason: "Spark's offset overflow raises before the type check of the default; the declaration checks the default first",
    },
    Recorded {
        name: "S1-4 approx_count_distinct with an invalid relative error",
        way: Way::Accepts,
        cells: &["v2.o.119", "v2.o.122", "v2.o.132"],
        ansi: None,
        ours: &["bound"],
        spark: &["FAILED_FUNCTION_CALL"],
        count: 96,
        reason: "Spark's HyperLogLogPlusPlus requires a precision of at least 4 when the call is prepared; the declaration does not read the relative error's value",
    },
    Recorded {
        name: "S1-5 rank, dense_rank and percent_rank with an argument",
        way: Way::Refuses,
        cells: &["v2.o.74", "v2.o.76", "v2.o.78"],
        ansi: None,
        ours: &["WRONG_NUM_ARGS.WITHOUT_SUGGESTION"],
        spark: &["int", "double"],
        count: 96,
        reason: "Spark's window resolution replaces the children of a rank-like function with the window's order, so an argument is accepted and ignored; the declaration takes no argument",
    },
    Recorded {
        name: "S1-9 round and bround with a scale string holding DEL, under ANSI",
        way: Way::Refuses,
        cells: &[
            "f2.round.del.0",
            "f2.round.del.1",
            "f2.bround.del.0",
            "f2.bround.del.1",
        ],
        ansi: Some(true),
        ours: &["CAST_INVALID_INPUT"],
        spark: &["(decimal 11 2)"],
        count: 4,
        reason: "Spark's string to INT cast trims ISO control characters (0x7F included); the scale reader trims only characters up to the space",
    },
    Recorded {
        name: "S1-9 round and bround with a scale string holding DEL, legacy",
        way: Way::Answers,
        cells: &[
            "f2.round.del.0",
            "f2.round.del.1",
            "f2.bround.del.0",
            "f2.bround.del.1",
        ],
        ansi: Some(false),
        ours: &["(decimal 9 0)"],
        spark: &["(decimal 11 2)"],
        count: 4,
        reason: "Spark's string to INT cast trims ISO control characters (0x7F included); the scale reader trims only characters up to the space and reads a NULL scale",
    },
    Recorded {
        name: "S2-1 ntile(CAST(NULL AS INT))",
        way: Way::ErrorText,
        cells: &["f2.ntile.null"],
        ansi: None,
        ours: &["DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"],
        spark: &["DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE"],
        count: 4,
        reason: "Spark reads a NULL bucket count as 0 and refuses its range; the declaration refuses the NULL literal's type",
    },
    Recorded {
        name: "S2-2 lag(x, true)",
        way: Way::ErrorText,
        cells: &["v2.o.7"],
        ansi: None,
        ours: &["DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"],
        spark: &["FAILED_FUNCTION_CALL"],
        count: 32,
        reason: "Spark fails to negate a BOOLEAN offset when the call is built; the declaration refuses the offset's type",
    },
    Recorded {
        name: "S2-3 try and modulo arithmetic over one non-numeric type",
        way: Way::ErrorText,
        cells: &[
            "v2.n.115", "v2.n.116", "v2.t.118", "v2.t.122", "v2.t.126", "v2.t.150", "v2.t.154",
            "v2.t.158", "v2.t.162",
        ],
        ansi: None,
        ours: &["DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES"],
        spark: &["DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE"],
        count: 184,
        reason: "Spark checks the operand type of two equal non-numeric types and names the wrong type; the declaration names the pair",
    },
    Recorded {
        name: "S2-4 to_number(x, column)",
        way: Way::ErrorText,
        cells: &["v2.o.288"],
        ansi: None,
        ours: &["DATATYPE_MISMATCH.NON_FOLDABLE_INPUT"],
        spark: &["DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"],
        count: 2,
        reason: "Spark checks the format's type before its foldability over a non-string input; the declaration checks foldability first",
    },
];

fn output_type(output: &repark_function_api::Output) -> Option<&repark_types::DataType> {
    match output {
        repark_function_api::Output::Value { data_type, .. } => Some(data_type),
        repark_function_api::Output::Columns(columns) => columns.first().map(|c| &c.data_type),
    }
}

fn ours_key(way: Way, found: &Ours) -> String {
    match found {
        Ours::Bound { .. } if way == Way::Accepts => "bound".to_string(),
        Ours::Bound { output, .. } => output_type(output).map(type_text).unwrap_or_default(),
        Ours::Refused(error) => error.condition().name().to_string(),
    }
}

fn spark_key(answer: &Typed) -> String {
    match answer {
        Typed::Typed { data_type, .. } => type_text(data_type),
        Typed::Refused { condition, .. } => condition.clone(),
        Typed::Unheld(_) => String::new(),
    }
}

fn shape_holds(way: Way, answer: &Typed, found: &Ours, rest: &dyn Fn(&Typed) -> bool) -> bool {
    match (way, answer, found) {
        (Way::Accepts, Typed::Refused { .. }, Ours::Bound { .. })
        | (Way::Refuses, Typed::Typed { .. }, Ours::Refused(_))
        | (Way::ErrorText, Typed::Refused { .. }, Ours::Refused(_)) => true,
        (
            Way::Answers,
            Typed::Typed {
                tree,
                nullable,
                name,
                ..
            },
            Ours::Bound { output, .. },
        ) => output_type(output).is_some_and(|data_type| {
            rest(&Typed::Typed {
                tree: tree.clone(),
                data_type: data_type.clone(),
                nullable: *nullable,
                name: name.clone(),
            })
        }),
        _ => false,
    }
}

pub fn recorded(
    id: &str,
    ansi: bool,
    answer: &Typed,
    found: &Ours,
    rest: &dyn Fn(&Typed) -> bool,
) -> Option<&'static str> {
    RECORDED
        .iter()
        .find(|entry| {
            entry.cells.contains(&id)
                && entry.ansi.is_none_or(|mode| mode == ansi)
                && entry.ours.contains(&ours_key(entry.way, found).as_str())
                && entry.spark.contains(&spark_key(answer).as_str())
                && shape_holds(entry.way, answer, found, rest)
        })
        .map(|entry| entry.name)
}

pub fn recorded_problems(known: &std::collections::BTreeMap<&'static str, usize>) -> Vec<String> {
    RECORDED
        .iter()
        .filter_map(|entry| {
            let found = known.get(entry.name).copied().unwrap_or(0);
            (found != entry.count).then(|| {
                format!(
                    "{} ({}, field {}): {found} cell-modes hold it, the entry pins {} ({})",
                    entry.name,
                    entry.way.kind(),
                    entry.way.field(),
                    entry.count,
                    entry.reason
                )
            })
        })
        .collect()
}
