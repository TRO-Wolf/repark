use repark_error::Condition;
use repark_parser_spark::{DEPTH_LIMIT, ParseOptions, parse_statement};
use repark_types::MAX_NESTING;

use super::support::{read_ddl, read_schema, read_type};

const SMALL_STACK: usize = 2 << 20;

fn on_small_stack(work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("thread")
        .join()
        .expect("no overflow and no panic");
}

fn text(kind: &str, depth: usize) -> String {
    let (open, close) = match kind {
        "array" => ("array<", ">"),
        "map" => ("map<int,", ">"),
        _ => ("struct<a:", ">"),
    };
    format!("{}int{}", open.repeat(depth), close.repeat(depth))
}

#[test]
fn a_deep_type_text_spark_reads_is_read_on_a_small_stack() {
    on_small_stack(|| {
        let read = read_type(&text("array", MAX_NESTING), &ParseOptions::default())
            .expect("arrays at the bound");
        assert_eq!(read.nesting(), MAX_NESTING);
    });
}

const READS: [&str; 3] = [
    "every level",
    "every level, INT leaf",
    "every level, BIGINT leaf",
];

const SPARK_PAST_THE_BOUND: [(&str, usize, [&str; 3]); 13] = [
    ("array", 256, READS),
    ("array", 257, READS),
    ("array", 750, READS),
    (
        "array",
        1000,
        [
            "cold StackOverflowError, warm 1000 levels",
            "cold FAILED_TO_PARSE_TOO_COMPLEX, warm 1000 levels, INT leaf",
            "cold FAILED_TO_PARSE_TOO_COMPLEX, warm 1000 levels, BIGINT leaf",
        ],
    ),
    ("map", 256, READS),
    ("map", 257, READS),
    (
        "map",
        1000,
        ["1000 levels", "1000 levels, INT leaf", "StackOverflowError"],
    ),
    ("struct", 256, READS),
    ("struct", 257, READS),
    (
        "struct",
        1000,
        [
            "StackOverflowError",
            "FAILED_TO_PARSE_TOO_COMPLEX",
            "FAILED_TO_PARSE_TOO_COMPLEX",
        ],
    ),
    ("mixed", 256, READS),
    ("mixed", 257, READS),
    (
        "mixed",
        1000,
        [
            "StackOverflowError",
            "cold FAILED_TO_PARSE_TOO_COMPLEX, warm 1000 levels, INT leaf",
            "cold FAILED_TO_PARSE_TOO_COMPLEX, warm StackOverflowError",
        ],
    ),
];

fn shaped(kind: &str, depth: usize, leaf: &str) -> String {
    let mut built = leaf.to_string();
    for level in 0..depth {
        let shape = if kind == "mixed" {
            ["array", "struct", "map"][level % 3]
        } else {
            kind
        };
        built = match shape {
            "array" => format!("array<{built}>"),
            "struct" => format!("struct<a:{built}>"),
            _ => format!("map<int,{built}>"),
        };
    }
    built
}

fn ours(kind: &str, depth: usize) -> [Result<(), Condition>; 3] {
    let options = ParseOptions::default();
    let (narrow, wide) = (shaped(kind, depth, "int"), shaped(kind, depth, "bigint"));
    let read = read_type(&narrow, &options).map(|read| {
        assert_eq!(read.nesting(), depth, "{kind} {depth}");
    });
    let converted = format!("SELECT CAST(NULL AS {narrow}) AS c");
    let common = format!(
        "SELECT CASE WHEN a IS NULL THEN b ELSE a END AS r FROM \
         (SELECT CAST(NULL AS {narrow}) AS a, CAST(NULL AS {wide}) AS b)"
    );
    [
        read,
        parse_statement(&converted, &options).map(|_| ()),
        parse_statement(&common, &options).map(|_| ()),
    ]
    .map(|found| found.map_err(|error| error.condition()))
}

#[test]
fn a_type_spark_reads_past_256_levels_is_refused_divergence() {
    on_small_stack(|| {
        for (kind, depth, spark) in SPARK_PAST_THE_BOUND {
            let expected = match (depth, kind) {
                (..=256, _) => Ok(()),
                (1000, "map" | "struct" | "mixed") => Err(Condition::FailedToParseTooComplex),
                _ => Err(Condition::ReparkTypeNestingTooDeep),
            };
            for (found, spark) in ours(kind, depth).into_iter().zip(spark) {
                assert_eq!(
                    found, expected,
                    "{kind} {depth}: Spark 4.1.2 answers {spark}"
                );
            }
        }
    });
}

#[test]
fn the_readers_refuse_past_the_parser_bound_on_a_small_stack() {
    on_small_stack(|| {
        let options = ParseOptions::default();
        for kind in ["array", "map", "struct"] {
            let past = text(kind, DEPTH_LIMIT);
            for refused in [
                read_type(&past, &options).err(),
                read_ddl(&past, &options).err(),
                read_schema(&format!("c {past}"), &options).err(),
            ] {
                assert_eq!(
                    refused.map(|e| e.condition()),
                    Some(Condition::FailedToParseTooComplex),
                    "{kind}"
                );
            }
        }
    });
}
