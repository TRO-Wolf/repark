use repark_parser_spark::ParseOptions;
use repark_types::DataType;

use super::support::{read_ddl, read_schema, read_type};

fn opts() -> ParseOptions {
    ParseOptions::default()
}

fn condition(text: &str) -> &'static str {
    read_type(text, &opts())
        .err()
        .map_or("OK", |e| e.condition().name())
}

#[test]
fn s1_line_comment_ends_at_carriage_return() {
    let schema = read_schema("a int -- c\r, b int", &opts()).expect("schema");
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(
        read_type("-- c\rint", &opts()).ok(),
        Some(DataType::Integer)
    );
    assert!(read_ddl("struct<a:int -- c\r>", &opts()).is_ok());
}

#[test]
fn s1_case_insensitive_names_follow_java_equals_ignore_case() {
    let pairs = [
        ("ı", "I"),
        ("İ", "i"),
        ("ſ", "s"),
        ("ς", "σ"),
        ("ΑΣ", "ασ"),
        ("µ", "μ"),
        ("ϑ", "θ"),
    ];
    for (a, b) in pairs {
        let left = read_ddl(&format!("struct<`{a}`:int>"), &opts()).expect("left");
        let right = read_ddl(&format!("struct<`{b}`:int>"), &opts()).expect("right");
        assert!(left.same_type(&right, false), "{a} vs {b}");
        assert!(
            left.equals_ignore_case_and_nullability(&right),
            "{a} vs {b}"
        );
    }
}

#[test]
fn s2_comment_only_text_is_a_syntax_error() {
    for text in ["/**/", "/* */ /* */", "-- only", "--\r\n", "-- c\u{b}int"] {
        assert_eq!(condition(text), "PARSE_SYNTAX_ERROR", "{text:?}");
    }
}

#[test]
fn s2_non_letter_alphabetic_identifier_is_a_syntax_error() {
    for text in [
        "struct<aⅫ:int>",
        "struct<〇:int>",
        "struct<ⓐ:int>",
        "struct<aँ:int>",
    ] {
        assert_eq!(condition(text), "PARSE_SYNTAX_ERROR", "{text}");
    }
}

#[test]
fn s2_decimal_scale_over_precision_is_checked_first() {
    for text in ["decimal(39,40)", "decimal(100,101)"] {
        assert_eq!(condition(text), "_LEGACY_ERROR_TEMP_1228", "{text}");
    }
}

#[test]
fn s2_syntax_error_before_an_unclosed_comment_wins() {
    for text in ["map<* /* x", "int, /* x", "* /* x", "struct<a int,, /* x"] {
        assert_eq!(condition(text), "PARSE_SYNTAX_ERROR", "{text}");
    }
}

#[test]
fn s2_dashed_name_without_a_type_is_a_syntax_error() {
    assert_eq!(condition("struct<a-b>"), "PARSE_SYNTAX_ERROR");
    let schema = read_schema("deci-mal(10,2)comment", &opts());
    assert_eq!(
        schema.err().map(|e| e.condition().name()),
        Some("PARSE_SYNTAX_ERROR")
    );
}
