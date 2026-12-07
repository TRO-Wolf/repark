use repark_error::Condition;
use repark_types::{
    Collation, DataType, Field, ParseOptions, Scalar, StructValue, parse_data_type, parse_ddl,
    parse_table_schema,
};

fn opts() -> ParseOptions {
    ParseOptions::default()
}

fn condition(text: &str) -> &'static str {
    parse_data_type(text, opts())
        .err()
        .map_or("OK", |e| e.condition().name())
}

#[test]
fn s1_collated_string_literal_prints_its_collation() {
    let lcase = Collation::from_name("UTF8_LCASE").expect("collation");
    assert_eq!(
        Scalar::String("abc".to_string(), lcase).sql(),
        "'abc' collate UTF8_LCASE"
    );
}

#[test]
fn s1_named_struct_prints_field_names_unescaped() {
    let fields = vec![
        Field::new("a'b", DataType::Integer, false),
        Field::new("c\\d", DataType::Integer, false),
    ];
    let value =
        StructValue::new(fields, vec![Scalar::Integer(1), Scalar::Integer(2)]).expect("struct");
    assert_eq!(
        Scalar::Struct(value).sql(),
        "NAMED_STRUCT('a'b', 1, 'c\\d', 2)"
    );
}

#[test]
fn s1_line_comment_ends_at_carriage_return() {
    let schema = parse_table_schema("a int -- c\r, b int", opts()).expect("schema");
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(
        parse_data_type("-- c\rint", opts()).ok(),
        Some(DataType::Integer)
    );
    assert!(parse_ddl("struct<a:int -- c\r>", opts()).is_ok());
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
        let left = parse_ddl(&format!("struct<`{a}`:int>"), opts()).expect("left");
        let right = parse_ddl(&format!("struct<`{b}`:int>"), opts()).expect("right");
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
fn s2_value_equality_follows_the_collation() {
    let lcase = Collation::from_name("UTF8_LCASE").expect("collation");
    let rtrim = Collation::from_name("UTF8_BINARY_RTRIM").expect("collation");
    let a = Scalar::String("a".to_string(), lcase);
    let upper = Scalar::String("A".to_string(), lcase);
    assert_eq!(a.equals_sql(&upper), Ok(Some(true)));
    assert_eq!(a.equals_null_safe(&upper), Ok(true));
    let padded = Scalar::String("a ".to_string(), rtrim);
    let bare = Scalar::String("a".to_string(), rtrim);
    assert_eq!(padded.equals_sql(&bare), Ok(Some(true)));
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
    let schema = parse_table_schema("deci-mal(10,2)comment", opts());
    assert_eq!(
        schema.err().map(|e| e.condition().name()),
        Some("PARSE_SYNTAX_ERROR")
    );
}

#[test]
fn reference_condition_names_are_stable() {
    assert_eq!(Condition::ParseSyntaxError.name(), "PARSE_SYNTAX_ERROR");
}
