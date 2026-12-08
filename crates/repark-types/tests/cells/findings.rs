use repark_error::Condition;
use repark_types::{Collation, DataType, Field, Scalar, StructValue};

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
        let left = DataType::Struct(vec![Field::new(a, DataType::Integer, true)]);
        let right = DataType::Struct(vec![Field::new(b, DataType::Integer, true)]);
        assert!(left.same_type(&right, false), "{a} vs {b}");
        assert!(
            left.equals_ignore_case_and_nullability(&right),
            "{a} vs {b}"
        );
    }
}

#[test]
fn s2_value_equality_follows_the_collation() {
    let lcase = Collation::from_name("UTF8_LCASE").expect("collation");
    let rtrim = Collation::from_name("UTF8_BINARY_RTRIM").expect("collation");
    let a = Scalar::String("a".to_string(), lcase);
    let upper = Scalar::String("A".to_string(), lcase);
    assert_eq!(a.equal_to(&upper).into_result(), Ok(Some(true)));
    assert_eq!(
        a.equal_null_safe(&upper)
            .into_result()
            .map(|v| v == Some(true)),
        Ok(true)
    );
    let padded = Scalar::String("a ".to_string(), rtrim);
    let bare = Scalar::String("a".to_string(), rtrim);
    assert_eq!(padded.equal_to(&bare).into_result(), Ok(Some(true)));
}

#[test]
fn reference_condition_names_are_stable() {
    assert_eq!(Condition::ParseSyntaxError.name(), "PARSE_SYNTAX_ERROR");
}
