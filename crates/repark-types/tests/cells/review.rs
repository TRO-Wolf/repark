use repark_error::Condition;
use repark_error::text::{print_value, read_value};
use repark_types::{
    ArrayValue, CalendarIntervalValue, Collation, DataType, Equality, Field, FieldId, MapValue,
    Metadata, MetadataValue, Scalar, Schema, StructValue,
};

use crate::support::{Table, metadata, parse_json, report};

const METADATA: &str = include_str!("../fixtures/metadata_equality.tsv");
const PAIRS: &str = include_str!("../fixtures/review_value_pairs.tsv");

fn one_field(field: &Field) -> Scalar {
    Scalar::Struct(StructValue::new(vec![field.clone()], vec![Scalar::Integer(1)]).expect("struct"))
}

fn all_equal(a: &Scalar, b: &Scalar) -> bool {
    [a.equal_to(b), a.equal_null_safe(b), a.same_group(b)]
        == [Equality::Equal, Equality::Equal, Equality::Equal]
}

fn int_map(pairs: &[(i32, i32)]) -> Scalar {
    let entries = pairs
        .iter()
        .map(|(k, v)| (Scalar::Integer(*k), Scalar::Integer(*v)))
        .collect();
    Scalar::Map(MapValue::new(DataType::Integer, DataType::Integer, false, entries).expect("map"))
}

fn refusal(answer: Equality) -> Condition {
    match answer {
        Equality::NotComparable(error) => error.condition(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn s1_1_values_whose_types_differ_only_in_ignored_facts_are_equal() {
    let base = one_field(&Field::new("a", DataType::Integer, true));
    for field in [
        Field::new("a", DataType::Integer, false),
        Field::new("A", DataType::Integer, true),
        Field::new("b", DataType::Integer, true),
        Field::new("a", DataType::Integer, true).with_comment("x"),
        Field::new("a", DataType::Integer, true).with_id(FieldId::new(7)),
    ] {
        let other = one_field(&field);
        assert!(all_equal(&base, &other), "{field:?}");
        assert!(!base.is_identical(&other), "{field:?}");
    }
    let one = |contains_null: bool| {
        Scalar::Array(
            ArrayValue::new(DataType::Integer, contains_null, vec![Scalar::Integer(1)])
                .expect("array"),
        )
    };
    assert!(all_equal(&one(false), &one(true)));
    assert!(!one(false).is_identical(&one(true)));
}

#[test]
fn s1_2_maps_and_calendar_intervals_are_refused_by_equals_and_grouped_as_spark_groups() {
    let (m1, m2) = (int_map(&[(1, 2), (3, 4)]), int_map(&[(3, 4), (1, 2)]));
    for answer in [m1.equal_to(&m2), m1.equal_null_safe(&m2)] {
        assert_eq!(
            refusal(answer),
            Condition::DatatypeMismatchInvalidOrderingType
        );
    }
    assert_eq!(m1.same_group(&m2), Equality::Equal);
    assert_eq!(
        m1.same_group(&int_map(&[(3, 4), (1, 5)])),
        Equality::Unequal
    );
    assert!(!m1.is_identical(&m2));
    let wrap = |map: Scalar| {
        let field = Field::new("m", map.data_type(), false);
        Scalar::Struct(StructValue::new(vec![field], vec![map]).expect("struct"))
    };
    assert_eq!(
        wrap(m1.clone()).same_group(&wrap(m2.clone())),
        Equality::Equal
    );
    let interval = |months, days| {
        Scalar::CalendarInterval(CalendarIntervalValue {
            months,
            days,
            micros: 0,
        })
    };
    let (month, thirty) = (interval(1, 0), interval(0, 30));
    assert_eq!(
        refusal(month.equal_to(&month)),
        Condition::DatatypeMismatchInvalidOrderingType
    );
    assert_eq!(month.same_group(&thirty), Equality::Unequal);
    assert_eq!(month.same_group(&interval(1, 0)), Equality::Equal);
    let variant = Scalar::Null(DataType::Variant);
    assert_eq!(
        refusal(variant.equal_to(&variant)),
        Condition::DatatypeMismatchInvalidOrderingType
    );
    assert_eq!(
        refusal(variant.same_group(&variant)),
        Condition::GroupExpressionTypeIsNotOrderable
    );
}

#[test]
fn s2_1_and_s2_2_maps_refuse_with_spark_conditions_and_build_under_every_collation() {
    let duplicate = MapValue::new(
        DataType::Integer,
        DataType::Integer,
        false,
        vec![
            (Scalar::Integer(1), Scalar::Integer(2)),
            (Scalar::Integer(1), Scalar::Integer(3)),
        ],
    )
    .expect_err("duplicate");
    assert_eq!(
        duplicate.message(),
        "[DUPLICATED_MAP_KEY] Duplicate map key 1 was found, please check the input data.\nIf you want to remove the duplicated keys, you can set \"spark.sql.mapKeyDedupPolicy\" to \"LAST_WIN\" so that the key inserted at last takes precedence. SQLSTATE: 23505"
    );
    let null_key = MapValue::new(
        DataType::Integer,
        DataType::Integer,
        false,
        vec![(Scalar::Null(DataType::Integer), Scalar::Integer(2))],
    )
    .expect_err("null key");
    assert_eq!(
        null_key.message(),
        "[NULL_MAP_KEY] Cannot use null as map key. SQLSTATE: 2200E"
    );
    for name in ["UNICODE_CI", "UNICODE", "en_CI_AI"] {
        let collation = Collation::from_name(name).expect("collation");
        let keys = |a: &str, b: &str| {
            MapValue::new(
                DataType::String(collation),
                DataType::Integer,
                false,
                vec![
                    (Scalar::String(a.to_string(), collation), Scalar::Integer(1)),
                    (Scalar::String(b.to_string(), collation), Scalar::Integer(2)),
                ],
            )
        };
        assert!(keys("a", "b").is_ok(), "{name}");
        assert!(keys("a", "a").is_err(), "{name}");
    }
}

#[test]
fn s1_6_metadata_numbers_compare_as_spark_metadata_does() {
    let table = Table::parse(METADATA);
    let typed = |metadata: Metadata| {
        DataType::Struct(vec![
            Field::new("a", DataType::Integer, true)
                .with_metadata(metadata)
                .expect("no comment"),
        ])
    };
    let nan = || Metadata::new().with("x", MetadataValue::Double(f64::NAN));
    let nan_array = |bits: u64| {
        let item = MetadataValue::Double(f64::from_bits(bits));
        Metadata::new().with("x", MetadataValue::Array(vec![item]))
    };
    let built = |text: &str| match text {
        "putDouble(x, NaN)" => nan(),
        "putDoubleArray(x, [bits 7ff8000000000001])" => nan_array(0x7ff8_0000_0000_0001),
        "putDoubleArray(x, [bits 7ff8000000000000])" => nan_array(0x7ff8_0000_0000_0000),
        "putMetadata(m, putDouble(x, NaN))" => {
            Metadata::new().with("m", MetadataValue::Metadata(nan()))
        }
        json => metadata(&parse_json(json)),
    };
    for row in &table.rows {
        let case = table.cell(row, "case");
        let spark = table.cell(row, "equals") == "true";
        let left = typed(built(table.cell(row, "left")));
        let ours = match table.cell(row, "right") {
            "the same object" => left.equals_ignore_field_ids(&left),
            right => left.equals_ignore_field_ids(&typed(built(right))),
        };
        assert_eq!(ours, spark, "{case}");
        let bits = [
            "null",
            "arr_empty",
            "nan_twice",
            "nested_nan",
            "arr_str",
            "arr_bool",
            "nan_same_object",
        ];
        if table.cell(row, "right") != "the same object" {
            let other = typed(built(table.cell(row, "right")));
            assert_eq!(left.equals_exact(&other), bits.contains(&case), "{case}");
        }
    }
    assert_eq!(table.rows.len(), 20);
}

#[test]
fn s2_3_and_s3_5_exact_identity_is_bits_and_the_whole_type() {
    let (signalling, quiet) = (f32::from_bits(0x7f80_0001), f32::from_bits(0x7fc0_0001));
    let (x, y) = (Scalar::Float(signalling), Scalar::Float(quiet));
    assert!(!x.is_identical(&y) && x != y);
    assert_eq!(x.equal_null_safe(&y), Equality::Equal);
    let back: Scalar = read_value(&print_value(&x).expect("a stored text")).expect("read back");
    assert!(matches!(back, Scalar::Float(f) if f.to_bits() == 0x7f80_0001));
    let (d0, d1) = (Scalar::Double(0.0), Scalar::Double(-0.0));
    assert!(!d0.is_identical(&d1));
    assert_eq!(d0.equal_null_safe(&d1), Equality::Equal);
    let plain = one_field(&Field::new("a", DataType::Integer, true));
    let with_id = one_field(&Field::new("a", DataType::Integer, true).with_id(FieldId::new(7)));
    assert!(!plain.is_identical(&with_id) && plain != with_id);
    assert_eq!(plain.equal_to(&with_id), Equality::Equal);
}

#[test]
fn s3_3_the_stored_reader_reads_only_what_it_writes() {
    for text in [
        "(double 1e400)",
        "(float 1e40)",
        "(float nan:00000001)",
        "(float nan:7FC00000)",
        "(float -nan)",
        "(double nan:0000000000000001)",
        "(double NaN)",
        "(double +inf)",
        "(int +5)",
        "(int -0)",
        "(int 007)",
        "(long 1_000)",
        "(decimal 05 2 1)",
        "(date +1)",
        "\"\\u{000000000000000041}\"",
        "(binary \"FF\")",
        "(string \"x\" \"UTF8_BINARY\")",
        "(string \"x\" \"utf8_lcase\")",
        "(string \"x\" \"UNICODE_CS_AS\")",
        "(varchar 0 \"   \")",
        "(char 0 \"  \")",
        "(char 3 \"ab   \")",
        "(char 3 \"ab\")",
        "(time 6 +0)",
        "(calendar_interval 1 01 0)",
    ] {
        assert!(read_value::<Scalar>(text).is_err(), "{text}");
    }
    for text in [
        "(metadata [(entry \"a\" null) (entry \"a\" true)])",
        "(long +1)",
    ] {
        assert!(read_value::<MetadataValue>(text).is_err(), "{text}");
    }
    assert!(read_value::<Field>("(field \"a\" int true :metadata [])").is_err());
    for text in [
        "(decimal 0 0 0)",
        "(varchar 2147483647 \"a\")",
        "(char 3 \"ab \")",
        "(float nan:7f800001)",
        "(float -0.0)",
        "(double nan:fff0000000000005)",
        "(string \"x\" \"UTF8_LCASE\")",
        "(string \"x\" \"UNICODE_CI_AI_RTRIM\")",
        "(binary \"00ff\")",
        "(null (geography -))",
        "true",
    ] {
        let value: Scalar = read_value(text).unwrap_or_else(|e| panic!("{text}: {e}"));
        assert_eq!(print_value(&value).expect("a stored text").trim(), text);
    }
    let schema: Schema = read_value(
        "[(field \"a\" int true :metadata [(entry \"a\" (long 1)) (entry \"b\" (double 1.0))])]",
    )
    .expect("schema");
    assert_eq!(
        print_value(&schema).expect("a stored text").trim(),
        "[(field \"a\" int true :metadata [(entry \"a\" (long 1)) (entry \"b\" (double 1.0))])]"
    );
}

#[test]
fn the_second_review_value_pairs_compare_as_spark() {
    let table = Table::parse(PAIRS);
    let mut failures = Vec::new();
    let mut undecided = 0;
    for row in &table.rows {
        let read =
            |name: &str| read_value::<Scalar>(table.cell(row, name)).expect("a stored value");
        let (a, b) = (read("left"), read("right"));
        let answers = [
            (a.equal_to(&b), table.cell(row, "equals")),
            (a.equal_null_safe(&b), table.cell(row, "null_safe")),
        ];
        for (ours, spark) in answers {
            let agrees = match (&ours, spark) {
                (Equality::Equal, "true") | (Equality::Unequal, "false") => true,
                (Equality::Undecided(_), "true" | "false") => {
                    undecided += 1;
                    true
                }
                (Equality::NotComparable(error), text) => {
                    text.strip_prefix("ERR:") == Some(error.condition().name())
                }
                _ => false,
            };
            if !agrees {
                failures.push(format!(
                    "{} ours {ours:?} spark {spark}",
                    table.cell(row, "id")
                ));
            }
        }
    }
    assert!(undecided > 0);
    report("second review value pairs", 2 * table.rows.len(), &failures);
}
