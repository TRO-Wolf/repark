use repark_error::Condition;
use repark_types::{
    ArrayValue, DataType, Equality, Field, MapValue, Metadata, MetadataValue, Scalar, StructValue,
};

fn keyed(key_type: DataType, key: Scalar) -> Scalar {
    Scalar::Map(
        MapValue::new(
            key_type,
            DataType::Integer,
            true,
            vec![(key, Scalar::Integer(1))],
        )
        .expect("map"),
    )
}

fn doubles(v: f64) -> Scalar {
    Scalar::Array(ArrayValue::new(DataType::Double, true, vec![Scalar::Double(v)]).expect("array"))
}

fn struct_of(t: DataType, v: Scalar) -> Scalar {
    Scalar::Struct(StructValue::new(vec![Field::new("k", t, true)], vec![v]).expect("struct"))
}

#[test]
fn grouping_of_maps_keyed_by_a_nested_negative_zero_is_two_groups() {
    let arr = DataType::array(DataType::Double, true);
    let a = keyed(arr.clone(), doubles(-0.0));
    let b = keyed(arr, doubles(0.0));
    assert_eq!(a.same_group(&b), Equality::Unequal);
    let st = DataType::Struct(vec![Field::new("k", DataType::Float, true)]);
    let c = keyed(st.clone(), struct_of(DataType::Float, Scalar::Float(-0.0)));
    let d = keyed(st, struct_of(DataType::Float, Scalar::Float(0.0)));
    assert_eq!(c.same_group(&d), Equality::Unequal);
    let payload = keyed(
        DataType::array(DataType::Double, true),
        doubles(f64::from_bits(0x7ff8_0000_0000_0001)),
    );
    let canonical = keyed(DataType::array(DataType::Double, true), doubles(f64::NAN));
    assert_eq!(payload.same_group(&canonical), Equality::Unequal);
}

#[test]
fn a_nested_float_key_groups_by_order_beside_a_string_of_a_non_binary_collation() {
    let lcase = DataType::String(repark_types::Collation::from_name("UTF8_LCASE").expect("lcase"));
    let pair = |v: f64| {
        let fields = vec![
            Field::new(
                "m",
                DataType::map(
                    DataType::array(DataType::Double, true),
                    DataType::Integer,
                    true,
                ),
                true,
            ),
            Field::new("s", lcase.clone(), true),
        ];
        let text = Scalar::String(
            "a".into(),
            repark_types::Collation::from_name("UTF8_LCASE").expect("lcase"),
        );
        let map = keyed(DataType::array(DataType::Double, true), doubles(v));
        Scalar::Struct(StructValue::new(fields, vec![map, text]).expect("struct"))
    };
    assert_eq!(pair(-0.0).same_group(&pair(0.0)), Equality::Equal);
}

#[test]
fn a_top_level_float_key_is_stored_as_spark_builds_it() {
    let negative = keyed(DataType::Double, Scalar::Double(-0.0));
    let positive = keyed(DataType::Double, Scalar::Double(0.0));
    assert!(negative.is_identical(&positive));
    assert_eq!(negative.sql(), "MAP(0.0D, 1)");
    assert_eq!(negative.same_group(&positive), Equality::Equal);
    let payload = keyed(
        DataType::Double,
        Scalar::Double(f64::from_bits(0xfff8_0000_0000_0001)),
    );
    assert!(payload.is_identical(&keyed(DataType::Double, Scalar::Double(f64::NAN))));
    let float = keyed(DataType::Float, Scalar::Float(-0.0));
    assert!(float.is_identical(&keyed(DataType::Float, Scalar::Float(0.0))));
    let nested = keyed(DataType::array(DataType::Double, true), doubles(-0.0));
    let Scalar::Map(map) = &nested else {
        panic!("a map");
    };
    let Scalar::Array(key) = &map.entries()[0].0 else {
        panic!("an array key");
    };
    assert_eq!(key.elements()[0].sql(), "-0.0D");
}

#[test]
fn a_map_keyed_by_a_map_or_a_variant_is_refused() {
    let inner_t = DataType::map(DataType::Integer, DataType::Integer, true);
    let inner = Scalar::Map(
        MapValue::new(
            DataType::Integer,
            DataType::Integer,
            true,
            vec![(Scalar::Integer(1), Scalar::Integer(2))],
        )
        .expect("inner"),
    );
    let built = MapValue::new(
        inner_t.clone(),
        DataType::Integer,
        true,
        vec![(inner, Scalar::Integer(1))],
    );
    let error = built.expect_err("a map key");
    assert_eq!(
        error.condition(),
        Condition::DatatypeMismatchInvalidMapKeyType
    );
    assert!(
        error
            .message()
            .contains("The key of map cannot be/contain \"MAP<INT, INT>\"")
    );
    let vt = DataType::array(DataType::Variant, true);
    let key = Scalar::Array(
        ArrayValue::new(
            DataType::Variant,
            true,
            vec![Scalar::Null(DataType::Variant)],
        )
        .expect("array"),
    );
    let built = MapValue::new(
        vt.clone(),
        DataType::Integer,
        true,
        vec![(key, Scalar::Integer(1))],
    );
    assert_eq!(
        built.expect_err("a variant key").condition(),
        Condition::DatatypeMismatchInvalidMapKeyType
    );
    let null_key = MapValue::new(
        DataType::Variant,
        DataType::Integer,
        true,
        vec![(Scalar::Null(DataType::Variant), Scalar::Integer(1))],
    );
    assert_eq!(
        null_key.expect_err("a variant key").condition(),
        Condition::DatatypeMismatchInvalidMapKeyType
    );
    assert!(MapValue::new(inner_t, DataType::Integer, true, Vec::new()).is_ok());
    assert!(MapValue::new(vt, DataType::Integer, true, Vec::new()).is_ok());
}

#[test]
fn a_map_slot_checks_value_nullability() {
    let strict = DataType::map(DataType::Integer, DataType::Integer, false);
    let loose = MapValue::new(
        DataType::Integer,
        DataType::Integer,
        true,
        vec![(Scalar::Integer(1), Scalar::Null(DataType::Integer))],
    )
    .expect("map");
    let held = ArrayValue::new(strict, true, vec![Scalar::Map(loose)]);
    assert!(
        held.is_err(),
        "a NULL map value in a slot declared value-not-null"
    );
}

#[test]
fn a_comment_that_is_not_a_string_is_refused_when_the_field_is_built() {
    for value in [
        MetadataValue::Long(1),
        MetadataValue::Boolean(true),
        MetadataValue::Double(1.5),
        MetadataValue::Array(vec![MetadataValue::String("a".into())]),
        MetadataValue::Metadata(Metadata::new()),
    ] {
        let metadata = Metadata::new().with(repark_types::COMMENT_KEY, value);
        let built = Field::new("a", DataType::Integer, true).with_metadata(metadata);
        assert_eq!(
            built
                .expect_err("a comment that is not a string")
                .condition(),
            Condition::ReparkScalarTypeMismatch
        );
    }
    let null = Metadata::new().with(repark_types::COMMENT_KEY, MetadataValue::Null);
    let field = Field::new("a", DataType::Integer, true)
        .with_metadata(null)
        .expect("a null comment");
    assert_eq!(DataType::Struct(vec![field]).sql(), "STRUCT<a: INT>");
}
