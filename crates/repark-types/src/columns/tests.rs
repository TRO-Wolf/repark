use super::*;

#[test]
fn comment_reads_only_a_string_value() {
    let field = Field::new("a", DataType::Integer, true).with_comment("c");
    assert_eq!(field.comment(), Some("c"));
    let odd = Field::new("a", DataType::Integer, true)
        .with_metadata(Metadata::new().with(COMMENT_KEY, MetadataValue::Long(1)));
    assert!(odd.is_err());
    let none = Field::new("a", DataType::Integer, true)
        .with_metadata(Metadata::new().with(COMMENT_KEY, MetadataValue::Null))
        .expect("a null comment");
    assert_eq!(none.comment(), None);
}

#[test]
fn metadata_doubles_compare_by_bits() {
    let nan = MetadataValue::Double(f64::NAN);
    assert_eq!(nan, MetadataValue::Double(f64::NAN));
    assert_ne!(MetadataValue::Double(0.0), MetadataValue::Double(-0.0));
    assert_ne!(MetadataValue::Long(1), MetadataValue::Double(1.0));
}

#[test]
fn schema_finds_a_field_by_its_iceberg_id() {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Integer, true).with_id(FieldId::new(7)),
        Field::new("b", DataType::Long, false),
    ]);
    assert_eq!(
        schema.field_by_id(FieldId::new(7)).map(Field::name),
        Some("a")
    );
    assert!(schema.field_by_id(FieldId::new(8)).is_none());
    assert_eq!(
        schema.to_struct().sql(),
        "STRUCT<a: INT, b: BIGINT NOT NULL>"
    );
}
