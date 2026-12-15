use super::{ExtensionType, NestedView, WrittenField, WrittenType};
use crate::text::{print_value, read_value};
use repark_types::{DataType, Metadata};

fn field(name: &str, data_type: WrittenType) -> WrittenField {
    WrittenField {
        name: name.to_string(),
        data_type,
        nullable: true,
        metadata: Metadata::new(),
    }
}

#[test]
fn a_type_without_an_extension_stays_spark() {
    let array = WrittenType::array(WrittenType::Spark(DataType::Integer), true);
    assert_eq!(
        array,
        WrittenType::Spark(DataType::array(DataType::Integer, true))
    );
    let map = WrittenType::map(
        WrittenType::Spark(DataType::string()),
        WrittenType::Spark(DataType::Long),
        false,
    );
    assert!(!map.has_extension());
    let structure = WrittenType::structure(vec![field("a", WrittenType::Spark(DataType::Date))])
        .expect("a struct");
    assert!(matches!(structure, WrittenType::Spark(DataType::Struct(_))));
}

#[test]
fn an_extension_inside_a_map_is_kept_and_read_back() {
    let map = WrittenType::map(
        WrittenType::Spark(DataType::string()),
        WrittenType::Extension(ExtensionType::TimestampNs),
        true,
    );
    let WrittenType::Nested(nested) = &map else {
        panic!("not nested: {map:?}");
    };
    assert!(matches!(nested.view(), NestedView::Map { .. }));
    let text = print_value(&map).expect("a stored text");
    assert_eq!(text, "(map string timestamp_ns true)\n");
    assert_eq!(read_value::<WrittenType>(&text).expect("read"), map);
}

#[test]
fn a_struct_holding_an_extension_refuses_a_field_id() {
    let text = "(struct (field \"a\" timestamp_tz_ns true) (field \"b\" int true :id 3))";
    assert!(read_value::<WrittenType>(text).is_err());
    let spark = "(struct (field \"b\" int true :id 3))";
    assert!(matches!(
        read_value::<WrittenType>(spark).expect("read"),
        WrittenType::Spark(DataType::Struct(_))
    ));
}

#[test]
fn each_extension_type_names_its_nanosecond_type() {
    assert_eq!(
        ExtensionType::TimestampNs.data_type(),
        repark_types::DataType::TimestampNs
    );
    assert_eq!(
        ExtensionType::TimestampTzNs.data_type(),
        repark_types::DataType::TimestampTzNs
    );
}
