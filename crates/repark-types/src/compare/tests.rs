use super::*;
use crate::columns::FieldId;
use crate::logical::{DayTimeField, YearMonthField};

fn int_struct(id: Option<i32>) -> DataType {
    let field = Field::new("a", DataType::Integer, true);
    DataType::Struct(vec![match id {
        Some(id) => field.with_id(FieldId::new(id)),
        None => field,
    }])
}

#[test]
fn contains_null_counts_in_exact_equality() {
    let nullable = DataType::array(DataType::Integer, true);
    let strict = DataType::array(DataType::Integer, false);
    assert!(!nullable.equals_exact(&strict));
    assert!(!nullable.equals_ignore_field_ids(&strict));
    assert!(!nullable.equals_structurally(&strict, false));
    assert!(nullable.equals_ignore_nullability(&strict));
    assert!(strict.equals_ignore_compatible_nullability(&nullable));
    assert!(!nullable.equals_ignore_compatible_nullability(&strict));
    let map_a = DataType::map(DataType::string(), DataType::Integer, true);
    let map_b = DataType::map(DataType::string(), DataType::Integer, false);
    assert_ne!(map_a, map_b);
}

#[test]
fn field_id_counts_in_exact_equality() {
    let one = int_struct(Some(1));
    let two = int_struct(Some(2));
    let none = int_struct(None);
    assert!(!one.equals_exact(&two));
    assert!(!one.equals_exact(&none));
    assert_ne!(one, two);
    assert!(one.equals_ignore_field_ids(&two));
    assert!(one.same_type(&two, true));
    assert!(one.equals_exact(&int_struct(Some(1))));
}

#[test]
fn char_length_is_not_varchar() {
    let char3 = DataType::char(3).expect("char");
    let varchar3 = DataType::varchar(3).expect("varchar");
    assert!(!char3.equals_exact(&varchar3));
    assert!(!char3.equals_structurally(&varchar3, true));
    assert!(!char3.same_type(&varchar3, false));
    assert!(!char3.equals_exact(&DataType::string()));
}

#[test]
fn metadata_counts_only_where_the_comparison_says() {
    let plain = DataType::Struct(vec![Field::new("a", DataType::Integer, true)]);
    let commented = DataType::Struct(vec![
        Field::new("a", DataType::Integer, true).with_comment("c"),
    ]);
    assert!(!plain.equals_ignore_field_ids(&commented));
    assert!(plain.equals_ignore_nullability(&commented));
    let upper = DataType::Struct(vec![Field::new("A", DataType::Integer, true)]);
    assert!(!plain.same_type(&upper, true));
    assert!(plain.same_type(&upper, false));
    assert!(plain.equals_structurally(
        &DataType::Struct(vec![Field::new("b", DataType::Integer, true)]),
        false
    ));
}

#[test]
fn interval_ranges_never_compare_equal() {
    let day = DataType::day_time(DayTimeField::Day, DayTimeField::Day).expect("range");
    let day_second = DataType::day_time(DayTimeField::Day, DayTimeField::Second).expect("range");
    let year = DataType::year_month(YearMonthField::Year, YearMonthField::Year).expect("range");
    assert!(!day.equals_structurally(&day_second, true));
    assert!(!day.equals_structurally(&DataType::CalendarInterval, true));
    assert!(!year.equals_structurally(&DataType::CalendarInterval, true));
}
