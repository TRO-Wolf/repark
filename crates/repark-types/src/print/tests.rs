use super::*;
use crate::logical::{DayTimeField, YearMonthField};
use crate::read::{ParseOptions, parse_data_type};

fn parsed(text: &str) -> DataType {
    parse_data_type(text, ParseOptions::default()).expect("type")
}

#[test]
fn interval_printers_keep_end_field() {
    let day_hour = DataType::day_time(DayTimeField::Day, DayTimeField::Hour).expect("range");
    assert_eq!(day_hour.simple_string(), "interval day to hour");
    assert_eq!(day_hour.catalog_string(), "interval day to hour");
    assert_eq!(day_hour.sql(), "INTERVAL DAY TO HOUR");
    assert_eq!(day_hour.type_name(), "interval day to hour");
    let year_month =
        DataType::year_month(YearMonthField::Year, YearMonthField::Month).expect("range");
    assert_eq!(year_month.sql(), "INTERVAL YEAR TO MONTH");
    let minute_second =
        DataType::day_time(DayTimeField::Minute, DayTimeField::Second).expect("range");
    assert_eq!(minute_second.simple_string(), "interval minute to second");
    let day = DataType::day_time(DayTimeField::Day, DayTimeField::Day).expect("range");
    assert_eq!(day.sql(), "INTERVAL DAY");
}

#[test]
fn decimal_forms_print_exact_scale() {
    let decimal = DataType::decimal(10, 3).expect("decimal");
    assert_eq!(decimal.simple_string(), "decimal(10,3)");
    assert_eq!(decimal.catalog_string(), "decimal(10,3)");
    assert_eq!(decimal.sql(), "DECIMAL(10,3)");
    assert_eq!(decimal.type_name(), "decimal(10,3)");
    assert_eq!(
        DataType::decimal(38, 0).expect("decimal").sql(),
        "DECIMAL(38,0)"
    );
}

#[test]
fn char_and_varchar_print_distinctly() {
    assert_eq!(DataType::char(3).expect("char").sql(), "CHAR(3)");
    assert_eq!(DataType::varchar(3).expect("varchar").sql(), "VARCHAR(3)");
    assert_eq!(DataType::char(3).expect("char").simple_string(), "char(3)");
}

#[test]
fn struct_simple_string_truncates_after_the_field_limit() {
    let fields: Vec<Field> = (0..27)
        .map(|i| Field::new(format!("f{i}"), DataType::Integer, true))
        .collect();
    let wide = DataType::Struct(fields);
    assert!(
        wide.simple_string()
            .ends_with(",f24:int,... 2 more fields>")
    );
    assert!(wide.catalog_string().ends_with(",f26:int>"));
    assert_eq!(wide.simple_string_with(0), "struct<... 27 more fields>");
}

#[test]
fn field_sql_quotes_names_and_escapes_comments() {
    let field = Field::new("a b", DataType::Integer, false).with_comment("it's \\ here");
    assert_eq!(field.sql(), "`a b`: INT NOT NULL COMMENT 'it\\'s \\ here'");
    assert_eq!(quote_if_needed("a`b"), "`a``b`");
    assert_eq!(quote_if_needed("_a1"), "_a1");
    assert_eq!(quote_if_needed("1a"), "`1a`");
    assert_eq!(quote_if_needed(""), "``");
}

#[test]
fn collated_strings_print_upper_case_only_in_sql() {
    let collated = parsed("STRING COLLATE sr_ci_ai");
    assert_eq!(collated.simple_string(), "string collate sr_CI_AI");
    assert_eq!(collated.sql(), "STRING COLLATE SR_CI_AI");
    assert_eq!(parsed("STRING COLLATE UTF8_BINARY").sql(), "STRING");
}
