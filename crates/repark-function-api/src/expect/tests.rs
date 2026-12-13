use repark_types::{Collation, DataType, DayTimeField};

use super::Expect;

#[test]
fn an_abstract_type_names_itself_as_spark_prints_a_required_type() {
    let numeric_or_interval = Expect::OneOf(vec![
        Expect::Numeric,
        Expect::DayTimeInterval,
        Expect::YearMonthInterval,
    ]);
    assert_eq!(
        numeric_or_interval.required_text(),
        "(\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\")"
    );
    assert_eq!(Expect::String.required_text(), "\"STRING\"");
    assert_eq!(
        Expect::Exact(DataType::Double).required_text(),
        "\"DOUBLE\""
    );
    assert_eq!(
        Expect::Exact(DataType::array(DataType::Integer, true)).required_text(),
        "\"ARRAY<INT>\""
    );
}

#[test]
fn membership_follows_the_abstract_type() {
    let lcase = DataType::String(Collation::from_name("UTF8_LCASE").unwrap());
    assert!(Expect::String.accepts(&lcase));
    assert!(!Expect::Exact(DataType::string()).accepts(&lcase));
    assert!(Expect::Numeric.accepts(&DataType::decimal(5, 2).unwrap()));
    assert!(!Expect::Integral.accepts(&DataType::Double));
    assert!(Expect::Fractional.accepts(&DataType::Float));
    assert!(!Expect::Numeric.accepts(&DataType::Null));
    assert!(
        Expect::Exact(DataType::array(DataType::Integer, false))
            .accepts(&DataType::array(DataType::Integer, true))
    );
    let day = DataType::day_time(DayTimeField::Day, DayTimeField::Day).unwrap();
    assert!(Expect::DayTimeInterval.accepts(&day));
    assert!(
        Expect::OneOf(vec![Expect::Exact(DataType::Binary), Expect::String])
            .accepts(&DataType::Binary)
    );
    assert!(Expect::Any.accepts(&DataType::Null));
}
