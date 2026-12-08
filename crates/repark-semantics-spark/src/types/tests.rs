use repark_analyzer::{Branches, TypeRules};
use repark_error::Condition;
use repark_function_api::{Mode, Setting};
use repark_types::DataType;

use super::SparkTypes;

#[test]
fn a_case_condition_must_be_boolean() {
    let mode = Mode::new(vec![Setting::Ansi(true)]).unwrap();
    let values = [DataType::Integer, DataType::Integer];
    for condition in [DataType::Integer, DataType::Null, DataType::string()] {
        let conditions = [condition.clone()];
        let branches = Branches {
            conditions: &conditions,
            condition_sql: &["c1".to_string()],
            values: &values,
            sql: "CASE WHEN c1 THEN 1 ELSE 2 END",
        };
        let refused = SparkTypes::default().case(&branches, &mode).unwrap_err();
        assert_eq!(
            refused.condition(),
            Condition::DatatypeMismatchUnexpectedInputType,
            "case.u.cond:3"
        );
        assert_eq!(refused.parameter("paramIndex"), Some("first"));
    }
    let branches = Branches {
        conditions: &[DataType::Boolean],
        condition_sql: &["c1".to_string()],
        values: &values,
        sql: "CASE WHEN c1 THEN 1 ELSE 2 END",
    };
    assert_eq!(
        SparkTypes::default().case(&branches, &mode).unwrap(),
        DataType::Integer,
        "case.u.cond:1"
    );
}

#[test]
fn time_is_refused_where_it_is_written_unless_the_setting_allows_it() {
    let time = DataType::time(3).unwrap();
    let refused = SparkTypes::default().written(&time).unwrap_err();
    assert_eq!(
        refused.condition(),
        Condition::UnsupportedTimeType,
        "tdef.0:1"
    );
    let allowed = SparkTypes {
        case_sensitive: false,
        time: true,
    };
    assert_eq!(allowed.written(&time).unwrap(), time, "time.cast_time_0:2");
}

fn collated(name: &str) -> DataType {
    DataType::String(repark_types::Collation::from_name(name).unwrap())
}

#[test]
fn strings_of_two_collations_meet_only_where_spark_merges_their_shapes() {
    let lcase = collated("UTF8_LCASE");
    let accents = collated("UNICODE_CI_AI");
    let english = collated("en_CI");
    let strings = DataType::array(DataType::string(), true);
    let structs = DataType::array(
        DataType::Struct(vec![
            repark_types::Field::new("a", DataType::Integer, false),
            repark_types::Field::new("b", DataType::string(), false),
        ]),
        false,
    );
    let map = DataType::map(DataType::Integer, DataType::string(), false);
    assert!(
        crate::collation::conflict(&lcase, &strings),
        "coll.shape.eq:6,5"
    );
    assert!(
        crate::collation::conflict(&strings, &lcase),
        "coll.shape.eq:5,6"
    );
    assert!(
        !crate::collation::conflict(&lcase, &structs),
        "coll.shape.eq:6,3"
    );
    assert!(
        crate::collation::conflicts(&[accents.clone(), english.clone(), strings]),
        "coll.shape.in:0,1,4"
    );
    assert!(
        !crate::collation::conflicts(&[accents.clone(), english.clone(), structs]),
        "coll.shape.in:0,1,2"
    );
    assert!(
        !crate::collation::conflicts(&[accents.clone(), english.clone(), map]),
        "coll.shape.in:0,1,3"
    );
    let mode = Mode::new(vec![Setting::Ansi(true)]).unwrap();
    let values = [accents, english];
    let decimal = [DataType::Decimal(
        repark_types::DecimalType::new(3, 2).unwrap(),
    )];
    let branches = Branches {
        conditions: &decimal,
        condition_sql: &["c0".to_string()],
        values: &values,
        sql: "CASE WHEN c0 THEN c1 ELSE c2 END",
    };
    assert_eq!(
        SparkTypes::default()
            .case(&branches, &mode)
            .unwrap_err()
            .condition(),
        Condition::DatatypeMismatchUnexpectedInputType,
        "case.u.shape:1,2"
    );
    let mixed = [lcase, DataType::array(DataType::string(), true)];
    let branches = Branches {
        conditions: &decimal,
        condition_sql: &["c0".to_string()],
        values: &mixed,
        sql: "CASE WHEN c0 THEN c6 ELSE c5 END",
    };
    let refused = SparkTypes::default().case(&branches, &mode).unwrap_err();
    assert_eq!(
        refused.condition(),
        Condition::DatatypeMismatchDataDiffTypes,
        "case.u.shape:6,5"
    );
    assert_eq!(
        refused.parameter("dataType"),
        Some("[\"STRING COLLATE NULL\", \"ARRAY<STRING COLLATE NULL>\"]"),
        "case.u.shape:6,5"
    );
}
