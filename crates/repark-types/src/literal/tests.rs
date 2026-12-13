use super::*;
use crate::logical::YearMonthField;

fn decimal(unscaled: i128, precision: u32, scale: u32) -> Result<Scalar, Error> {
    let data_type = DecimalType::new(precision, scale).expect("type");
    DecimalValue::new(unscaled, data_type).map(Scalar::Decimal)
}

fn day_time(start: DayTimeField, end: DayTimeField) -> DayTimeRange {
    DayTimeRange::new(start, end).expect("range")
}

#[test]
fn decimal_edges_print_as_java_big_decimal() {
    let max = 10i128.pow(38) - 1;
    assert_eq!(decimal(max, 38, 0).expect("max").sql(), format!("{max}BD"));
    assert_eq!(decimal(1, 38, 38).expect("tiny").sql(), "1E-38BD");
    assert_eq!(decimal(0, 38, 38).expect("zero").sql(), "0E-38BD");
    assert_eq!(decimal(12, 9, 8).expect("small").sql(), "1.2E-7BD");
    assert_eq!(decimal(1, 6, 6).expect("micro").sql(), "0.000001BD");
    assert_eq!(decimal(-5, 1, 1).expect("half").sql(), "-0.5BD");
    assert_eq!(
        decimal(10_000_000, 10, 7).expect("one").sql(),
        "1.0000000BD"
    );
}

#[test]
fn decimal_values_outside_precision_are_refused() {
    let error = decimal(10i128.pow(38), 38, 0).expect_err("39 digits");
    assert_eq!(
        error.condition(),
        Condition::NumericValueOutOfRangeWithSuggestion
    );
    assert!(decimal(12_345, 4, 2).is_err());
    assert!(decimal(9_999, 4, 2).is_ok());
    assert!(decimal(1, 0, 0).is_err());
}

#[test]
fn dates_and_timestamps_print_at_their_extremes() {
    assert_eq!(Scalar::Date(i32::MAX).sql(), "DATE '+5881580-07-11'");
    assert_eq!(Scalar::Date(i32::MIN).sql(), "DATE '-5877641-06-23'");
    assert_eq!(Scalar::Date(-719_528).sql(), "DATE '0000-01-01'");
    assert_eq!(
        Scalar::Timestamp(i64::MAX).sql(),
        "TIMESTAMP '+294247-01-10 04:00:54.775807'"
    );
    assert_eq!(
        Scalar::TimestampNtz(i64::MIN).sql(),
        "TIMESTAMP_NTZ '-290308-12-21 19:59:05.224192'"
    );
    assert_eq!(
        Scalar::Timestamp(1_704_067_200_120_000).sql(),
        "TIMESTAMP '2024-01-01 00:00:00.12'"
    );
    assert_eq!(
        Scalar::date(2024, 2, 29).expect("leap").sql(),
        "DATE '2024-02-29'"
    );
    assert!(Scalar::date(1900, 2, 29).is_err());
    assert!(Scalar::date(5_881_580, 7, 12).is_err());
}

#[test]
fn interval_values_stay_inside_their_fields() {
    let year = YearMonthRange::new(YearMonthField::Year, YearMonthField::Year).expect("range");
    assert!(YearMonthValue::new(13, year).is_err());
    assert_eq!(
        Scalar::YearMonthInterval(YearMonthValue::new(-2_147_483_640, year).expect("min")).sql(),
        "INTERVAL '-178956970' YEAR"
    );
    assert!(YearMonthValue::from_parts(false, 178_956_971, 0, year).is_err());
    let day_hour = day_time(DayTimeField::Day, DayTimeField::Hour);
    assert!(DayTimeValue::new(60_000_000, day_hour).is_err());
    assert!(DayTimeValue::from_parts(false, [1, 25, 0, 0], day_hour).is_err());
    let second = day_time(DayTimeField::Second, DayTimeField::Second);
    let min = Scalar::DayTimeInterval(DayTimeValue::new(i64::MIN, second).expect("min"));
    assert_eq!(min.sql(), "INTERVAL '-9223372036854.775808' SECOND");
    let hour = day_time(DayTimeField::Hour, DayTimeField::Hour);
    assert_eq!(
        Scalar::DayTimeInterval(DayTimeValue::new(3_600_000_000, hour).expect("hour")).sql(),
        "INTERVAL '01' HOUR"
    );
    assert!(DayTimeValue::from_parts(false, [0, 2_562_047_789, 0, 0], hour).is_err());
}

#[test]
fn char_values_pad_and_varchar_values_do_not() {
    let three = CharLength::new(3).expect("len");
    assert_eq!(
        CharValue::char("a", three)
            .expect("pad")
            .text()
            .expect("a short text"),
        "a  "
    );
    assert_eq!(
        CharValue::char("abc  ", three)
            .expect("trim")
            .text()
            .expect("a short text"),
        "abc"
    );
    assert_eq!(
        CharValue::varchar("ab ", three)
            .expect("keep")
            .text()
            .expect("a short text"),
        "ab "
    );
    let error = CharValue::varchar("abcd", three).expect_err("long");
    assert_eq!(error.condition(), Condition::ExceedLimitLength);
    let char_value = Scalar::Char(CharValue::char("a", three).expect("pad"));
    assert!(char_value.data_type().equals_exact(&DataType::Char(three)));
    let varchar_value = Scalar::Char(CharValue::varchar("a", three).expect("keep"));
    assert!(
        varchar_value
            .data_type()
            .equals_exact(&DataType::Varchar(three))
    );
}

#[test]
fn time_values_respect_day_and_precision() {
    let six = TimePrecision::new(6).expect("p");
    let three = TimePrecision::new(3).expect("p");
    assert_eq!(
        Scalar::Time(TimeValue::new(43_200_500_000_000, six).expect("noon")).sql(),
        "TIME '12:00:00.5'"
    );
    assert!(TimeValue::new(86_400_000_000_000, six).is_err());
    assert!(TimeValue::new(-1, six).is_err());
    assert!(TimeValue::new(1_000, three).is_err());
}

#[test]
fn integral_values_outside_their_width_are_refused() {
    assert!(Scalar::integral(&DataType::Byte, 128).is_err());
    assert!(Scalar::integral(&DataType::Short, -32_769).is_err());
    assert!(Scalar::integral(&DataType::Integer, 2_147_483_648).is_err());
    assert!(Scalar::integral(&DataType::Long, i128::from(i64::MAX) + 1).is_err());
    assert_eq!(
        Scalar::integral(&DataType::Byte, -128).expect("min").sql(),
        "-128Y"
    );
    assert!(Scalar::integral(&DataType::Double, 1).is_err());
}

#[test]
fn composite_values_check_their_slots() {
    let ints = ArrayValue::new(
        DataType::Integer,
        false,
        vec![Scalar::Integer(1), Scalar::Null(DataType::Integer)],
    );
    assert!(ints.is_err());
    let mixed = ArrayValue::new(DataType::Integer, true, vec![Scalar::Long(1)]);
    assert_eq!(
        mixed.expect_err("type").condition(),
        Condition::ReparkScalarTypeMismatch
    );
    let ok = ArrayValue::new(
        DataType::Integer,
        true,
        vec![Scalar::Integer(1), Scalar::Integer(2)],
    )
    .expect("array");
    assert_eq!(Scalar::Array(ok).sql(), "ARRAY(1, 2)");
    let field = Field::new("a", DataType::Integer, false);
    assert!(StructValue::new(vec![field.clone()], vec![Scalar::Null(DataType::Integer)]).is_err());
    let s = StructValue::new(
        vec![field, Field::new("b", DataType::string(), false)],
        vec![Scalar::Integer(1), Scalar::string("x")],
    );
    assert_eq!(
        Scalar::Struct(s.expect("struct")).sql(),
        "NAMED_STRUCT('a', 1, 'b', 'x')"
    );
    let entries = vec![
        (Scalar::Integer(1), Scalar::string("a")),
        (Scalar::Integer(1), Scalar::string("b")),
    ];
    assert!(MapValue::new(DataType::Integer, DataType::string(), true, entries).is_err());
    let map = MapValue::new(
        DataType::Integer,
        DataType::string(),
        true,
        vec![(Scalar::Integer(1), Scalar::string("a"))],
    );
    assert_eq!(Scalar::Map(map.expect("map")).sql(), "MAP(1, 'a')");
    let day = day_time(DayTimeField::Day, DayTimeField::Day);
    let interval = Scalar::DayTimeInterval(DayTimeValue::new(86_400_000_000, day).expect("day"));
    let arr = ArrayValue::new(DataType::DayTimeInterval(day), true, vec![interval]).expect("array");
    assert_eq!(Scalar::Array(arr).sql(), "ARRAY(INTERVAL '1' DAY)");
}

#[test]
fn nulls_strings_and_binaries_print_as_spark_literals() {
    assert_eq!(Scalar::Null(DataType::Integer).sql(), "CAST(NULL AS INT)");
    assert_eq!(Scalar::Null(DataType::Null).sql(), "NULL");
    assert_eq!(
        Scalar::Null(DataType::array(DataType::Integer, true)).sql(),
        "NULL"
    );
    assert_eq!(Scalar::string("it's \\ x").sql(), "'it\\'s \\\\ x'");
    assert_eq!(Scalar::Binary(vec![0xab, 0x01]).sql(), "X'AB01'");
    assert_eq!(Scalar::Double(-0.0).sql(), "-0.0D");
    assert_eq!(Scalar::Float(f32::NAN).sql(), "CAST('NaN' AS FLOAT)");
    assert_eq!(
        Scalar::Double(f64::NEG_INFINITY).sql(),
        "CAST('-Infinity' AS DOUBLE)"
    );
    let calendar = CalendarIntervalValue {
        months: 14,
        days: 25,
        micros: 18_367_500_000,
    };
    assert_eq!(
        Scalar::CalendarInterval(calendar).sql(),
        "INTERVAL '1 years 2 months 25 days 5 hours 6 minutes 7.5 seconds'"
    );
}

#[test]
fn an_integral_literal_takes_the_decimal_of_its_digits() {
    let digits = |value: Scalar| value.minimum_decimal().map(|d| (d.precision(), d.scale()));
    assert_eq!(digits(Scalar::Integer(0)), Some((1, 0)));
    assert_eq!(digits(Scalar::Integer(2)), Some((1, 0)));
    assert_eq!(digits(Scalar::Short(-100)), Some((3, 0)));
    assert_eq!(digits(Scalar::Integer(i32::MIN)), Some((10, 0)));
    assert_eq!(digits(Scalar::Long(i64::MIN)), Some((19, 0)));
    assert_eq!(digits(Scalar::Long(i64::MAX)), Some((19, 0)));
    assert_eq!(digits(Scalar::Byte(2)), None);
    assert_eq!(digits(Scalar::Null(DataType::Integer)), None);
}
