use super::*;

fn ym() -> [YearMonthRange; 3] {
    [
        YearMonthRange::new(YearMonthField::Year, YearMonthField::Year).expect("range"),
        YearMonthRange::new(YearMonthField::Month, YearMonthField::Month).expect("range"),
        YearMonthRange::new(YearMonthField::Year, YearMonthField::Month).expect("range"),
    ]
}

fn dt() -> Vec<DayTimeRange> {
    let all = [
        DayTimeField::Day,
        DayTimeField::Hour,
        DayTimeField::Minute,
        DayTimeField::Second,
    ];
    let mut out = Vec::new();
    for start in all {
        for end in all {
            if let Ok(range) = DayTimeRange::new(start, end) {
                out.push(range);
            }
        }
    }
    out
}

#[test]
fn decimal_type_refuses_precision_above_38_and_scale_above_precision() {
    assert!(DecimalType::new(38, 38).is_ok());
    assert!(DecimalType::new(0, 0).is_ok());
    let wide = DecimalType::new(39, 0).expect_err("precision");
    assert_eq!(
        wide.condition(),
        Condition::DecimalPrecisionExceedsMaxPrecision
    );
    let scale = DecimalType::new(5, 6).expect_err("scale");
    assert_eq!(scale.condition(), Condition::LegacyErrorTemp1228);
}

#[test]
fn char_length_accepts_zero_to_int_max_only() {
    assert_eq!(CharLength::new(0).expect("zero").get(), 0);
    assert_eq!(
        CharLength::new(2_147_483_647).expect("max").get(),
        MAX_CHAR_LENGTH
    );
    assert_eq!(
        CharLength::new(2_147_483_648)
            .expect_err("over")
            .condition(),
        Condition::ReparkTypeIntegerOutOfRange
    );
}

#[test]
fn time_precision_accepts_zero_to_six() {
    for p in 0..=6 {
        assert_eq!(
            TimePrecision::new(p).expect("precision").get(),
            u8::try_from(p).expect("u8")
        );
    }
    assert_eq!(
        TimePrecision::new(7).expect_err("seven").condition(),
        Condition::UnsupportedTimePrecision
    );
}

#[test]
fn interval_ranges_refuse_an_end_before_the_start() {
    assert!(YearMonthRange::new(YearMonthField::Month, YearMonthField::Year).is_err());
    assert!(DayTimeRange::new(DayTimeField::Second, DayTimeField::Hour).is_err());
    assert_eq!(ym().len() + dt().len(), 13);
}

#[test]
fn every_interval_range_is_its_own_type() {
    let mut types: Vec<DataType> = ym().into_iter().map(DataType::YearMonthInterval).collect();
    types.extend(dt().into_iter().map(DataType::DayTimeInterval));
    types.push(DataType::CalendarInterval);
    for (i, a) in types.iter().enumerate() {
        for (j, b) in types.iter().enumerate() {
            assert_eq!(
                a.equals_structurally(b, true),
                i == j,
                "{} {}",
                a.sql(),
                b.sql()
            );
            assert_eq!(a.same_type(b, false), i == j);
        }
    }
}

#[test]
fn spatial_srids_follow_the_measured_sets() {
    assert!(GeometrySrid::code(4326).is_ok());
    assert!(GeometrySrid::code(0).is_ok());
    assert!(GeometrySrid::code(3857).is_ok());
    assert_eq!(
        GeometrySrid::code(4269).expect_err("srid").condition(),
        Condition::StInvalidSridValue
    );
    assert!(GeographySrid::code(4326).is_ok());
    assert!(GeographySrid::code(3857).is_err());
    assert_eq!(GeometrySrid::any().get(), None);
}

#[test]
fn the_nanosecond_types_keep_their_names_their_zone_meaning_and_their_stored_form() {
    assert_eq!(DataType::TimestampNs.catalog_string(), "timestamp_ns");
    assert_eq!(DataType::TimestampTzNs.catalog_string(), "timestamptz_ns");
    assert_eq!(DataType::TimestampNs.sql(), "TIMESTAMP_NS");
    assert_eq!(DataType::TimestampTzNs.sql(), "TIMESTAMPTZ_NS");
    assert_ne!(DataType::TimestampNs, DataType::TimestampTzNs);
    assert_ne!(DataType::TimestampNs, DataType::TimestampNtz);
    assert_ne!(DataType::TimestampTzNs, DataType::Timestamp);
    for data_type in [DataType::TimestampNs, DataType::TimestampTzNs] {
        let text = repark_error::text::print_value(&data_type).expect("a stored text");
        let read: DataType = repark_error::text::read_value(&text).expect("reads");
        assert_eq!(read, data_type, "{text}");
    }
    assert!(DataType::array(DataType::TimestampTzNs, true).holds_nanos());
    assert!(DataType::TimestampNs.is_nanos());
    assert!(!DataType::array(DataType::Timestamp, true).holds_nanos());
}
