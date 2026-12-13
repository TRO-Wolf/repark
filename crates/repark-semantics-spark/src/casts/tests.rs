use std::time::Instant;

use repark_types::DataType;

use super::{Context, can_cast, force_nullable};

#[test]
fn a_flat_cast_lookup_takes_nanoseconds() {
    let types = [
        DataType::Integer,
        DataType::string(),
        DataType::Date,
        DataType::Double,
        DataType::Boolean,
        DataType::Binary,
    ];
    let rounds = 20_000;
    let started = Instant::now();
    let mut allowed = 0_usize;
    for _ in 0..rounds {
        for from in &types {
            for to in &types {
                allowed += usize::from(can_cast(from, to, Context::Ansi));
                allowed += usize::from(force_nullable(from, to));
            }
        }
    }
    let lookups = rounds * types.len() * types.len() * 2;
    let each = started.elapsed().as_nanos() / u128::try_from(lookups).unwrap();
    eprintln!("cast table: {lookups} lookups, {each} ns each, {allowed} allowed");
    assert!(allowed > 0);
}

#[test]
fn a_legacy_interval_cast_can_fail() {
    use super::can_fail;
    let years = DataType::year_month(
        repark_types::YearMonthField::Year,
        repark_types::YearMonthField::Year,
    )
    .unwrap();
    let days = DataType::day_time(
        repark_types::DayTimeField::Day,
        repark_types::DayTimeField::Day,
    )
    .unwrap();
    assert!(
        can_fail(&DataType::string(), &years, false, false),
        "fail.011"
    );
    assert!(can_fail(&years, &DataType::Byte, false, false), "fail.153");
    assert!(
        can_fail(&DataType::Integer, &years, false, false),
        "fail.154"
    );
    assert!(
        !can_fail(&years, &DataType::Integer, false, false),
        "fail.050"
    );
    assert!(
        !can_fail(&days, &DataType::Integer, false, true),
        "fail.151"
    );
    assert!(!can_fail(&DataType::Byte, &days, false, true), "fail.059");
    assert!(
        !can_fail(&DataType::Double, &DataType::Float, false, true),
        "fail.030"
    );
    assert!(
        can_fail(&DataType::Variant, &DataType::Integer, false, false),
        "fail.065"
    );
}
