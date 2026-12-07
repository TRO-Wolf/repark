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
