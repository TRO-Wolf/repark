use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, StringArray};
use arrow::datatypes::TimestampMicrosecondType;

use crate::instant_ts::ntz_timestamp_type;
use crate::spark_string_timestamp::{
    StringCastFailure, cast_strings_to_walls, string_to_wall_micros,
};

const RECORDED: [(&str, Option<i64>); 40] = [
    ("2024-03-10 12:30:00 UTC", Some(1_710_073_800_000_000)),
    ("2024-03-10 12:30:00 GMT+01:00", Some(1_710_073_800_000_000)),
    ("2024-03-10 12:30:00 Foo/Bar", None),
    ("2024-03-10 12:30:00+5", Some(1_710_073_800_000_000)),
    ("2024-03-10 12:30:00+0530", Some(1_710_073_800_000_000)),
    ("2024-03-10T12:30:00.123+05:30", Some(1_710_073_800_123_000)),
    ("2024-03-10 12:30:00 +05:00", Some(1_710_073_800_000_000)),
    ("2024-03-10 12:30:00[America/New_York]", None),
    ("2024-03-10 12:30:00 PST", Some(1_710_073_800_000_000)),
    ("12:30:00", None),
    ("T12:30:00", None),
    (
        "2024-03-10 02:30:00 America/New_York",
        Some(1_710_037_800_000_000),
    ),
    ("2024-03-10 12:30:00+18:00", Some(1_710_073_800_000_000)),
    ("2024-03-10 12:30:00+19:00", None),
    ("2024-03-10 12:30:00z", None),
    ("2024-03-10Z", None),
    ("2024-03-10 America/New_York", None),
    (" 2024-03-10 12:30:00+05:00 ", Some(1_710_073_800_000_000)),
    ("+2024-03-10 12:30:00", Some(1_710_073_800_000_000)),
    ("-0001-01-01 00:00:00", Some(-62_198_755_200_000_000)),
    ("20240-03-10 12:30:00", Some(576_551_478_600_000_000)),
    ("123456-01-01 00:00:00", Some(3_833_727_840_000_000_000)),
    ("1234567-01-01 00:00:00", None),
    ("2024-3-1 1:2:3", Some(1_709_254_923_000_000)),
    ("2024-03-10 12:30:00.", Some(1_710_073_800_000_000)),
    ("2024-03-10 24:00:00", None),
    ("2024-03-10 12:60:00", None),
    ("294248-01-01 00:00:00", None),
    ("2024-03-10T12:30", Some(1_710_073_800_000_000)),
    ("2024", Some(1_704_067_200_000_000)),
    ("", None),
    ("   ", None),
    ("2024-03-10 12:30:00 +05:00:00", Some(1_710_073_800_000_000)),
    ("2024-03-10 12:30:00UTC", Some(1_710_073_800_000_000)),
    ("2024-03-10 12:30:00 Z", Some(1_710_073_800_000_000)),
    ("2024-03-10 12:30:00GMT", Some(1_710_073_800_000_000)),
    ("2024-03-10 12:30:00 UT+01", Some(1_710_073_800_000_000)),
    (
        "2024-03-10 12:30:00 Europe/London",
        Some(1_710_073_800_000_000),
    ),
    ("2024-03-10T12:30:00Z", Some(1_710_073_800_000_000)),
    (
        "2024-11-03 01:30:00 America/New_York",
        Some(1_730_597_400_000_000),
    ),
];

#[test]
fn a_string_reads_as_the_wall_spark_records_for_timestamp_ntz() {
    for (text, wall) in RECORDED {
        assert_eq!(string_to_wall_micros(text), wall, "{text:?}");
    }
}

#[test]
fn a_malformed_string_gives_null_or_raises_naming_timestamp_ntz() {
    let strings: ArrayRef = Arc::new(StringArray::from(vec![
        Some("2024-03-10 02:30:00"),
        None,
        Some("2024-03-10 12:30:00 Foo/Bar"),
    ]));
    let walls = cast_strings_to_walls(&strings, StringCastFailure::Null)
        .unwrap_or_else(|error| panic!("null on failure: {error}"));
    assert_eq!(walls.data_type(), &ntz_timestamp_type());
    let micros = walls.as_primitive::<TimestampMicrosecondType>();
    let got: Vec<Option<i64>> = (0..micros.len())
        .map(|row| micros.is_valid(row).then(|| micros.value(row)))
        .collect();
    assert_eq!(got, vec![Some(1_710_037_800_000_000), None, None]);
    let failure = cast_strings_to_walls(&strings, StringCastFailure::Raise)
        .map(|_| ())
        .expect_err("a malformed string raises")
        .to_string();
    assert!(
        failure.contains(
            "[CAST_INVALID_INPUT] The value '2024-03-10 12:30:00 Foo/Bar' of the type \"STRING\" \
             cannot be cast to \"TIMESTAMP_NTZ\" because it is malformed."
        ),
        "{failure}"
    );
}
