use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal32Array,
    Decimal64Array, Decimal128Array, DictionaryArray, FixedSizeBinaryArray, FixedSizeListArray,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeListArray,
    LargeStringArray, StringArray, StringViewArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array, new_null_array,
};
use datafusion::arrow::datatypes::{Float64Type, Int32Type};

use super::signs::{halves, listed, mapped, singles, structured};
use super::{differs, same};

const OLD_NULL: &str = "value old null new value";
const NEW_NULL: &str = "value old value new null";

fn decimals() -> [ArrayRef; 3] {
    [
        Arc::new(
            Decimal32Array::from(vec![15])
                .with_precision_and_scale(9, 1)
                .expect("a decimal"),
        ),
        Arc::new(
            Decimal64Array::from(vec![15])
                .with_precision_and_scale(18, 1)
                .expect("a decimal"),
        ),
        Arc::new(
            Decimal128Array::from(vec![15])
                .with_precision_and_scale(38, 1)
                .expect("a decimal"),
        ),
    ]
}

fn held() -> Vec<ArrayRef> {
    let mut held: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![false])),
        halves(vec![1.5]),
        singles(vec![1.5]),
        Arc::new(Float64Array::from(vec![1.5])),
        halves(vec![f32::NAN]),
        singles(vec![f32::NAN]),
        Arc::new(Float64Array::from(vec![f64::NAN])),
        Arc::new(Int8Array::from(vec![0])),
        Arc::new(Int16Array::from(vec![0])),
        Arc::new(Int32Array::from(vec![0])),
        Arc::new(Int64Array::from(vec![0])),
        Arc::new(UInt8Array::from(vec![0])),
        Arc::new(UInt16Array::from(vec![0])),
        Arc::new(UInt32Array::from(vec![0])),
        Arc::new(UInt64Array::from(vec![0])),
        Arc::new(StringArray::from(vec![""])),
        Arc::new(StringViewArray::from(vec![""])),
        Arc::new(LargeStringArray::from(vec![""])),
        Arc::new(BinaryArray::from_vec(vec![b""])),
        Arc::new(BinaryViewArray::from_iter_values(vec![b"".as_slice()])),
        Arc::new(LargeBinaryArray::from_vec(vec![b""])),
        Arc::new(FixedSizeBinaryArray::try_from_iter(vec![vec![0u8]].into_iter()).expect("bytes")),
        Arc::new(Date32Array::from(vec![0])),
        Arc::new(Date64Array::from(vec![0])),
        Arc::new(TimestampSecondArray::from(vec![0])),
        Arc::new(TimestampMillisecondArray::from(vec![0])),
        Arc::new(TimestampMicrosecondArray::from(vec![0]).with_timezone("UTC")),
        Arc::new(TimestampNanosecondArray::from(vec![0])),
        Arc::new(Time64NanosecondArray::from(vec![0])),
        Arc::new(
            vec!["a"]
                .into_iter()
                .collect::<DictionaryArray<Int32Type>>(),
        ),
        Arc::new(LargeListArray::from_iter_primitive::<Float64Type, _, _>(
            vec![Some(vec![Some(f64::NAN)])],
        )),
        Arc::new(
            FixedSizeListArray::from_iter_primitive::<Float64Type, _, _>(
                vec![Some(vec![Some(f64::NAN)])],
                1,
            ),
        ),
        listed(Some(f64::NAN)),
        structured(Some(f64::NAN)),
        mapped(Some(f64::NAN)),
    ];
    held.extend(decimals());
    held
}

#[test]
fn null_equals_only_null_in_every_type_the_comparison_reads() {
    for value in held() {
        let kind = value.data_type().clone();
        same(new_null_array(&kind, 1), new_null_array(&kind, 1));
        let null = new_null_array(&kind, 1);
        assert_eq!(
            super::judged(Arc::clone(&null), Arc::clone(&value), false),
            format!("{} {}", super::DIFFER, OLD_NULL),
            "{kind}"
        );
        assert_eq!(
            super::judged(Arc::clone(&value), null, false),
            format!("{} {}", super::DIFFER, NEW_NULL),
            "{kind}"
        );
    }
}

#[test]
fn null_against_nan_differs_in_halves_singles_and_doubles() {
    let nans: [ArrayRef; 3] = [
        halves(vec![f32::NAN]),
        singles(vec![f32::NAN]),
        Arc::new(Float64Array::from(vec![f64::NAN])),
    ];
    for nan in nans {
        let null = new_null_array(nan.data_type(), 1);
        differs(Arc::clone(&null), Arc::clone(&nan), OLD_NULL);
        differs(Arc::clone(&nan), Arc::clone(&null), NEW_NULL);
        same(Arc::clone(&nan), Arc::clone(&nan));
        same(Arc::clone(&null), null);
    }
}

#[test]
fn null_against_nan_inside_a_list_a_struct_or_a_map_differs() {
    for build in [listed, structured, mapped] {
        same(build(None), build(None));
        same(build(Some(f64::NAN)), build(Some(f64::NAN)));
        differs(
            build(None),
            build(Some(f64::NAN)),
            "value nested old null new value",
        );
        differs(
            build(Some(f64::NAN)),
            build(None),
            "value nested old value new null",
        );
        differs(
            build(None),
            build(Some(1.5)),
            "value nested old null new value",
        );
    }
}
