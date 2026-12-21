use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal32Array,
    Decimal64Array, Decimal128Array, Decimal256Array, DictionaryArray, FixedSizeBinaryArray,
    FixedSizeListArray, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, Int64Builder,
    LargeBinaryArray, LargeListArray, LargeListViewArray, LargeStringArray, ListArray,
    ListViewArray, MapBuilder, RunArray, StringArray, StringBuilder, StringViewArray, StructArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, i256};

use super::signs::{halves, singles};
use super::{Cell, DIFFER, EQUAL, cells, decimal, differs, doubles, ints, judged, same};

const NUMBER: &str = "value number";
const FLOAT: &str = "value float beyond tolerance";
const TEXT: &str = "value text";
const BINARY: &str = "value binary";
const NESTED: &str = "value nested number";

fn kinds() -> [(u8, Cell, &'static str); 12] {
    [
        (0, Cell::Null, "null"),
        (1, Cell::Bool(true), "boolean"),
        (2, Cell::Int(1), "number"),
        (2, Cell::Exact(15, 1), "number"),
        (2, Cell::Float(1.5, false), "float"),
        (3, Cell::Text("a".to_string()), "text"),
        (4, Cell::Bytes(vec![1]), "binary"),
        (5, Cell::Instant(1), "timestamp"),
        (6, Cell::Day(1), "date"),
        (7, Cell::Many(vec![Cell::Int(1)]), "nested"),
        (
            8,
            Cell::Pairs(vec![(Cell::Text("k".to_string()), Cell::Int(1))]),
            "map",
        ),
        (9, Cell::Other("x".to_string()), "other"),
    ]
}

fn decimals(width: u16) -> ArrayRef {
    match width {
        32 => Arc::new(
            Decimal32Array::from(vec![15, 16])
                .with_precision_and_scale(9, 1)
                .expect("decimals"),
        ),
        64 => Arc::new(
            Decimal64Array::from(vec![15, 16])
                .with_precision_and_scale(18, 1)
                .expect("decimals"),
        ),
        128 => Arc::new(
            Decimal128Array::from(vec![15, 16])
                .with_precision_and_scale(38, 1)
                .expect("decimals"),
        ),
        _ => Arc::new(
            Decimal256Array::from(vec![i256::from(15), i256::from(16)])
                .with_precision_and_scale(76, 1)
                .expect("decimals"),
        ),
    }
}

fn views(large: bool) -> ArrayRef {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
    let field = Arc::new(Field::new_list_field(DataType::Int32, true));
    if large {
        Arc::new(LargeListViewArray::new(
            field,
            ScalarBuffer::from(vec![0i64, 1]),
            ScalarBuffer::from(vec![1i64, 1]),
            values,
            None,
        ))
    } else {
        Arc::new(ListViewArray::new(
            field,
            ScalarBuffer::from(vec![0, 1]),
            ScalarBuffer::from(vec![1, 1]),
            values,
            None,
        ))
    }
}

fn map_of_two() -> ArrayRef {
    let mut builder = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for value in [1, 2] {
        builder.keys().append_value("k");
        builder.values().append_value(value);
        builder.append(true).expect("a map");
    }
    Arc::new(builder.finish())
}

fn lists() -> [ArrayRef; 5] {
    let rows = || [Some([Some(1)]), Some([Some(2)])];
    [
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(rows())),
        Arc::new(LargeListArray::from_iter_primitive::<Int32Type, _, _>(
            rows(),
        )),
        Arc::new(FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            rows(),
            1,
        )),
        views(false),
        views(true),
    ]
}

fn two_values() -> Vec<(ArrayRef, &'static str)> {
    let mut found: Vec<(ArrayRef, &'static str)> = vec![
        (
            Arc::new(BooleanArray::from(vec![false, true])),
            "value boolean",
        ),
        (halves(vec![1.0, 2.0]), FLOAT),
        (singles(vec![1.0, 2.0]), FLOAT),
        (doubles(vec![1.0, 2.0]), FLOAT),
        (decimals(32), NUMBER),
        (decimals(64), NUMBER),
        (decimals(128), NUMBER),
        (decimals(256), "value other"),
        (Arc::new(Int8Array::from(vec![1, 2])), NUMBER),
        (Arc::new(Int16Array::from(vec![1, 2])), NUMBER),
        (Arc::new(Int32Array::from(vec![1, 2])), NUMBER),
        (ints(vec![1, 2]), NUMBER),
        (Arc::new(UInt8Array::from(vec![1, 2])), NUMBER),
        (Arc::new(UInt16Array::from(vec![1, 2])), NUMBER),
        (Arc::new(UInt32Array::from(vec![1, 2])), NUMBER),
        (Arc::new(UInt64Array::from(vec![1, 2])), NUMBER),
        (Arc::new(StringArray::from(vec!["a", "b"])), TEXT),
        (Arc::new(StringViewArray::from(vec!["a", "b"])), TEXT),
        (Arc::new(LargeStringArray::from(vec!["a", "b"])), TEXT),
        (Arc::new(BinaryArray::from_vec(vec![b"a", b"b"])), BINARY),
        (
            Arc::new(BinaryViewArray::from_iter_values(vec![
                b"a".as_slice(),
                b"b".as_slice(),
            ])),
            BINARY,
        ),
        (
            Arc::new(LargeBinaryArray::from_vec(vec![b"a", b"b"])),
            BINARY,
        ),
        (
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(vec![vec![1u8], vec![2u8]].into_iter())
                    .expect("bytes"),
            ),
            BINARY,
        ),
        (
            Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("x", DataType::Int64, true)),
                ints(vec![1, 2]),
            )])),
            NESTED,
        ),
        (map_of_two(), NESTED),
        (Arc::new(Date32Array::from(vec![1, 2])), "value date"),
        (
            Arc::new(Date64Array::from(vec![86_400_000, 2 * 86_400_000])),
            "value date",
        ),
        (
            Arc::new(TimestampSecondArray::from(vec![1, 2])),
            "value timestamp",
        ),
        (
            Arc::new(TimestampMillisecondArray::from(vec![1, 2])),
            "value timestamp",
        ),
        (
            Arc::new(TimestampMicrosecondArray::from(vec![1, 2])),
            "value timestamp",
        ),
        (
            Arc::new(TimestampNanosecondArray::from(vec![1, 2])),
            "value timestamp",
        ),
        (
            Arc::new(
                vec!["a", "b"]
                    .into_iter()
                    .collect::<DictionaryArray<Int32Type>>(),
            ),
            TEXT,
        ),
        (
            Arc::new(
                RunArray::<Int32Type>::try_new(
                    &Int32Array::from(vec![1, 2]),
                    &StringArray::from(vec!["a", "b"]),
                )
                .expect("runs"),
            ),
            TEXT,
        ),
        (
            Arc::new(Time64NanosecondArray::from(vec![1, 2])),
            "value other",
        ),
    ];
    found.extend(lists().into_iter().map(|list| (list, NESTED)));
    found
}

#[test]
fn each_pair_of_different_kinds_differs_by_kind_and_sorts_by_kind() {
    let table = kinds();
    for (left_rank, left, left_name) in &table {
        for (right_rank, right, right_name) in &table {
            if left_rank == right_rank {
                continue;
            }
            let said = match (left, right) {
                (Cell::Null, _) => "old null new value".to_string(),
                (_, Cell::Null) => "old value new null".to_string(),
                _ => format!("kind {left_name} vs {right_name}"),
            };
            assert_eq!(
                cells::differ(left, right),
                Some(said),
                "{left_name} {right_name}"
            );
            assert_eq!(
                cells::listed(std::slice::from_ref(left), std::slice::from_ref(right)),
                left_rank.cmp(right_rank),
                "{left_name} {right_name}"
            );
        }
    }
}

#[test]
fn a_date_against_a_timestamp_differs_by_kind_in_rows() {
    let date: ArrayRef = Arc::new(Date32Array::from(vec![1]));
    let instant: ArrayRef = Arc::new(TimestampSecondArray::from(vec![86_400]));
    differs(
        Arc::clone(&date),
        Arc::clone(&instant),
        "value kind date vs timestamp",
    );
    differs(instant, date, "value kind timestamp vs date");
}

#[test]
fn every_type_the_comparison_reads_tells_two_values_apart() {
    for (array, said) in two_values() {
        let kind = array.data_type().clone();
        let (one, two) = (array.slice(0, 1), array.slice(1, 1));
        assert_eq!(
            judged(Arc::clone(&one), Arc::clone(&one), false),
            format!("{EQUAL} -"),
            "{kind}"
        );
        assert_eq!(
            judged(Arc::clone(&two), Arc::clone(&two), false),
            format!("{EQUAL} -"),
            "{kind}"
        );
        assert_eq!(
            judged(one, two, false),
            format!("{DIFFER} {said}"),
            "{kind}"
        );
    }
}

#[test]
fn an_integer_against_a_double_compares_by_value() {
    same(ints(vec![3]), doubles(vec![3.0]));
    differs(ints(vec![3]), doubles(vec![3.5]), FLOAT);
    same(Arc::new(Int64Array::from(vec![-7])), doubles(vec![-7.0]));
}

#[test]
fn a_negative_scale_grows_the_value_until_it_would_overflow() {
    assert_eq!(cells::exact(15, -2), Cell::Int(1500));
    assert_eq!(cells::exact(15, -3), Cell::Int(15_000));
    let near = i128::MAX / 50;
    assert_eq!(cells::exact(near, -2), Cell::Exact(near * 10, -1));
    same(decimal(15, 5, -2), ints(vec![1500]));
    same(decimal(150, 5, -1), ints(vec![1500]));
}

#[test]
fn the_first_difference_names_its_row_and_a_row_of_another_width() {
    let row =
        |values: &[i128]| -> cells::Row { values.iter().map(|value| Cell::Int(*value)).collect() };
    let found = |old: &[&[i128]], new: &[&[i128]]| {
        let old: Vec<cells::Row> = old.iter().map(|values| row(values)).collect();
        let new: Vec<cells::Row> = new.iter().map(|values| row(values)).collect();
        cells::first_difference(&old, &new)
    };
    assert_eq!(
        found(&[&[1, 2], &[3, 4]], &[&[1, 2], &[3, 5]]),
        Some((1, "number".to_string()))
    );
    assert_eq!(
        found(&[&[1]], &[&[1, 2]]),
        Some((0, "row width".to_string()))
    );
    assert_eq!(found(&[&[1, 2], &[3, 4]], &[&[1, 2], &[3, 4]]), None);
}

#[test]
fn a_float_and_an_exact_number_of_one_value_compare_equal_in_rows() {
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 2.5]));
    same(decimal(15, 2, 1), Arc::clone(&floats).slice(0, 1));
    differs(decimal(15, 2, 1), floats.slice(1, 1), FLOAT);
}
