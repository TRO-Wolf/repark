use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, Int32Array, ListArray, MapArray, StringArray,
    StructArray, TimestampMicrosecondArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit, TimestampNanosecondType};
use datafusion::common::DFSchema;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Cast, Expr, ExprSchemable, TryCast, col, lit};

use repark_common::udf_names::{NESTED_TIMESTAMP_NS_CAST_NAME, NESTED_TIMESTAMP_NS_TRY_CAST_NAME};

use super::NestedTimestampNsCast;
use crate::timestamp_ns_cast::{NANOS_PER_DAY, wall_kernel_by_target};

const FAR_DAYS: i32 = 2_932_896;
const NEAR_DAYS: i32 = 19_724;
const LAST_DAY: i32 = 106_751;
const FAR_MICROS: i64 = 253_402_214_400_000_000;

fn days() -> Vec<Option<i32>> {
    vec![
        Some(NEAR_DAYS),
        Some(FAR_DAYS),
        None,
        Some(LAST_DAY),
        Some(LAST_DAY + 1),
        Some(-LAST_DAY),
        Some(-LAST_DAY - 1),
    ]
}

fn widened(days: &[Option<i32>]) -> Vec<Option<i64>> {
    days.iter()
        .map(|day| day.and_then(|day| i64::from(day).checked_mul(NANOS_PER_DAY)))
        .collect()
}

fn nanos(zoned: bool) -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, zoned.then(|| Arc::<str>::from("UTC")))
}

fn one_per_row(values: ArrayRef) -> ArrayRef {
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(1, values.len()));
    Arc::new(ListArray::new(field, offsets, values, None))
}

fn dates(days: &[Option<i32>]) -> ArrayRef {
    Arc::new(Date32Array::from(days.to_vec()))
}

fn list_of(element: DataType, nullable: bool) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(element, nullable)))
}

fn struct_of(column: ArrayRef) -> ArrayRef {
    let field = Arc::new(Field::new("v", column.data_type().clone(), true));
    Arc::new(StructArray::new(
        Fields::from(vec![field]),
        vec![column],
        None,
    ))
}

fn struct_type(leaf: DataType) -> DataType {
    DataType::Struct(Fields::from(vec![Field::new("v", leaf, true)]))
}

fn map_of(keys: ArrayRef, values: ArrayRef) -> ArrayRef {
    let entries = Fields::from(vec![
        Field::new("key", keys.data_type().clone(), false),
        Field::new("value", values.data_type().clone(), true),
    ]);
    let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(1, keys.len()));
    let pairs = StructArray::new(entries.clone(), vec![keys, values], None);
    let field = Arc::new(Field::new("entries", DataType::Struct(entries), false));
    Arc::new(MapArray::new(field, offsets, pairs, None, false))
}

fn map_type(key: DataType, value: DataType) -> DataType {
    let entries = Fields::from(vec![
        Field::new("key", key, false),
        Field::new("value", value, true),
    ]);
    DataType::Map(
        Arc::new(Field::new("entries", DataType::Struct(entries), false)),
        false,
    )
}

fn leaf_nanos(array: &ArrayRef) -> Vec<Option<i64>> {
    match array.data_type() {
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            (0..list.len())
                .flat_map(|row| {
                    if list.is_null(row) {
                        vec![None]
                    } else {
                        leaf_nanos(&list.value(row))
                    }
                })
                .collect()
        }
        DataType::Struct(_) => leaf_nanos(array.as_struct().column(0)),
        DataType::Map(_, _) => leaf_nanos(array.as_map().entries().column(1)),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => array
            .as_primitive::<TimestampNanosecondType>()
            .iter()
            .collect(),
        other => panic!("unexpected leaf {other}"),
    }
}

fn shapes(zoned: bool) -> Vec<(&'static str, ArrayRef, DataType)> {
    let leaf = nanos(zoned);
    let column = dates(&days());
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["k"; column.len()]));
    vec![
        (
            "array",
            one_per_row(Arc::clone(&column)),
            list_of(leaf.clone(), true),
        ),
        (
            "struct",
            struct_of(Arc::clone(&column)),
            struct_type(leaf.clone()),
        ),
        (
            "map value",
            map_of(keys, Arc::clone(&column)),
            map_type(DataType::Utf8, leaf.clone()),
        ),
        (
            "array of struct",
            one_per_row(struct_of(column)),
            list_of(struct_type(leaf), true),
        ),
    ]
}

fn convert(
    target: DataType,
    safe: bool,
    raise: bool,
    array: &ArrayRef,
) -> Result<ArrayRef, String> {
    NestedTimestampNsCast::new(safe)
        .convert(array, &target, raise)
        .map_err(|error| error.to_string())
}

#[test]
fn a_nested_date_past_the_nanosecond_range_refuses_by_name_under_ansi() {
    for zoned in [false, true] {
        let name = if zoned {
            "TIMESTAMPTZ_NS"
        } else {
            "TIMESTAMP_NS"
        };
        for (shape, array, target) in shapes(zoned) {
            let refused = convert(target, false, true, &array).expect_err(shape);
            assert!(
                refused.contains(&format!(
                    "[CAST_OVERFLOW] The value {FAR_DAYS} of the type \"DATE\" cannot be cast \
                     to \"{name}\" due to an overflow"
                )),
                "{shape}: {refused}"
            );
        }
    }
}

#[test]
fn without_ansi_or_under_try_cast_a_nested_date_past_the_range_is_null() {
    for zoned in [false, true] {
        for (shape, array, target) in shapes(zoned) {
            for (safe, raise) in [(false, false), (true, false)] {
                let got = convert(target.clone(), safe, raise, &array).expect(shape);
                assert_eq!(got.data_type(), &target, "{shape}");
                assert_eq!(leaf_nanos(&got), widened(&days()), "{shape} safe={safe}");
            }
        }
    }
}

#[test]
fn an_in_range_nested_date_stores_what_the_plain_cast_stores() {
    let in_range = [
        Some(NEAR_DAYS),
        None,
        Some(LAST_DAY),
        Some(-LAST_DAY),
        Some(0),
    ];
    for zoned in [false, true] {
        let leaf = nanos(zoned);
        let column = dates(&in_range);
        let keys: ArrayRef = Arc::new(StringArray::from(vec!["k"; column.len()]));
        for (array, target) in [
            (
                one_per_row(Arc::clone(&column)),
                list_of(leaf.clone(), true),
            ),
            (struct_of(Arc::clone(&column)), struct_type(leaf.clone())),
            (map_of(keys, column), map_type(DataType::Utf8, leaf)),
        ] {
            let guarded = convert(target.clone(), false, true, &array).expect("in range");
            let plain = cast(&array, &target).expect("plain cast");
            assert_eq!(guarded.as_ref(), plain.as_ref());
        }
    }
}

#[test]
fn a_required_leaf_or_a_map_key_past_the_range_refuses_without_ansi() {
    let column = dates(&[Some(FAR_DAYS)]);
    let required = list_of(nanos(false), false);
    let refused = convert(required, false, false, &one_per_row(Arc::clone(&column)))
        .expect_err("a required leaf cannot hold NULL");
    assert!(refused.contains("[CAST_OVERFLOW]"), "{refused}");
    let values: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let keyed = map_of(column, values);
    let refused = convert(map_type(nanos(true), DataType::Int32), true, false, &keyed)
        .expect_err("a map key cannot hold NULL");
    assert!(refused.contains("TIMESTAMPTZ_NS"), "{refused}");
}

#[test]
fn a_null_slot_holding_a_far_date_neither_wraps_nor_refuses() {
    let hidden: ArrayRef = Arc::new(Date32Array::new(
        ScalarBuffer::from(vec![FAR_DAYS, NEAR_DAYS]),
        Some(NullBuffer::from(vec![false, true])),
    ));
    let got = convert(
        list_of(nanos(false), true),
        false,
        true,
        &one_per_row(hidden),
    )
    .expect("a NULL is not a value");
    assert_eq!(leaf_nanos(&got), vec![None, widened(&[Some(NEAR_DAYS)])[0]]);
    let rows = one_per_row(dates(&[Some(FAR_DAYS), Some(NEAR_DAYS)]));
    let list = rows.as_list::<i32>();
    let masked: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(DataType::Date32, true)),
        list.offsets().clone(),
        Arc::clone(list.values()),
        Some(NullBuffer::from(vec![false, true])),
    ));
    let got = convert(list_of(nanos(true), true), false, true, &masked)
        .expect("an element under a NULL list is not a value");
    assert_eq!(leaf_nanos(&got), vec![None, widened(&[Some(NEAR_DAYS)])[0]]);
}

#[test]
fn a_nested_microsecond_timestamp_past_the_range_refuses_by_name() {
    let stamps: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![
        Some(FAR_MICROS),
        Some(1),
    ]));
    let refused = convert(
        list_of(nanos(false), true),
        false,
        true,
        &one_per_row(Arc::clone(&stamps)),
    )
    .expect_err("past the range");
    assert!(
        refused.contains(&format!(
            "[CAST_OVERFLOW] The value {FAR_MICROS} of the type \"TIMESTAMP_NTZ\""
        )),
        "{refused}"
    );
    let got = convert(
        list_of(nanos(false), true),
        false,
        false,
        &one_per_row(stamps),
    )
    .expect("NULL without ANSI");
    assert_eq!(leaf_nanos(&got), vec![None, Some(1_000)]);
}

fn kernel_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::ScalarFunction(ScalarFunction { func, .. }) => Some(func.name()),
        _ => None,
    }
}

#[test]
fn only_a_nested_cast_into_nanoseconds_takes_the_guard() {
    let schema = DFSchema::try_from(datafusion::arrow::datatypes::Schema::new(vec![
        Field::new("a", list_of(DataType::Date32, true), true),
        Field::new("n", list_of(nanos(false), true), true),
        Field::new("d", DataType::Date32, true),
    ]))
    .expect("schema");
    let guarded = |expr: Expr| wall_kernel_by_target(expr, &schema).expect("rewrite").data;
    let nested = guarded(Expr::Cast(Cast::new(
        Box::new(col("a")),
        list_of(nanos(true), true),
    )));
    assert_eq!(kernel_name(&nested), Some(NESTED_TIMESTAMP_NS_CAST_NAME));
    let tried = guarded(Expr::TryCast(TryCast::new(
        Box::new(col("a")),
        list_of(nanos(false), true),
    )));
    assert_eq!(kernel_name(&tried), Some(NESTED_TIMESTAMP_NS_TRY_CAST_NAME));
    for untouched in [
        Expr::Cast(Cast::new(
            Box::new(col("a")),
            list_of(DataType::Timestamp(TimeUnit::Microsecond, None), true),
        )),
        Expr::Cast(Cast::new(Box::new(col("n")), list_of(nanos(true), true))),
    ] {
        let got = guarded(untouched.clone());
        assert_eq!(got, untouched);
    }
    let top = guarded(Expr::Cast(Cast::new(Box::new(col("d")), nanos(false))));
    assert_ne!(kernel_name(&top), Some(NESTED_TIMESTAMP_NS_CAST_NAME));
    assert!(kernel_name(&top).is_some());
    let target = list_of(nanos(true), true);
    let spelled = guarded(Expr::ScalarFunction(ScalarFunction::new_udf(
        datafusion::functions::core::arrow_cast(),
        vec![col("a"), lit(target.to_string())],
    )));
    assert_eq!(kernel_name(&spelled), Some(NESTED_TIMESTAMP_NS_CAST_NAME));
    assert_eq!(spelled.get_type(&schema).expect("type"), target);
}
