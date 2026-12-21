use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Float32Array, Float64Array, Float64Builder, ListArray, MapBuilder, StringBuilder,
    StructArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Float64Type};

use super::{DIFFER, EQUAL, differs, doubles, ints, judged, same};

const SIGN: &str = "value float zero sign";

pub(super) fn singles(values: Vec<f32>) -> ArrayRef {
    Arc::new(Float32Array::from(values))
}

pub(super) fn halves(values: Vec<f32>) -> ArrayRef {
    cast(&singles(values), &DataType::Float16).expect("halves")
}

pub(super) fn listed(value: Option<f64>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
        Some(vec![value]),
    ]))
}

pub(super) fn structured(value: Option<f64>) -> ArrayRef {
    Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Float64, true)),
        Arc::new(Float64Array::from(vec![value])) as ArrayRef,
    )]))
}

pub(super) fn mapped(value: Option<f64>) -> ArrayRef {
    let mut builder = MapBuilder::new(None, StringBuilder::new(), Float64Builder::new());
    builder.keys().append_value("k");
    builder.values().append_option(value);
    builder.append(true).expect("a map entry");
    Arc::new(builder.finish())
}

#[test]
fn a_negative_zero_double_differs_from_a_positive_zero_double() {
    same(doubles(vec![-0.0]), doubles(vec![-0.0]));
    same(doubles(vec![0.0]), doubles(vec![0.0]));
    differs(doubles(vec![-0.0]), doubles(vec![0.0]), SIGN);
    differs(doubles(vec![0.0]), doubles(vec![-0.0]), SIGN);
}

#[test]
fn a_negative_zero_single_differs_from_a_positive_zero_single() {
    same(singles(vec![-0.0]), singles(vec![-0.0]));
    same(singles(vec![0.0]), singles(vec![0.0]));
    differs(singles(vec![-0.0]), singles(vec![0.0]), SIGN);
    differs(singles(vec![0.0]), doubles(vec![-0.0]), SIGN);
}

#[test]
fn a_negative_zero_half_differs_from_a_positive_zero_half() {
    same(halves(vec![-0.0]), halves(vec![-0.0]));
    same(halves(vec![0.0]), halves(vec![0.0]));
    differs(halves(vec![-0.0]), halves(vec![0.0]), SIGN);
    differs(halves(vec![0.0]), singles(vec![-0.0]), SIGN);
}

#[test]
fn a_negative_zero_differs_from_an_exact_zero() {
    same(ints(vec![0]), doubles(vec![0.0]));
    differs(ints(vec![0]), doubles(vec![-0.0]), SIGN);
    differs(singles(vec![-0.0]), ints(vec![0]), SIGN);
}

#[test]
fn a_negative_zero_inside_a_list_a_struct_or_a_map_differs_from_a_positive_zero() {
    let nested = "value nested float zero sign";
    for build in [listed, structured, mapped] {
        same(build(Some(-0.0)), build(Some(-0.0)));
        same(build(Some(0.0)), build(Some(0.0)));
        differs(build(Some(-0.0)), build(Some(0.0)), nested);
        differs(build(Some(0.0)), build(Some(-0.0)), nested);
    }
}

#[test]
fn rows_holding_both_zeros_compare_as_a_multiset_with_the_negative_zero_first() {
    same(doubles(vec![-0.0, 0.0]), doubles(vec![0.0, -0.0]));
    assert_eq!(
        judged(doubles(vec![-0.0, 0.0]), doubles(vec![0.0, -0.0]), true),
        format!("{DIFFER} order only")
    );
    assert_eq!(
        judged(doubles(vec![-0.0, 0.0]), doubles(vec![-0.0, 0.0]), true),
        format!("{EQUAL} -")
    );
    differs(doubles(vec![-0.0, -0.0]), doubles(vec![0.0, -0.0]), SIGN);
}
