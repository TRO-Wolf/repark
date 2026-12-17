use repark_function_api::Mode;
use repark_plan_logical::{CastKind, Expr};
use repark_types::{DataType, Field, Scalar};

use super::lookup;
use crate::types::renames;

fn fields(names: &[(&str, DataType)]) -> DataType {
    DataType::Struct(
        names
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
            .collect(),
    )
}

fn pair(one: &str, other: &str) -> DataType {
    fields(&[(one, DataType::Integer), (other, DataType::Integer)])
}

fn listed(element: DataType) -> DataType {
    DataType::array(element, true)
}

fn key(from: DataType, to: DataType, kind: CastKind) -> Expr {
    Expr::literal(Scalar::Null(from)).cast(to, true, kind, Mode::new(Vec::new()).unwrap())
}

fn left_out(key: &Expr) -> bool {
    matches!(lookup(key), Expr::Literal(_))
}

#[test]
fn a_struct_renames_when_any_field_name_differs_at_its_own_level() {
    assert!(renames(&pair("j", "k"), &pair("k", "j")));
    assert!(renames(&pair("k", "b"), &pair("k", "j")));
    assert!(!renames(&pair("k", "j"), &pair("k", "j")));
}

#[test]
fn a_field_name_differing_only_in_case_is_a_rename() {
    assert!(renames(&pair("K", "J"), &pair("k", "j")));
}

#[test]
fn a_struct_differing_only_in_nullability_or_leaf_type_does_not_rename() {
    let strict = DataType::Struct(vec![
        Field::new("k", DataType::Integer, false),
        Field::new("j", DataType::Integer, false),
    ]);
    assert!(!renames(&strict, &pair("k", "j")));
    assert!(!renames(&pair("k", "j"), &strict));
    assert!(!renames(
        &fields(&[("k", DataType::Long), ("j", DataType::Integer)]),
        &pair("k", "j")
    ));
    assert!(!renames(&DataType::Integer, &DataType::Long));
}

#[test]
fn a_rename_nested_at_any_depth_is_found() {
    let deep = |one: &str, other: &str| fields(&[("a", fields(&[("b", pair(one, other))]))]);
    assert!(renames(
        &fields(&[("k", pair("y", "x"))]),
        &fields(&[("k", pair("x", "y"))])
    ));
    assert!(renames(&deep("y", "x"), &deep("x", "y")));
    assert!(!renames(&deep("x", "y"), &deep("x", "y")));
}

#[test]
fn a_rename_inside_arrays_is_found() {
    assert!(renames(&listed(pair("j", "k")), &listed(pair("k", "j"))));
    assert!(renames(
        &listed(listed(pair("j", "k"))),
        &listed(listed(pair("k", "j")))
    ));
    let held = |one: &str, other: &str| {
        fields(&[("a", DataType::Integer), ("arr", listed(pair(one, other)))])
    };
    assert!(renames(&held("y", "x"), &held("x", "y")));
    assert!(!renames(&listed(pair("k", "j")), &listed(pair("k", "j"))));
}

#[test]
fn a_map_type_is_no_rename() {
    let map = |one: &str, other: &str| DataType::map(DataType::Integer, pair(one, other), true);
    assert!(!renames(&map("j", "k"), &map("k", "j")));
}

#[test]
fn only_an_implicit_renaming_key_cast_is_left_out() {
    assert!(left_out(&key(
        pair("j", "k"),
        pair("k", "j"),
        CastKind::Implicit
    )));
    assert!(left_out(&key(
        listed(pair("j", "k")),
        listed(pair("k", "j")),
        CastKind::Implicit
    )));
    for kind in [CastKind::Explicit, CastKind::Try, CastKind::Store] {
        assert!(!left_out(&key(pair("j", "k"), pair("k", "j"), kind)));
    }
    let widened = fields(&[("k", DataType::Long), ("j", DataType::Integer)]);
    assert!(!left_out(&key(pair("k", "j"), widened, CastKind::Implicit)));
    assert!(!left_out(&key(
        DataType::Integer,
        DataType::Long,
        CastKind::Implicit
    )));
}

#[test]
fn a_key_that_is_no_cast_passes_as_bound() {
    let plain = Expr::literal(Scalar::Integer(1));
    assert!(matches!(lookup(&plain), Expr::Literal(Scalar::Integer(1))));
    let kept = key(pair("k", "j"), pair("k", "j"), CastKind::Explicit);
    assert!(matches!(lookup(&kept), Expr::Cast(cast) if cast.kind == CastKind::Explicit));
}
