use repark_function_api::{FunctionId, Mode, Output, ResolvedSignature};
use repark_plan_logical::{
    Case, CastKind, ElementAccess, Expr, Ids, Lambda, OuterReference, Plan, Quantifier, Reference,
    Subquery, SubqueryKind, When,
};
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

fn itself(key: &Expr) -> bool {
    std::ptr::eq(lookup(key), key)
}

fn signature(name: &str, arguments: Vec<DataType>, output: DataType) -> ResolvedSignature {
    ResolvedSignature::new(
        FunctionId::builtin(name).unwrap(),
        arguments,
        Output::Value {
            data_type: output,
            nullable: true,
        },
        Mode::new(Vec::new()).unwrap(),
        false,
    )
    .unwrap()
}

fn subquery(kind: SubqueryKind) -> Expr {
    Expr::Subquery(Subquery {
        kind,
        plan: Box::new(Plan::one_row()),
        correlation: Vec::new(),
        data_type: DataType::Boolean,
        nullable: true,
    })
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
fn an_array_differing_only_in_its_null_flag_does_not_rename() {
    let strict = DataType::array(pair("k", "j"), false);
    assert!(!renames(&strict, &listed(pair("k", "j"))));
    assert!(!renames(&listed(pair("k", "j")), &strict));
    assert!(!renames(
        &DataType::array(DataType::Integer, false),
        &listed(DataType::Integer)
    ));
    assert!(!renames(
        &listed(DataType::array(DataType::Integer, false)),
        &listed(listed(DataType::Integer))
    ));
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

#[test]
fn a_key_read_from_a_field_or_an_element_is_looked_up_as_itself() {
    let mut ids = Ids::new();
    let held = ids.column("s", fields(&[("a", pair("k", "j"))]), true);
    let field = held.reference().get_field(0).unwrap();
    assert!(itself(&field));
    let renamed = key(pair("j", "k"), pair("k", "j"), CastKind::Implicit);
    let arrays = ids.column("a", listed(listed(DataType::Integer)), true);
    let element = |input: Expr, key: Expr, data_type: DataType| {
        Expr::Element(ElementAccess {
            input: Box::new(input),
            key: Box::new(key),
            mode: Mode::new(Vec::new()).unwrap(),
            data_type,
            nullable: true,
        })
    };
    let item = element(
        arrays.reference(),
        Expr::literal(Scalar::Integer(0)),
        listed(DataType::Integer),
    );
    assert!(itself(&item));
    let keyed = element(
        Expr::literal(Scalar::Null(DataType::map(
            pair("k", "j"),
            listed(pair("k", "j")),
            true,
        ))),
        renamed,
        listed(pair("k", "j")),
    );
    assert!(itself(&keyed));
}

#[test]
fn every_other_kind_of_key_is_looked_up_as_itself() {
    let mut ids = Ids::new();
    let column = ids.column("c", DataType::Integer, true);
    let parameter = ids.column("x", DataType::Integer, true);
    let one = || Expr::literal(Scalar::Integer(1));
    let two = || Expr::literal(Scalar::Integer(2));
    let equal = signature(
        "=",
        vec![DataType::Integer, DataType::Integer],
        DataType::Boolean,
    );
    let keys = [
        key(pair("j", "k"), pair("k", "j"), CastKind::Explicit),
        key(DataType::Integer, DataType::Long, CastKind::Implicit),
        column.reference(),
        Expr::Outer(OuterReference {
            id: column.id,
            depth: 1,
            data_type: DataType::Integer,
            nullable: true,
        }),
        Expr::Variable(Reference {
            id: column.id,
            data_type: DataType::Integer,
            nullable: true,
        }),
        one(),
        Expr::call(
            signature(
                "coalesce",
                vec![DataType::Integer, DataType::Integer],
                DataType::Integer,
            ),
            vec![one(), two()],
        ),
        Expr::Case(Case {
            branches: vec![When {
                condition: Expr::literal(Scalar::Boolean(true)),
                value: one(),
            }],
            otherwise: Some(Box::new(two())),
            data_type: DataType::Integer,
            nullable: true,
        }),
        Expr::Lambda(Lambda {
            parameters: vec![parameter],
            body: Box::new(one()),
        }),
        subquery(SubqueryKind::Scalar),
        subquery(SubqueryKind::Exists),
        subquery(SubqueryKind::In {
            values: vec![one()],
        }),
        subquery(SubqueryKind::Quantified {
            value: Box::new(one()),
            comparison: equal,
            quantifier: Quantifier::Any,
        }),
    ];
    for key in &keys {
        assert!(itself(key), "{:?}", key.kind());
    }
}
