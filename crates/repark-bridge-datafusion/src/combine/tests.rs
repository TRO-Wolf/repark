use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, StructArray, TimestampNanosecondArray};
use datafusion::arrow::datatypes::{DataType as ArrowType, Field, Fields, TimeUnit};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::Expr as Built;

use super::{aligned, columns, loosened, targets};

fn pair(a: bool, b: bool) -> ArrowType {
    ArrowType::Struct(Fields::from(vec![
        Field::new("a", ArrowType::Int32, a),
        Field::new("b", ArrowType::Utf8, b),
    ]))
}

fn listed(item: ArrowType, nullable: bool) -> ArrowType {
    ArrowType::List(Arc::new(Field::new("item", item, nullable)))
}

fn mapped(value: bool) -> ArrowType {
    let entries = Fields::from(vec![
        Field::new("key", ArrowType::Utf8, false),
        Field::new("value", ArrowType::Int32, value),
    ]);
    ArrowType::Map(
        Arc::new(Field::new("entries", ArrowType::Struct(entries), false)),
        false,
    )
}

#[test]
fn loosening_makes_a_flag_nullable_where_either_side_is_at_every_depth() {
    assert_eq!(
        loosened(&pair(false, true), &pair(true, false)),
        Some(pair(true, true))
    );
    assert_eq!(
        loosened(
            &listed(pair(false, false), false),
            &listed(pair(false, true), true)
        ),
        Some(listed(pair(false, true), true))
    );
    assert_eq!(
        loosened(
            &listed(listed(ArrowType::Int32, false), false),
            &listed(listed(ArrowType::Int32, true), false)
        ),
        Some(listed(listed(ArrowType::Int32, true), false))
    );
    assert_eq!(loosened(&mapped(false), &mapped(true)), Some(mapped(true)));
    assert_eq!(
        loosened(&mapped(false), &mapped(false)),
        Some(mapped(false))
    );
}

#[test]
fn loosening_refuses_any_difference_but_a_flag() {
    let renamed = ArrowType::Struct(Fields::from(vec![
        Field::new("b", ArrowType::Int32, true),
        Field::new("a", ArrowType::Utf8, true),
    ]));
    assert_eq!(loosened(&pair(true, true), &renamed), None);
    let wider = ArrowType::Struct(Fields::from(vec![
        Field::new("a", ArrowType::Int64, true),
        Field::new("b", ArrowType::Utf8, true),
    ]));
    assert_eq!(loosened(&pair(true, true), &wider), None);
    let viewed = ArrowType::Struct(Fields::from(vec![
        Field::new("a", ArrowType::Int32, true),
        Field::new("b", ArrowType::Utf8View, true),
    ]));
    assert_eq!(loosened(&pair(true, true), &viewed), None);
    assert_eq!(
        loosened(
            &listed(ArrowType::Int32, true),
            &listed(ArrowType::Int64, true)
        ),
        None
    );
}

#[test]
fn a_member_is_cast_only_toward_nullable() {
    let found = [
        Some(pair(false, false)),
        Some(pair(true, false)),
        Some(pair(false, true)),
    ];
    assert_eq!(
        targets(&found, None),
        [
            Some(pair(true, true)),
            Some(pair(true, true)),
            Some(pair(true, true))
        ]
    );
    let found = [Some(pair(true, true)), Some(pair(false, false))];
    assert_eq!(targets(&found, None), [None, Some(pair(true, true))]);
    assert_eq!(
        targets(&found, Some(&pair(false, false))),
        [None, Some(pair(true, true))]
    );
}

#[test]
fn the_bound_type_widens_members_and_never_narrows_one() {
    let found = [Some(pair(false, false)), Some(pair(false, false))];
    assert_eq!(targets(&found, None), [None, None]);
    assert_eq!(
        targets(&found, Some(&pair(true, false))),
        [Some(pair(true, false)), Some(pair(true, false))]
    );
    let found = [Some(pair(true, true)), Some(pair(true, true))];
    assert_eq!(targets(&found, Some(&pair(false, false))), [None, None]);
}

#[test]
fn members_of_other_shapes_are_left_alone() {
    let found = [
        Some(ArrowType::Int32),
        Some(pair(false, false)),
        Some(ArrowType::Null),
        None,
        Some(pair(true, false)),
        Some(listed(ArrowType::Int32, false)),
        Some(listed(ArrowType::Int32, true)),
    ];
    assert_eq!(
        targets(&found, None),
        [
            None,
            Some(pair(true, false)),
            None,
            None,
            None,
            Some(listed(ArrowType::Int32, true)),
            None
        ]
    );
}

#[test]
fn set_operation_columns_align_input_by_input() {
    let found = vec![
        vec![Some(ArrowType::Int32), Some(pair(false, false))],
        vec![Some(ArrowType::Int32), Some(pair(true, false))],
    ];
    assert_eq!(
        columns(&found, &[None, None]),
        [vec![None, Some(pair(true, false))], vec![None, None]]
    );
    let ragged = vec![vec![Some(pair(false, false))], vec![]];
    assert_eq!(columns(&ragged, &[None]), [vec![None], vec![]]);
}

#[test]
fn aligned_members_carry_a_cast_and_the_rest_are_unchanged() {
    let schema = DFSchema::empty();
    let struct_of = |value: Option<i32>| {
        Built::Literal(
            ScalarValue::try_from_array(
                &datafusion::arrow::array::StructArray::from(vec![(
                    Arc::new(Field::new("a", ArrowType::Int32, value.is_none())),
                    Arc::new(datafusion::arrow::array::Int32Array::from(vec![value]))
                        as datafusion::arrow::array::ArrayRef,
                )]),
                0,
            )
            .expect("struct"),
            None,
        )
    };
    let members = vec![
        struct_of(Some(1)),
        struct_of(None),
        Built::Literal(ScalarValue::Int32(Some(1)), None),
    ];
    let built = aligned(members, &schema, None);
    assert!(
        matches!(&built[0], Built::Cast(cast) if matches!(cast.field.data_type(), ArrowType::Struct(fields) if fields[0].is_nullable()))
    );
    assert!(matches!(&built[1], Built::Literal(..)));
    assert!(matches!(&built[2], Built::Literal(..)));
}

fn stamped(leaf: ArrowType, nullable: bool) -> ArrowType {
    ArrowType::Struct(Fields::from(vec![Field::new("a", leaf, nullable)]))
}

fn nanos() -> [ArrowType; 2] {
    [
        ArrowType::Timestamp(TimeUnit::Nanosecond, None),
        ArrowType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
    ]
}

fn stamped_literal(leaf: &ArrowType, nullable: bool) -> Built {
    let value: ArrayRef =
        Arc::new(TimestampNanosecondArray::from(vec![Some(1)]).with_data_type(leaf.clone()));
    Built::Literal(
        ScalarValue::try_from_array(
            &StructArray::from(vec![(
                Arc::new(Field::new("a", value.data_type().clone(), nullable)),
                value,
            )]),
            0,
        )
        .expect("struct"),
        None,
    )
}

fn uncast(built: &[Built]) -> bool {
    built
        .iter()
        .all(|member| matches!(member, Built::Literal(..)))
}

#[test]
fn a_set_operation_column_holding_a_nanosecond_type_is_never_cast() {
    for leaf in nanos() {
        let found = vec![
            vec![Some(stamped(leaf.clone(), false)), Some(pair(false, false))],
            vec![Some(stamped(leaf.clone(), true)), Some(pair(true, false))],
        ];
        for bound in [
            [None, None],
            [Some(stamped(leaf.clone(), true)), Some(pair(true, false))],
        ] {
            assert_eq!(
                columns(&found, &bound),
                [vec![None, Some(pair(true, false))], vec![None, None]],
                "{leaf:?}"
            );
        }
    }
}

#[test]
fn case_branches_holding_a_nanosecond_type_are_never_cast() {
    let schema = DFSchema::empty();
    for leaf in nanos() {
        let members = vec![stamped_literal(&leaf, false), stamped_literal(&leaf, true)];
        let built = aligned(members, &schema, Some(&stamped(leaf.clone(), true)));
        assert!(uncast(&built), "{built:?}");
    }
}

#[test]
fn comparison_and_in_operands_holding_a_nanosecond_type_are_never_cast() {
    let schema = DFSchema::empty();
    for leaf in nanos() {
        let members = vec![
            stamped_literal(&leaf, false),
            stamped_literal(&leaf, true),
            stamped_literal(&leaf, false),
        ];
        let built = aligned(members, &schema, None);
        assert!(uncast(&built), "{built:?}");
    }
}

#[test]
fn combined_table_arguments_holding_a_nanosecond_type_are_never_cast() {
    for leaf in nanos() {
        let shapes = [
            [stamped(leaf.clone(), false), stamped(leaf.clone(), true)],
            [
                listed(stamped(leaf.clone(), false), false),
                listed(stamped(leaf.clone(), true), true),
            ],
            [listed(leaf.clone(), false), listed(leaf.clone(), true)],
        ];
        for [one, other] in shapes {
            let found = [Some(one), Some(other.clone())];
            assert_eq!(targets(&found, None), [None, None], "{found:?}");
            assert_eq!(targets(&found, Some(&other)), [None, None], "{found:?}");
        }
        assert_eq!(
            targets(&[Some(ArrowType::Int32)], Some(&stamped(leaf, true))),
            [None]
        );
    }
    let micros = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let found = [
        Some(stamped(micros.clone(), false)),
        Some(stamped(micros.clone(), true)),
    ];
    assert_eq!(targets(&found, None), [Some(stamped(micros, true)), None]);
}
