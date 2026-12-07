use repark_error::Condition;
use repark_types::{DataType, Field, FieldId};

use super::ResolvedSignature;
use crate::id::{FunctionId, Origin};
use crate::mode::{Mode, Setting};
use crate::rule::{Column, Output};

fn abs() -> ResolvedSignature {
    ResolvedSignature::new(
        FunctionId::builtin("abs").unwrap(),
        vec![DataType::Integer],
        Output::Value {
            data_type: DataType::Integer,
            nullable: true,
        },
        Mode::new(vec![Setting::Ansi(true)]).unwrap(),
        true,
    )
    .unwrap()
}

fn explode() -> ResolvedSignature {
    ResolvedSignature::new(
        FunctionId::new(Origin::Session(3), "my explode").unwrap(),
        vec![DataType::map(
            DataType::string(),
            DataType::array(DataType::Long, false),
            true,
        )],
        Output::Columns(vec![
            Column {
                name: "key".to_string(),
                data_type: DataType::string(),
                nullable: false,
            },
            Column {
                name: "va`lue".to_string(),
                data_type: DataType::array(DataType::Long, false),
                nullable: true,
            },
        ]),
        Mode::default(),
        false,
    )
    .unwrap()
}

#[test]
fn a_resolved_signature_keeps_every_field_it_was_built_with() {
    let base = abs();
    assert_eq!(base.id().to_string(), "builtin.abs");
    assert_eq!(base.arguments(), [DataType::Integer]);
    assert!(base.can_fail());
    assert_eq!(base.mode().ansi(), Some(true));
    assert_eq!(base, abs());
    let generator = explode();
    assert!(matches!(generator.output(), Output::Columns(columns) if columns.len() == 2));
    let others = [
        ResolvedSignature::new(
            base.id().clone(),
            vec![DataType::Long],
            base.output().clone(),
            base.mode().clone(),
            true,
        ),
        ResolvedSignature::new(
            base.id().clone(),
            base.arguments().to_vec(),
            Output::Value {
                data_type: DataType::Integer,
                nullable: false,
            },
            base.mode().clone(),
            true,
        ),
        ResolvedSignature::new(
            base.id().clone(),
            base.arguments().to_vec(),
            base.output().clone(),
            Mode::default(),
            true,
        ),
        ResolvedSignature::new(
            base.id().clone(),
            base.arguments().to_vec(),
            base.output().clone(),
            base.mode().clone(),
            false,
        ),
        ResolvedSignature::new(
            FunctionId::builtin("negative").unwrap(),
            base.arguments().to_vec(),
            base.output().clone(),
            base.mode().clone(),
            true,
        ),
    ];
    for other in others {
        assert_ne!(other.unwrap(), base);
    }
}

#[test]
fn a_signature_refuses_a_long_argument_list_and_a_deep_type() {
    let many = ResolvedSignature::new(
        FunctionId::builtin("f").unwrap(),
        vec![DataType::Integer; crate::MAX_ARGUMENTS + 1],
        Output::Value {
            data_type: DataType::Integer,
            nullable: true,
        },
        Mode::default(),
        false,
    );
    assert_eq!(
        many.unwrap_err().condition(),
        Condition::ReparkFunctionArgumentsTooMany
    );
    let mut deep = DataType::Integer;
    for _ in 0..=repark_types::MAX_NESTING {
        deep = DataType::array(deep, true);
    }
    let refused = ResolvedSignature::new(
        FunctionId::builtin("f").unwrap(),
        vec![],
        Output::Value {
            data_type: deep,
            nullable: true,
        },
        Mode::default(),
        false,
    );
    assert_eq!(
        refused.unwrap_err().condition(),
        Condition::ReparkTypeNestingTooDeep
    );
}

#[test]
fn a_signature_type_carries_no_field_metadata_or_field_id() {
    let with_id = DataType::Struct(vec![
        Field::new("a", DataType::Integer, true).with_id(FieldId::new(4)),
    ]);
    let refused = ResolvedSignature::new(
        FunctionId::builtin("f").unwrap(),
        vec![with_id],
        Output::Value {
            data_type: DataType::Integer,
            nullable: true,
        },
        Mode::default(),
        false,
    );
    assert_eq!(
        refused.unwrap_err().condition(),
        Condition::ReparkFunctionInvalid
    );
    let empty = ResolvedSignature::new(
        FunctionId::builtin("f").unwrap(),
        vec![],
        Output::Columns(vec![]),
        Mode::default(),
        false,
    );
    assert!(empty.is_err());
}
