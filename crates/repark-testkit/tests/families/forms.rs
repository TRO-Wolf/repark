use repark_error::Condition;
use repark_function_api::{Argument, Output};
use repark_types::{DataType, Scalar};

use crate::assembled::Assembled;
use crate::cells::{Call, Ours, ours};

struct Part {
    argument: Argument,
    text: String,
    leaf: Option<String>,
}

fn column(data_type: DataType, nullable: bool) -> Part {
    Part {
        argument: Argument::column(data_type, nullable),
        text: "c".to_string(),
        leaf: Some("(col 0)".to_string()),
    }
}

fn literal(value: Scalar, text: &str) -> Part {
    Part {
        argument: Argument::constant(value),
        text: text.to_string(),
        leaf: None,
    }
}

fn folded(data_type: DataType) -> Part {
    let mut argument = Argument::column(data_type, false);
    argument.foldable = true;
    Part {
        argument,
        text: "(1 + 1)".to_string(),
        leaf: None,
    }
}

fn answer(name: &str, parts: &[Part], ansi: bool) -> Result<(DataType, bool), Condition> {
    let call = Call {
        arguments: parts.iter().map(|p| p.argument.clone()).collect(),
        texts: parts.iter().map(|p| p.text.clone()).collect(),
        pretty: parts.iter().map(|p| p.text.clone()).collect(),
        leaves: parts.iter().map(|p| p.leaf.clone()).collect(),
    };
    match ours(&Assembled::new(), name, &call, ansi, false) {
        Some(Ours::Bound {
            output:
                Output::Value {
                    data_type,
                    nullable,
                },
            ..
        }) => Ok((data_type, nullable)),
        Some(Ours::Bound { .. }) | None => Err(Condition::InternalError),
        Some(Ours::Refused(error)) => Err(error.condition()),
    }
}

fn decimal(precision: u32, scale: u32) -> DataType {
    DataType::decimal(precision, scale).expect("a decimal")
}

#[test]
fn an_integral_literal_beside_a_decimal_is_sized_by_its_digits() {
    let d = || column(decimal(10, 2), true);
    let cases = [
        (
            "try_add",
            vec![d(), literal(Scalar::Integer(2), "2")],
            decimal(11, 2),
        ),
        (
            "try_multiply",
            vec![d(), literal(Scalar::Integer(2), "2")],
            decimal(12, 2),
        ),
        (
            "try_mod",
            vec![d(), literal(Scalar::Integer(2), "2")],
            decimal(3, 2),
        ),
        (
            "mod",
            vec![d(), literal(Scalar::Long(2), "2L")],
            decimal(3, 2),
        ),
        (
            "pmod",
            vec![literal(Scalar::Integer(2), "2"), d()],
            decimal(3, 2),
        ),
        (
            "try_divide",
            vec![literal(Scalar::Integer(2), "2"), d()],
            decimal(14, 11),
        ),
        (
            "mod",
            vec![d(), literal(Scalar::Byte(2), "2Y")],
            decimal(5, 2),
        ),
        (
            "try_divide",
            vec![d(), column(DataType::Integer, true)],
            decimal(21, 13),
        ),
        (
            "try_add",
            vec![
                column(decimal(38, 38), true),
                literal(Scalar::Integer(1), "1"),
            ],
            decimal(38, 36),
        ),
    ];
    for (name, parts, spark) in cases {
        for ansi in [true, false] {
            assert_eq!(
                answer(name, &parts, ansi),
                Ok((spark.clone(), true)),
                "{name} {ansi}"
            );
        }
    }
}

#[test]
fn two_strings_under_ansi_are_the_wrong_type_for_arithmetic() {
    for name in [
        "try_add",
        "try_subtract",
        "try_multiply",
        "try_mod",
        "mod",
        "pmod",
    ] {
        let parts = [
            column(DataType::string(), true),
            column(DataType::string(), true),
        ];
        assert_eq!(
            answer(name, &parts, true),
            Err(Condition::DatatypeMismatchBinaryOpWrongType),
            "{name}"
        );
        assert_eq!(
            answer(name, &parts, false),
            Ok((DataType::Double, true)),
            "{name}"
        );
    }
}

#[test]
fn array_insertion_is_nullable_at_every_depth() {
    let inner = DataType::array(DataType::Integer, false);
    let given = DataType::array(inner, false);
    let spark = DataType::array(DataType::array(DataType::Integer, true), true);
    let null = || literal(Scalar::Null(DataType::Null), "NULL");
    let cases = [
        ("array_append", vec![column(given.clone(), false), null()]),
        ("array_prepend", vec![column(given.clone(), false), null()]),
        (
            "array_insert",
            vec![
                column(given.clone(), false),
                literal(Scalar::Integer(1), "1"),
                null(),
            ],
        ),
    ];
    for (name, parts) in cases {
        for ansi in [true, false] {
            assert_eq!(
                answer(name, &parts, ansi),
                Ok((spark.clone(), false)),
                "{name}"
            );
        }
    }
}

#[test]
fn mask_characters_are_foldable_and_one_character_long() {
    let text = || column(DataType::string(), false);
    let string = |value: &str| literal(Scalar::string(value), value);
    for ansi in [true, false] {
        assert_eq!(
            answer("mask", &[text(), column(DataType::string(), false)], ansi),
            Err(Condition::DatatypeMismatchNonFoldableInput)
        );
        for written in ["XY", ""] {
            assert_eq!(
                answer("mask", &[text(), string(written)], ansi),
                Err(Condition::DatatypeMismatchInputSizeNotOne)
            );
        }
        assert_eq!(
            answer("mask", &[text(), string("X")], ansi),
            Ok((DataType::string(), true))
        );
    }
}

#[test]
fn binary_predicates_are_nullable_over_non_null_binaries() {
    for name in ["startswith", "endswith", "contains"] {
        let binaries = [
            column(DataType::Binary, false),
            column(DataType::Binary, false),
        ];
        let strings = [
            column(DataType::string(), false),
            column(DataType::string(), false),
        ];
        for ansi in [true, false] {
            assert_eq!(answer(name, &binaries, ansi), Ok((DataType::Boolean, true)));
            assert_eq!(answer(name, &strings, ansi), Ok((DataType::Boolean, false)));
        }
    }
}

#[test]
fn a_foldable_argument_that_is_not_a_literal_is_refused_by_name_as_not_yet() {
    let d = || column(decimal(10, 2), true);
    let cases = [
        ("round", vec![d(), folded(DataType::Integer)]),
        ("bround", vec![d(), folded(DataType::Integer)]),
        ("floor", vec![d(), folded(DataType::Integer)]),
        ("ceil", vec![d(), folded(DataType::Integer)]),
        ("ntile", vec![folded(DataType::Integer)]),
        (
            "lag",
            vec![column(DataType::Integer, true), folded(DataType::string())],
        ),
        (
            "date_part",
            vec![
                folded(DataType::string()),
                column(DataType::Timestamp, true),
            ],
        ),
        (
            "mask",
            vec![column(DataType::string(), true), folded(DataType::string())],
        ),
    ];
    for (name, parts) in cases {
        for ansi in [true, false] {
            assert_eq!(
                answer(name, &parts, ansi),
                Err(Condition::ReparkNotSupportedYet),
                "{name} {ansi}"
            );
        }
    }
}

fn foldable_calls(count: usize, bases: &[DataType], kinds: &[DataType]) -> Vec<Vec<Argument>> {
    let mut calls = Vec::new();
    for base in bases {
        for at in 0..count {
            for kind in kinds {
                let mut arguments = vec![Argument::column(base.clone(), true); count];
                arguments[at] = folded(kind.clone()).argument;
                calls.push(arguments);
            }
        }
    }
    calls
}

#[test]
fn no_rule_answers_a_foldable_argument_that_is_not_a_literal_with_an_internal_error() {
    use repark_semantics_spark::SparkCoercion;
    let kinds = [
        DataType::Integer,
        DataType::Long,
        DataType::string(),
        DataType::Double,
        DataType::Boolean,
        decimal(10, 2),
    ];
    let bases = [decimal(10, 2), DataType::Integer, DataType::string()];
    let mut internal = Vec::new();
    for declaration in crate::properties::declarations() {
        for count in (1..=5usize).filter(|count| declaration.signature_for(*count).is_some()) {
            for arguments in foldable_calls(count, &bases, &kinds) {
                for ansi in [true, false] {
                    let mode = crate::cells::mode(ansi, false);
                    if let Err(refusal) =
                        declaration.bind(&arguments, &mode, &SparkCoercion::default())
                        && refusal.condition == Condition::InternalError
                    {
                        internal.push(format!(
                            "{} {:?} ansi {ansi}: {:?}",
                            declaration.id().name(),
                            arguments
                                .iter()
                                .map(|a| (&a.data_type, a.value.is_some()))
                                .collect::<Vec<_>>(),
                            refusal.parameters
                        ));
                    }
                }
            }
        }
    }
    assert!(internal.is_empty(), "{internal:#?}");
}
