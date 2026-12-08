use repark_error::Condition;
use repark_types::{DataType, Scalar};

use super::{Declaration, Determinism, Failure, Kind, Parameter, Properties, Signature};
use crate::expect::Expect;
use crate::id::FunctionId;
use crate::mode::{Facet, Mode, Setting};
use crate::rule::{
    Argument, Arguments, Coercion, CommonKind, Converted, DataRule, Nullable, ResultType, Site,
    TypeRule,
};

struct NoCoercion;

impl Coercion for NoCoercion {
    fn implicit(
        &self,
        _from: &DataType,
        _to: &Expect,
        _site: Site,
        _mode: &Mode,
    ) -> Option<Converted> {
        None
    }

    fn common(&self, _types: &[DataType], _kind: CommonKind, _mode: &Mode) -> Option<DataType> {
        None
    }

    fn may_be_null(&self, _from: &DataType, _to: &DataType, _mode: &Mode) -> bool {
        false
    }
}

fn rule() -> TypeRule {
    TypeRule::Data(DataRule {
        arguments: Arguments::Unchecked,
        result: ResultType::Fixed(DataType::Integer),
        nullable: Nullable::Arguments,
    })
}

fn properties(failure: Failure, reads: Vec<Facet>) -> Properties {
    Properties {
        determinism: Determinism::Deterministic,
        failure,
        null_intolerant: true,
        foldable: true,
        named_arguments: false,
        reads,
    }
}

fn declare(
    signatures: Vec<Signature>,
    failure: Failure,
    reads: Vec<Facet>,
) -> Result<Declaration, repark_error::Error> {
    Declaration::new(
        FunctionId::builtin("f").unwrap(),
        &["g"],
        Kind::Scalar,
        signatures,
        rule(),
        properties(failure, reads),
    )
}

#[test]
fn a_declaration_refuses_what_spark_cannot_hold() {
    let late = Signature {
        parameters: vec![
            Parameter::optional("a", Scalar::Integer(1)),
            Parameter::required("b"),
        ],
        repeated: None,
    };
    for (signatures, failure, reads) in [
        (vec![], Failure::NEVER, vec![]),
        (vec![late], Failure::NEVER, vec![]),
        (
            vec![Signature::of(&["a"]), Signature::of(&["b"])],
            Failure::NEVER,
            vec![],
        ),
        (
            vec![Signature::repeated(&[], 1), Signature::of(&["a", "b"])],
            Failure::NEVER,
            vec![],
        ),
        (vec![Signature::of(&["a"])], Failure::WITH_ANSI, vec![]),
    ] {
        let error = declare(signatures, failure, reads).unwrap_err();
        assert_eq!(error.condition(), Condition::ReparkFunctionInvalid);
    }
    let twice = Declaration::new(
        FunctionId::builtin("f").unwrap(),
        &["f"],
        Kind::Scalar,
        vec![Signature::of(&[])],
        rule(),
        properties(Failure::NEVER, vec![]),
    );
    assert!(twice.is_err());
}

#[test]
fn the_expected_counts_are_printed_as_spark_prints_them() {
    let one = declare(vec![Signature::of(&["a"])], Failure::NEVER, vec![]).unwrap();
    assert_eq!(one.expected_counts(), "1");
    let two = declare(
        vec![Signature::of(&["a"]), Signature::of(&["a", "b"])],
        Failure::NEVER,
        vec![],
    )
    .unwrap();
    assert_eq!(two.expected_counts(), "[1, 2]");
    assert_eq!(two.signature_for(2).unwrap().parameters.len(), 2);
    assert!(two.signature_for(3).is_none());
    let many = declare(vec![Signature::repeated(&[], 2)], Failure::NEVER, vec![]).unwrap();
    assert_eq!(many.expected_counts(), "> 1");
    assert_eq!(many.names(), ["f".to_string(), "g".to_string()]);
}

#[test]
fn a_bound_call_carries_the_facets_its_declaration_reads_and_can_fail_for_that_mode() {
    let declaration = declare(
        vec![Signature::of(&["a"])],
        Failure::WITH_ANSI,
        vec![Facet::Ansi],
    )
    .unwrap();
    let on = Mode::new(vec![
        Setting::Ansi(true),
        Setting::TimeZone("UTC".to_string()),
    ])
    .unwrap();
    let off = Mode::new(vec![Setting::Ansi(false)]).unwrap();
    let argument = [Argument::column(DataType::Integer, false)];
    let bound_on = declaration.bind(&argument, &on, &NoCoercion).unwrap();
    assert!(bound_on.can_fail());
    assert_eq!(bound_on.mode().settings(), [Setting::Ansi(true)]);
    let bound_off = declaration.bind(&argument, &off, &NoCoercion).unwrap();
    assert!(!bound_off.can_fail());
    let refused = declaration.bind(&[], &on, &NoCoercion).unwrap_err();
    assert_eq!(refused.condition, Condition::WrongNumArgsWithoutSuggestion);
}
