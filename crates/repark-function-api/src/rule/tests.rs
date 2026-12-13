use repark_error::Condition;
use repark_types::DataType;

use super::{
    Argument, Arguments, CallStyle, CallText, Coercion, CommonKind, Conversion, Converted,
    DataRule, Linear, ListStyle, Nullable, Output, ResultType, RuleInput, Site, TypeRule,
};
use crate::expect::Expect;
use crate::mode::Mode;

struct Small;

impl Coercion for Small {
    fn implicit(
        &self,
        from: &DataType,
        to: &Expect,
        _site: Site,
        _mode: &Mode,
    ) -> Option<Converted> {
        match (from, to) {
            (DataType::Null | DataType::Integer, Expect::Exact(DataType::Double)) => {
                Some(Converted::new(DataType::Double, false))
            }
            (DataType::String(_), Expect::Exact(DataType::Double)) => {
                Some(Converted::new(DataType::Double, true))
            }
            _ => None,
        }
    }

    fn common(&self, types: &[DataType], _kind: CommonKind, _mode: &Mode) -> Option<DataType> {
        let first = types.first()?;
        types.iter().all(|t| t == first).then(|| first.clone())
    }

    fn may_be_null(&self, _from: &DataType, _to: &DataType, _mode: &Mode) -> bool {
        false
    }
}

fn run(rule: &DataRule, arguments: &[Argument]) -> Result<super::Bound, super::Refusal> {
    let mode = Mode::default();
    TypeRule::Data(rule.clone()).resolve(&RuleInput {
        arguments,
        mode: &mode,
        coercion: &Small,
    })
}

fn sqrt() -> DataRule {
    DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::Exact(DataType::Double)],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Fixed(DataType::Double),
        nullable: Nullable::Arguments,
    }
}

#[test]
fn a_data_rule_requests_the_conversion_and_carries_its_nullability() {
    let bound = run(&sqrt(), &[Argument::column(DataType::string(), false)]).unwrap();
    assert_eq!(
        bound.conversions,
        vec![Conversion::Cast(Converted::new(DataType::Double, true))]
    );
    assert_eq!(
        bound.output,
        Output::Value {
            data_type: DataType::Double,
            nullable: true
        }
    );
    let kept = run(&sqrt(), &[Argument::column(DataType::Double, false)]).unwrap();
    assert_eq!(kept.conversions, vec![Conversion::Keep]);
    assert_eq!(
        kept.output,
        Output::Value {
            data_type: DataType::Double,
            nullable: false
        }
    );
}

#[test]
fn a_refused_argument_names_spark_condition_and_renders_with_the_call() {
    let refusal = run(&sqrt(), &[Argument::column(DataType::Binary, true)]).unwrap_err();
    assert_eq!(
        refusal.condition,
        Condition::DatatypeMismatchUnexpectedInputType
    );
    let error = refusal.to_error(&CallText {
        function: "SQRT".to_string(),
        style: CallStyle::Function,
        arguments: vec!["b".to_string()],
    });
    assert_eq!(
        error.message(),
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"SQRT(b)\" due to data type \
         mismatch: The first parameter requires the \"DOUBLE\" type, however \"b\" has the type \
         \"BINARY\". SQLSTATE: 42K09"
    );
    let count = run(&sqrt(), &[]).unwrap_err();
    assert_eq!(count.condition, Condition::WrongNumArgsWithoutSuggestion);
}

#[test]
fn the_decimal_formula_and_the_type_cases_are_data() {
    let sum = DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::Numeric],
            repeated: None,
            site: None,
        },
        result: ResultType::ByType {
            argument: 0,
            cases: vec![
                (
                    Expect::Decimal,
                    ResultType::Decimal {
                        argument: 0,
                        precision: Linear::of(1, 0, 10),
                        scale: Linear::of(0, 1, 0),
                    },
                ),
                (Expect::Integral, ResultType::Fixed(DataType::Long)),
                (Expect::Any, ResultType::Fixed(DataType::Double)),
            ],
        },
        nullable: Nullable::Always,
    };
    let decimal = run(
        &sum,
        &[Argument::column(DataType::decimal(30, 4).unwrap(), false)],
    )
    .unwrap();
    assert_eq!(
        decimal.output,
        Output::Value {
            data_type: DataType::decimal(38, 4).unwrap(),
            nullable: true
        }
    );
    let long = run(&sum, &[Argument::column(DataType::Byte, false)]).unwrap();
    assert_eq!(
        long.output,
        Output::Value {
            data_type: DataType::Long,
            nullable: true
        }
    );
}

#[test]
fn a_common_type_rule_refuses_with_the_list_of_types() {
    let coalesce = DataRule {
        arguments: Arguments::Common {
            kind: CommonKind::Wider,
            style: ListStyle::Or,
        },
        result: ResultType::Argument(0),
        nullable: Nullable::AllArguments,
    };
    let bound = run(
        &coalesce,
        &[
            Argument::column(DataType::Integer, true),
            Argument::column(DataType::Integer, false),
        ],
    )
    .unwrap();
    assert_eq!(
        bound.output,
        Output::Value {
            data_type: DataType::Integer,
            nullable: false
        }
    );
    let refusal = run(
        &coalesce,
        &[
            Argument::column(DataType::Integer, true),
            Argument::column(DataType::Binary, true),
        ],
    )
    .unwrap_err();
    let error = refusal.to_error(&CallText {
        function: "coalesce".to_string(),
        style: CallStyle::Function,
        arguments: vec!["a".to_string(), "b".to_string()],
    });
    assert_eq!(error.parameter("dataType"), Some("(\"INT\" or \"BINARY\")"));
    assert_eq!(error.parameter("functionName"), Some("`coalesce`"));
}

#[test]
fn a_data_rule_has_no_lambda_variables() {
    let mode = Mode::default();
    let input = RuleInput {
        arguments: &[],
        mode: &mode,
        coercion: &Small,
    };
    let refusal = TypeRule::Data(sqrt()).variables(&input, 1).unwrap_err();
    assert_eq!(refusal.condition, Condition::InternalError);
    assert_eq!(TypeRule::Data(sqrt()).name(), None);
}
