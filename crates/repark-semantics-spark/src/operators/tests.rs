use repark_error::Condition;
use repark_function_api::{Argument, Bound, Conversion, Mode, Output, Refusal, RuleInput, Setting};
use repark_types::{Collation, DataType};

use super::declarations;
use crate::casts::nullable;
use crate::coercion::SparkCoercion;
use crate::common::{Width, wider};

fn decimal(precision: u32, scale: u32) -> DataType {
    DataType::decimal(precision, scale).unwrap()
}

fn lcase() -> DataType {
    DataType::String(Collation::from_name("UTF8_LCASE").unwrap())
}

fn resolve(name: &str, types: &[DataType], ansi: bool) -> Result<Bound, Refusal> {
    let all = declarations().unwrap();
    let declaration = all.iter().find(|d| d.id().name() == name).unwrap();
    let arguments: Vec<Argument> = types
        .iter()
        .map(|data_type| Argument::column(data_type.clone(), false))
        .collect();
    let mode = Mode::new(vec![Setting::Ansi(ansi)]).unwrap();
    let input = RuleInput {
        arguments: &arguments,
        mode: &mode,
        coercion: &SparkCoercion,
    };
    declaration.rule().resolve(&input)
}

fn output(bound: &Bound) -> DataType {
    match &bound.output {
        Output::Value { data_type, .. } => data_type.clone(),
        Output::Columns(_) => DataType::Null,
    }
}

fn targets(bound: &Bound) -> Vec<Option<DataType>> {
    bound
        .conversions
        .iter()
        .map(|conversion| match conversion {
            Conversion::Keep => None,
            Conversion::Cast(converted) => Some(converted.data_type.clone()),
        })
        .collect()
}

#[test]
fn decimal_sum_keeps_spark_precision() {
    let bound = resolve("+", &[decimal(10, 2), decimal(10, 0)], true).unwrap();
    assert_eq!(output(&bound), decimal(13, 2), "op.add:10,9");
}

#[test]
fn string_and_int_meet_as_bigint_at_an_operator_under_ansi() {
    let bound = resolve("=", &[DataType::string(), DataType::Integer], true).unwrap();
    assert_eq!(
        targets(&bound),
        vec![Some(DataType::Long), Some(DataType::Long)],
        "op.eq:15,4 ansi"
    );
}

#[test]
fn legacy_promotes_a_string_to_double_in_arithmetic() {
    let legacy = resolve("+", &[DataType::string(), DataType::Integer], false).unwrap();
    assert_eq!(output(&legacy), DataType::Double, "op.add:15,4 legacy");
    let ansi = resolve("+", &[DataType::string(), DataType::Integer], true).unwrap();
    assert_eq!(output(&ansi), DataType::Long, "op.add:15,4 ansi");
}

#[test]
fn a_string_cast_to_int_may_be_null() {
    assert!(
        nullable(false, &DataType::string(), &DataType::Integer, false),
        "cast.int:15"
    );
    assert!(
        !nullable(false, &DataType::Long, &DataType::Integer, false),
        "cast.int:5"
    );
}

#[test]
fn two_implicit_collations_do_not_meet() {
    assert_eq!(
        wider(&DataType::string(), &lcase(), Width::Wider, true),
        None
    );
    let refused = resolve("=", &[DataType::string(), lcase()], true).unwrap_err();
    assert_eq!(
        refused.condition,
        Condition::IndeterminateCollationInExpression,
        "op.eq:15,16"
    );
}

#[test]
fn try_cast_is_nullable_where_cast_is_not() {
    assert!(
        nullable(false, &DataType::Long, &DataType::Integer, true),
        "try.int:5"
    );
    assert!(
        !nullable(false, &DataType::Long, &DataType::Integer, false),
        "cast.int:5"
    );
}

#[test]
fn integral_division_gives_bigint() {
    let bound = resolve("div", &[DataType::Integer, DataType::Integer], true).unwrap();
    assert_eq!(output(&bound), DataType::Long, "op.div:4,4");
    let decimals = resolve("div", &[decimal(10, 2), decimal(10, 0)], true).unwrap();
    assert_eq!(output(&decimals), DataType::Long, "op.div:10,9");
}

#[test]
fn legacy_comparison_casts_the_string_to_the_number() {
    let bound = resolve("=", &[DataType::string(), DataType::Integer], false).unwrap();
    assert_eq!(
        targets(&bound),
        vec![Some(DataType::Integer), None],
        "op.eq:15,4 legacy"
    );
}
