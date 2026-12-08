use repark_error::Condition;
use repark_function_api::{Argument, Bound, Conversion, Mode, Output, Refusal, RuleInput, Setting};
use repark_types::{Collation, DataType};

use super::declarations;
use crate::casts::nullable;
use crate::coercion::SparkCoercion;
use crate::common::{Merge, Width, wider};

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
        coercion: &SparkCoercion::default(),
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
        wider(
            &DataType::string(),
            &lcase(),
            Width::Wider,
            Merge::new(true, false)
        ),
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

fn resolve_with(name: &str, arguments: &[Argument], ansi: bool) -> Result<Bound, Refusal> {
    let all = declarations().unwrap();
    let declaration = all.iter().find(|d| d.id().name() == name).unwrap();
    let mode = Mode::new(vec![Setting::Ansi(ansi)]).unwrap();
    let input = RuleInput {
        arguments,
        mode: &mode,
        coercion: &SparkCoercion::default(),
    };
    declaration.rule().resolve(&input)
}

fn struct_of(name: &str, data_type: DataType) -> DataType {
    DataType::Struct(vec![repark_types::Field::new(name, data_type, false)])
}

#[test]
fn an_integral_literal_beside_a_decimal_takes_its_digits() {
    let arguments = [
        Argument::column(decimal(5, 5), false),
        Argument::constant(repark_types::Scalar::Integer(1)),
    ];
    for ansi in [true, false] {
        let bound = resolve_with("+", &arguments, ansi).unwrap();
        assert_eq!(output(&bound), decimal(7, 5), "lit.add.r01:9");
        assert_eq!(
            targets(&bound),
            vec![None, Some(decimal(1, 0))],
            "lit.add.r01:9"
        );
    }
    let column = [
        Argument::column(decimal(5, 5), false),
        Argument::column(DataType::Integer, false),
    ];
    assert_eq!(
        output(&resolve_with("+", &column, true).unwrap()),
        decimal(16, 5)
    );
}

#[test]
fn an_integral_column_against_a_decimal_literal_compares_with_a_long() {
    use repark_analyzer::{Operators, Replaced};
    let half =
        repark_types::DecimalValue::new(15, repark_types::DecimalType::new(2, 1).unwrap()).unwrap();
    let arguments = [
        Argument::column(DataType::Integer, false),
        Argument::constant(repark_types::Scalar::Decimal(half)),
    ];
    let less = repark_function_api::FunctionId::builtin("<").unwrap();
    let mode = Mode::new(vec![Setting::Ansi(true)]).unwrap();
    assert_eq!(
        super::SparkOperators.replaced(&less, &arguments, &mode),
        Some(Replaced::Arguments(vec![
            None,
            Some(repark_types::Scalar::Long(2))
        ])),
        "lit.lt.r09:4"
    );
    let equal = repark_function_api::FunctionId::builtin("=").unwrap();
    assert_eq!(
        super::SparkOperators.replaced(&equal, &arguments, &mode),
        None,
        "lit.eq.r09:4"
    );
}

#[test]
fn comparisons_ignore_struct_field_names() {
    let left = struct_of("a", DataType::Integer);
    let right = struct_of("x", DataType::Integer);
    for name in ["=", "<=>", "<"] {
        let bound = resolve(name, &[left.clone(), right.clone()], true).unwrap();
        assert_eq!(output(&bound), DataType::Boolean, "names.ci.eq:0,2");
    }
    let refused = resolve("+", &[DataType::Boolean, DataType::Integer], true).unwrap_err();
    assert_eq!(
        refused.condition,
        Condition::DatatypeMismatchBinaryOpDiffTypes
    );
}

#[test]
fn like_can_fail_in_both_modes() {
    let types = [DataType::string(), DataType::string()];
    for ansi in [true, false] {
        assert_eq!(super::fails("like", &types, ansi), Some(true), "fail.146");
        assert_eq!(super::fails("ilike", &types, ansi), Some(true), "fail.147");
    }
    assert_eq!(
        super::fails("+", &[DataType::Double, DataType::Double], true),
        Some(false),
        "fail.098"
    );
}

#[test]
fn case_nullability_stops_at_a_literal_true() {
    use repark_analyzer::Operators;
    let operators = super::SparkOperators;
    assert!(
        !operators.case_nullable(&[Some(true)], &[false], None),
        "case.u.true:1"
    );
    assert!(
        operators.case_nullable(&[None], &[false], None),
        "case.u.nottrue:1"
    );
    assert!(
        operators.case_nullable(&[None, Some(true)], &[true, false], None),
        "case.u.later:1"
    );
    assert!(!operators.case_nullable(&[Some(false), Some(true)], &[false, false], Some(true)));
}

fn decimal_constant(unscaled: i128, precision: u32, scale: u32) -> Argument {
    let data_type = repark_types::DecimalType::new(precision, scale).unwrap();
    Argument::constant(repark_types::Scalar::Decimal(
        repark_types::DecimalValue::new(unscaled, data_type).unwrap(),
    ))
}

#[test]
fn a_decimal_literal_on_the_long_bound_meets_a_long_literal() {
    use repark_analyzer::Replaced;
    use repark_types::Scalar;
    let long = || Argument::column(DataType::Long, true);
    let at_max = super::literals::replaced(
        "<",
        &[long(), decimal_constant(92_233_720_368_547_758_070, 20, 1)],
    );
    assert_eq!(
        at_max,
        Some(Replaced::Arguments(vec![
            None,
            Some(Scalar::Long(i64::MAX))
        ])),
        "ve.ltmax"
    );
    let at_min = super::literals::replaced(
        ">",
        &[long(), decimal_constant(-92_233_720_368_547_758_080, 20, 1)],
    );
    assert_eq!(
        at_min,
        Some(Replaced::Arguments(vec![
            None,
            Some(Scalar::Long(i64::MIN))
        ])),
        "ve.gtmin"
    );
    let past_max = super::literals::replaced(
        "<",
        &[long(), decimal_constant(92_233_720_368_547_758_071, 20, 1)],
    );
    assert_eq!(past_max, Some(Replaced::Value(Scalar::Boolean(true))));
}
